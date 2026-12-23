//! Fault-injection tests pinning the resilience mechanisms this sprint adds.

use std::sync::Arc;
use std::time::Duration;

use backoff::{backoff::Backoff, ExponentialBackoff};
use stigmerge_fileindex::{Index, Indexer, BLOCK_SIZE_BYTES, PIECE_SIZE_BLOCKS};
use tempfile::TempDir;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use veilid_core::{
    BareRecordKey, BareRouteId, DHTSchema, OperationId, RecordKey, RouteId, ValueData,
    VeilidAPIError, VeilidAppCall, CRYPTO_KIND_VLD0,
};
use veilnet::connection::{
    testing::{create_test_api, StubAPI, StubConnection, StubRoutingContext},
    RoutingContext, UpdateHandler,
};

use crate::{
    block_fetcher::{BlockFetcher, BLOCK_REQUEST_TIMEOUT},
    content_addressable::ContentAddressable,
    fetcher::{Fetcher, Status},
    index_digest_mismatch, is_cancelled,
    peer_gossip::{advertise_peer_handler, PeerGossip},
    piece_leases::{LeaseManagerConfig, PieceLeaseManager},
    piece_map::PieceMap,
    piece_verifier::PieceVerifier,
    proto::{self, Decoder, Encoder, HaveMapRef, Header},
    seeder::{block_request_handler, Seeder},
    share_resolver::{ShareNotifier, ShareResolver},
    tests::{stub_share_reads, temp_file},
    types::{FileBlockFetch, LocalShareInfo, PieceState, RemoteShareInfo},
    Retry,
};

/// ValueData has no public constructor: populate a scratch record on the real
/// test node and read the value back, so stub closures can serve synthetic
/// record content.
async fn roundtrip_value(
    real_rc: &veilid_core::RoutingContext,
    rc: &StubRoutingContext,
    bytes: Vec<u8>,
) -> ValueData {
    let scratch = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
        .await
        .expect("scratch record")
        .key();
    real_rc
        .set_dht_value(scratch.clone(), 0, bytes, None)
        .await
        .expect("set scratch value");
    real_rc
        .get_dht_value(scratch, 0, false)
        .await
        .expect("get scratch value")
        .expect("local DHT value")
}

/// A stub API call that never completes must not hang the retry task: when the
/// cancel token fires, `backoff_retry!` interrupts the in-flight attempt and
/// the task returns a cancellation error within a bound.
#[tokio::test]
async fn test_retry_cancel_interrupts_hung_attempt() {
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut rc = StubRoutingContext::new(StubAPI::new(veilid_api));

    // The attempt calls set_dht_value, but the call can never complete: this
    // test holds the stub's mutex below, so the call hangs at lock acquisition
    // — the "stuck holder" hang mode from the design.
    rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _data, _options| {
        panic!("stub set_dht_value must not be reached")
    }));
    let key = RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default());

    // Hold the stub mutex so the attempt's API call hangs behind it.
    let stuck_mutex = rc.set_dht_value.clone();
    let stuck_holder = stuck_mutex.lock().await;

    let cancel = CancellationToken::new();
    let retry = Retry::default();
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        backoff_retry!(task_cancel, retry, {
            rc.set_dht_value(key.clone(), 0, vec![], None)
                .await
                .map_err(anyhow::Error::new)?;
        })
    });

    // Give the attempt time to reach the hang point, then cancel.
    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel.cancel();

    // Cancellation must end the task within a bound, with a cancellation error.
    let err = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("retry task must not outlive cancellation")
        .expect("retry task must not panic")
        .expect_err("hung attempt must be interrupted by cancellation");
    assert!(
        is_cancelled(&err),
        "expected a cancellation error, got: {err:?}"
    );

    drop(stuck_holder);
}

/// A transient DHT write failure must not end the seeder: the stub
/// `set_dht_value` fails the first N calls with a transient Veilid error and
/// then succeeds, and the seeder keeps serving block requests throughout.
#[tokio::test]
async fn test_transient_dht_write_failure_keeps_seeder_running() {
    // One piece of local content to seed.
    const TRANSIENT_FAILURES: usize = 3;
    let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let indexer = Indexer::from_file(tf.path()).await.expect("indexer");
    let mut index = indexer.index().await.expect("index");

    // A stub connection whose set_dht_value fails the first TRANSIENT_FAILURES
    // calls with a transient Veilid error, then succeeds.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut api = StubAPI::new(veilid_api);

    // Capture the seeder's block-request replies so the test can observe them.
    let replies = Arc::new(std::sync::Mutex::new(vec![]));
    {
        let replies = replies.clone();
        api.app_call_reply = Arc::new(tokio::sync::Mutex::new(move |call_id, message| {
            replies.lock().unwrap().push((call_id, message));
            Ok(())
        }));
    }
    let mut rc = StubRoutingContext::new(api);

    // The seeder loads any previously published piece map on construction; this
    // fixture seeds fresh content, so the record read returns nothing.
    rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _| Ok(None)));

    let set_dht_calls: Arc<std::sync::Mutex<usize>> = Arc::new(std::sync::Mutex::new(0));
    let successful_writes: Arc<std::sync::Mutex<usize>> = Arc::new(std::sync::Mutex::new(0));
    {
        let remaining_failures = Arc::new(std::sync::Mutex::new(TRANSIENT_FAILURES));
        let set_dht_calls = set_dht_calls.clone();
        let successful_writes = successful_writes.clone();
        rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            move |_key, _subkey, _data, _options| {
                *set_dht_calls.lock().unwrap() += 1;
                let mut remaining = remaining_failures.lock().unwrap();
                if *remaining > 0 {
                    *remaining -= 1;
                    Err(VeilidAPIError::TryAgain {
                        message: "injected transient DHT write failure".into(),
                    })
                } else {
                    *successful_writes.lock().unwrap() += 1;
                    Ok(None)
                }
            },
        ));
    }

    // Capture the seeder's block-request handler so the test can deliver block
    // requests to it.
    let captured_handler: Arc<std::sync::Mutex<Option<Box<dyn UpdateHandler + Send + Sync>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let (handler_ready_tx, handler_ready_rx) = flume::unbounded();
    let mut conn = StubConnection::new(rc);
    {
        let captured_handler = captured_handler.clone();
        conn.add_update_handler = Arc::new(std::sync::Mutex::new(move |handler| {
            *captured_handler.lock().unwrap() = Some(handler);
            let _ = handler_ready_tx.send(());
        }));
    }
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    let share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: index.clone(),
        want_index_digest: index.digest().expect("index digest"),
        root: tf.path().parent().unwrap().to_path_buf(),
    };
    let verifier = PieceVerifier::new(Arc::new(RwLock::new(index))).await;

    let cancel = CancellationToken::new();
    // A fast backoff so the injected transient failures don't slow the test.
    let retry = Retry(Arc::new(tokio::sync::Mutex::new(ExponentialBackoff {
        initial_interval: Duration::from_millis(10),
        multiplier: 2.0,
        max_interval: Duration::from_millis(50),
        max_elapsed_time: Some(Duration::from_secs(60)),
        ..Default::default()
    })));

    // The block-request handler registration moved out of the seeder into the
    // supervisor (Share::start); this test stands in for the supervisor and
    // registers the handler itself, then hands its channel to the seeder.
    let (block_req_handler, block_request_rx) = block_request_handler(cancel.child_token());
    veilnet::Connection::add_update_handler(&conn, block_req_handler);
    let seeder = Seeder::new(conn, share, verifier.clone(), Arc::new(block_request_rx))
        .await
        .expect("seeder");
    let seeder_task = tokio::spawn(seeder.run(cancel.clone(), retry));

    // The seeder must register its block-request handler before it can serve.
    tokio::time::timeout(Duration::from_secs(10), handler_ready_rx.recv_async())
        .await
        .expect("seeder must register its block request handler")
        .expect("handler notification channel must stay open");
    let handler = captured_handler
        .lock()
        .unwrap()
        .take()
        .expect("seeder must register its block request handler");

    // Notify the seeder of a complete piece; its have-map sync writes the piece
    // map to the DHT, where the stub fails the first TRANSIENT_FAILURES writes.
    verifier
        .update_piece(PieceState {
            file_index: 0,
            piece_index: 0,
            piece_offset: 0,
            block_count: PIECE_SIZE_BLOCKS,
            blocks: 0xffffffff,
        })
        .await
        .expect("update piece");

    // The transient failures must be retried until the write succeeds, and the
    // seeder task must still be running afterward.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if *successful_writes.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("transient DHT write failures must be retried until success");
    assert!(
        !seeder_task.is_finished(),
        "seeder must keep running after transient DHT write failures"
    );

    // The seeder must still serve block requests for the verified piece.
    let block_req = proto::Request::BlockRequest(proto::BlockRequest { piece: 0, block: 0 });
    let app_call = VeilidAppCall::new(
        None,
        None,
        block_req.encode().expect("encode block request"),
        OperationId::from(42u64),
    );
    handler.app_call(&app_call);

    let (call_id, reply) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(reply) = replies.lock().unwrap().first().cloned() {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("seeder must keep serving block requests");
    assert_eq!(call_id, OperationId::from(42u64));
    assert_eq!(reply.len(), BLOCK_SIZE_BYTES);
    assert!(reply.iter().all(|&b| b == 0xa5));

    // Exactly TRANSIENT_FAILURES failures plus one successful write: the
    // injected transient errors were retried, not fatal.
    assert_eq!(
        *set_dht_calls.lock().unwrap(),
        TRANSIENT_FAILURES + 1,
        "expected exactly {} set_dht_value calls",
        TRANSIENT_FAILURES + 1
    );

    // Cancellation ends the seeder with a cancellation error.
    cancel.cancel();
    let err = tokio::time::timeout(Duration::from_secs(5), seeder_task)
        .await
        .expect("seeder task must end on cancellation")
        .expect("seeder task must not panic")
        .expect_err("seeder must end with a cancellation error");
    assert!(
        is_cancelled(&err),
        "expected a cancellation error, got: {err:?}"
    );
}

/// Restarts of a seeder must not poison the piece verifier's handler chain:
/// every `Seeder::new` subscribes a fresh `PieceStatusNotifier`, and a
/// restarted task's previous receiver is gone, leaving a dead handler in the
/// chain. The chain is self-healing — a dead handler's send failure removes it
/// — so `update_piece` keeps succeeding and statuses keep flowing to the live
/// seeder across restarts.
#[tokio::test]
async fn test_seeder_restart_keeps_piece_statuses_flowing() {
    // Each restart drops one seeder instance's status receiver; the last
    // instance stays live to observe statuses flowing through the healed chain.
    const RESTARTS: usize = 3;

    // One piece of local content to seed.
    let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let indexer = Indexer::from_file(tf.path()).await.expect("indexer");
    let mut index = indexer.index().await.expect("index");

    // A stub connection whose set_dht_value always succeeds and counts writes,
    // so the live seeder's have-map updates are observable.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut rc = StubRoutingContext::new(StubAPI::new(veilid_api));
    // The seeder loads any previously published piece map on construction; every
    // restart in this test opens a record with nothing published yet.
    rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _| Ok(None)));
    let successful_writes: Arc<std::sync::Mutex<usize>> = Arc::new(std::sync::Mutex::new(0));
    {
        let successful_writes = successful_writes.clone();
        rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            move |_key, _subkey, _data, _options| {
                *successful_writes.lock().unwrap() += 1;
                Ok(None)
            },
        ));
    }
    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    let share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: index.clone(),
        want_index_digest: index.digest().expect("index digest"),
        root: tf.path().parent().unwrap().to_path_buf(),
    };
    let verifier = PieceVerifier::new(Arc::new(RwLock::new(index))).await;

    let cancel = CancellationToken::new();
    // The block-request handler registration lives in the supervisor
    // (Share::start); stand in for it so the seeder has its channel.
    let (_block_req_handler, block_request_rx) = block_request_handler(cancel.child_token());
    let block_request_rx = Arc::new(block_request_rx);

    // "Restart" the seeder RESTARTS times: every construction subscribes a
    // fresh status notifier, and dropping an instance drops its receiver —
    // exactly what a task restart does to the verifier's chain.
    for _ in 0..RESTARTS - 1 {
        let seeder = Seeder::new(
            conn.clone(),
            share.clone(),
            verifier.clone(),
            block_request_rx.clone(),
        )
        .await
        .expect("seeder");
        drop(seeder);
    }
    let seeder = Seeder::new(conn, share, verifier.clone(), block_request_rx)
        .await
        .expect("seeder");
    let seeder_task = tokio::spawn(seeder.run(cancel.clone(), Retry::default()));

    // Every update must succeed: the dead notifiers left by the restarts are
    // removed from the chain instead of poisoning it.
    for _ in 0..RESTARTS {
        verifier
            .update_piece(PieceState {
                file_index: 0,
                piece_index: 0,
                piece_offset: 0,
                block_count: PIECE_SIZE_BLOCKS,
                blocks: 0xffffffff,
            })
            .await
            .expect("update piece must succeed across seeder restarts");
    }

    // Statuses keep flowing: the live seeder writes the verified piece to the
    // DHT through the healed chain.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if *successful_writes.lock().unwrap() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the live seeder must keep receiving piece statuses");

    // Cancellation ends the seeder with a cancellation error.
    cancel.cancel();
    let err = tokio::time::timeout(Duration::from_secs(5), seeder_task)
        .await
        .expect("seeder task must end on cancellation")
        .expect("seeder task must not panic")
        .expect_err("seeder must end with a cancellation error");
    assert!(
        is_cancelled(&err),
        "expected a cancellation error, got: {err:?}"
    );
}

/// A backoff that records the intervals it hands out and every reset it receives,
/// so a test can compare two components' retry windows exactly.
#[derive(Clone)]
struct RecordingBackoff {
    inner: ExponentialBackoff,
    /// Every interval handed out, in draw order. `None` is the exhausted window.
    drawn: Arc<std::sync::Mutex<Vec<Option<Duration>>>>,
    /// Reset calls received.
    resets: Arc<std::sync::Mutex<usize>>,
}

impl RecordingBackoff {
    fn new(initial_interval: Duration, max_elapsed_time: Option<Duration>) -> Self {
        Self {
            inner: ExponentialBackoff {
                // `next_backoff` advances `current_interval`, so both have to
                // start at the initial interval.
                initial_interval,
                current_interval: initial_interval,
                // No randomization: the drawn intervals are exactly predictable.
                randomization_factor: 0.0,
                max_elapsed_time,
                ..Default::default()
            },
            drawn: Arc::new(std::sync::Mutex::new(Vec::new())),
            resets: Arc::new(std::sync::Mutex::new(0)),
        }
    }
}

impl Backoff for RecordingBackoff {
    fn reset(&mut self) {
        *self.resets.lock().unwrap() += 1;
        self.inner.reset();
    }

    fn next_backoff(&mut self) -> Option<Duration> {
        let interval = self.inner.next_backoff();
        self.drawn.lock().unwrap().push(interval);
        interval
    }
}

/// Each component draws from its own backoff: when one component exhausts its
/// window, `backoff_retry!` resets only the owning component's state and leaves
/// the other component's interval sequence untouched.
#[tokio::test]
async fn test_backoff_reset_isolated_between_components() {
    // Component B fails this many times before its attempt succeeds.
    const B_FAILURES: usize = 3;

    // Component A's window is shorter than its first interval, so its very first
    // draw exhausts it: `next_backoff` returns None and the macro takes the
    // exhausted path, which resets A's window.
    let a = RecordingBackoff::new(Duration::from_secs(1), Some(Duration::from_millis(10)));
    // Component B has no elapsed-time cap, so its draws keep advancing.
    let b = RecordingBackoff::new(Duration::from_millis(20), None);
    let retry_a = Retry(Arc::new(tokio::sync::Mutex::new(a.clone())));
    let retry_b = Retry(Arc::new(tokio::sync::Mutex::new(b.clone())));

    let cancel = CancellationToken::new();
    let a_cancel = cancel.child_token();
    let b_cancel = cancel.child_token();
    let a_attempts = Arc::new(std::sync::Mutex::new(0usize));
    let a_exhausted = Arc::new(std::sync::Mutex::new(0usize));
    let b_attempts = Arc::new(std::sync::Mutex::new(0usize));

    // Both components run concurrently, each with its own backoff state.
    let a_task = tokio::spawn({
        let a_attempts = a_attempts.clone();
        let a_exhausted = a_exhausted.clone();
        async move {
            backoff_retry!(
                a_cancel,
                retry_a,
                {
                    *a_attempts.lock().unwrap() += 1;
                    Err(anyhow::anyhow!("injected transient failure"))?;
                },
                {
                    *a_exhausted.lock().unwrap() += 1;
                }
            )
        }
    });
    let b_task = tokio::spawn({
        let b_attempts = b_attempts.clone();
        async move {
            backoff_retry!(b_cancel, retry_b, {
                let mut attempts = b_attempts.lock().unwrap();
                *attempts += 1;
                if *attempts <= B_FAILURES {
                    Err(anyhow::anyhow!("injected transient failure"))?;
                }
                // Reaching the end of the block without a `?` is how the attempt
                // reports success to the macro.
            })
        }
    });

    // Component A exhausts its window and the macro's exhausted path resets it.
    let err = tokio::time::timeout(Duration::from_secs(10), a_task)
        .await
        .expect("exhausted component must end within a bound")
        .expect("component task must not panic")
        .expect_err("an exhausted window must surface the failure");
    assert!(
        !is_cancelled(&err),
        "exhaustion is not cancellation: {err:?}"
    );
    assert_eq!(
        *a_attempts.lock().unwrap(),
        1,
        "A drew exactly one interval"
    );
    assert_eq!(
        *a_exhausted.lock().unwrap(),
        1,
        "A's exhausted path ran once"
    );
    assert_eq!(*a.resets.lock().unwrap(), 1, "A's window was reset once");
    assert_eq!(
        *a.drawn.lock().unwrap(),
        vec![None],
        "A's window exhausted on its first draw"
    );

    // Component B is unaffected: it drew its own increasing intervals and was
    // never reset, even though a sibling component exhausted and reset its own.
    tokio::time::timeout(Duration::from_secs(10), b_task)
        .await
        .expect("healthy component must end within a bound")
        .expect("component task must not panic")
        .expect("B's attempt succeeds after its transient failures");
    assert_eq!(
        *b.resets.lock().unwrap(),
        0,
        "a sibling's reset must not reset B's window"
    );
    assert_eq!(
        *b.drawn.lock().unwrap(),
        // B's own 1.5-multiplier progression, starting at its 20ms interval.
        vec![
            Some(Duration::from_millis(20)),
            Some(Duration::from_millis(30)),
            Some(Duration::from_millis(45)),
        ],
        "B's intervals are its own, untouched by A's exhaustion"
    );
}

/// A fetch task that dies holding a lease must not strand its piece: the lease
/// expires, and expiry-based reclamation returns the piece to the wanted set
/// within the cleanup interval, so the next lease request re-acquires it instead
/// of the fetcher waiting in `Fetching` forever.
#[tokio::test]
async fn test_stranded_lease_reclaimed() {
    let config = LeaseManagerConfig {
        lease_duration: Duration::from_millis(50),
        cleanup_interval: Duration::from_millis(20),
        ..Default::default()
    };
    let mut manager = PieceLeaseManager::new(config);

    let mut wanted = PieceMap::new();
    wanted.set(0);
    manager.set_wanted_pieces(&wanted).await;
    let peer_key = RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default());
    let mut have_map = PieceMap::new();
    have_map.set(0);
    manager.add_peer(&peer_key, &have_map).await;

    // A fetch task acquires a lease and then dies holding it: the lease is never
    // released, stranding piece 0 in `active_leases` — no longer wanted, no
    // longer fetched.
    let lease = manager
        .acquire_lease(&peer_key)
        .await
        .expect("lease for the wanted piece");
    assert_eq!(lease.piece_index(), 0);
    assert_eq!(manager.active_leases_count().await, 1);
    assert_eq!(manager.wanted_pieces_count().await, 0);
    drop(lease);

    // Once the lease has expired, the next lease request reclaims it: the piece
    // is back in `wanted` and is handed out again.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let reclaimed = manager
        .acquire_lease(&peer_key)
        .await
        .expect("stranded piece must be reclaimed after its lease expires");
    assert_eq!(reclaimed.piece_index(), 0);
    assert_eq!(manager.active_leases_count().await, 1);
    assert_eq!(manager.wanted_pieces_count().await, 0);
}

/// The gossip digest gate runs after resolution: the index digest only exists
/// once the share resolves, so the enforceable point is post-resolution. An
/// advertised share key whose index digest differs from the one we want must be
/// rejected — the resolver aborts before reading that share's have map or
/// watching it, and the peer is not chased.
#[tokio::test]
async fn test_index_digest_mismatch_rejects_peer() {
    // Two different contents: the digest we want is not the digest advertised.
    let wanted_file = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let advertised_file = temp_file(0x5au8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let mut wanted_index = Indexer::from_file(wanted_file.path())
        .await
        .expect("indexer")
        .index()
        .await
        .expect("index");
    let mut advertised_index = Indexer::from_file(advertised_file.path())
        .await
        .expect("indexer")
        .index()
        .await
        .expect("index");
    let want_index_digest = wanted_index.digest().expect("index digest");
    let advertised_index_digest = advertised_index.digest().expect("index digest");
    assert_ne!(
        want_index_digest, advertised_index_digest,
        "the fixture must advertise different content"
    );

    // A stub connection serving the advertised share's DHT values locally and
    // recording every read, watch, and app message.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let real_rc = veilid_api.routing_context().unwrap();
    let mut api = StubAPI::new(veilid_api);
    api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
        Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
    }));
    let mut rc = StubRoutingContext::new(api);

    let get_dht_calls: Arc<std::sync::Mutex<Vec<(RecordKey, u32)>>> =
        Arc::new(std::sync::Mutex::new(vec![]));
    let (advertised_key, have_map_key) = stub_share_reads(
        real_rc,
        &mut rc,
        &advertised_index,
        None,
        get_dht_calls.clone(),
    )
    .await;

    let watch_calls: Arc<std::sync::Mutex<Vec<RecordKey>>> =
        Arc::new(std::sync::Mutex::new(vec![]));
    {
        let watch_calls = watch_calls.clone();
        rc.watch_dht_values = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, _, _, _| {
            watch_calls.lock().unwrap().push(key);
            Ok(true)
        }));
    }
    let app_messages: Arc<std::sync::Mutex<Vec<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(vec![]));
    {
        let app_messages = app_messages.clone();
        rc.app_message = Arc::new(tokio::sync::Mutex::new(move |_target, message| {
            app_messages.lock().unwrap().push(message);
            Ok(())
        }));
    }
    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    // The gated resolver: it wants the local content's index digest.
    let resolver = ShareResolver::new_task(
        conn.clone(),
        wanted_file.path().parent().unwrap(),
        want_index_digest,
    );
    let (share_notifier, remote_share_rx) = ShareNotifier::new("fault_test");
    resolver.subscribe(Box::new(share_notifier)).await;

    // The advertised share resolves to different content: resolution aborts
    // before its have map is read or it is watched, and no share is notified.
    let err = resolver
        .add_share(&advertised_key)
        .await
        .expect_err("a share with a different index digest must be rejected");
    assert!(
        index_digest_mismatch(&err).is_some(),
        "expected an index digest mismatch, got: {err:?}"
    );
    assert!(
        !get_dht_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(key, _)| key == &have_map_key),
        "the resolver must not read the have map of a mismatched share"
    );
    assert!(
        watch_calls.lock().unwrap().is_empty(),
        "the resolver must not watch a mismatched share"
    );
    assert!(
        remote_share_rx.try_recv().is_err(),
        "a mismatched share must not be notified"
    );

    // Control: the same share resolves when no index digest is wanted, which
    // proves the abort above is the gate and not an unreadable fixture.
    let ungated = ShareResolver::new_task(
        conn.clone(),
        wanted_file.path().parent().unwrap(),
        [0u8; 32],
    );
    let remote_share = ungated
        .add_share(&advertised_key)
        .await
        .expect("an ungated resolver accepts any share");
    assert_eq!(remote_share.index_digest, advertised_index_digest);
    assert!(
        get_dht_calls
            .lock()
            .unwrap()
            .iter()
            .any(|(key, _)| key == &have_map_key),
        "the ungated resolver reads the have map"
    );
    assert_eq!(
        watch_calls.lock().unwrap().as_slice(),
        std::slice::from_ref(&advertised_key)
    );

    // The peer is rejected, not chased: no app message is sent for it.
    let local_share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: wanted_index.clone(),
        want_index_digest,
        root: wanted_file.path().parent().unwrap().to_path_buf(),
    };
    let (_advertise_peer_handler, advertise_peer_rx) = advertise_peer_handler();
    let peer_gossip = PeerGossip::new(
        conn.clone(),
        local_share,
        resolver,
        Arc::new(advertise_peer_rx),
    )
    .await
    .expect("peer gossip");
    let route_id = RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32]));
    peer_gossip
        .advertise_peer(&advertised_key, &route_id)
        .await
        .expect("rejecting a mismatched peer is not a failure");
    assert!(
        app_messages.lock().unwrap().is_empty(),
        "a peer offering different content must not be chased"
    );
}

/// A peer learned by gossip whose records are gone from the network is dropped,
/// not retried. The failure is the have-map read inside `add_share`: the share
/// record still resolves, but its paired have-map record was never published, so
/// veilid answers `KeyNotFound` for the have-map key (the same shape as the
/// `Key not found: VLD0:<key>` lines in the after-batch seed logs). The gossip
/// task must treat that as terminal: resolve the dead key once, record no peer,
/// chase no peer, and schedule no backoff retry. Reverting the `is_key_not_found`
/// drop in `add_known_peer` makes the error transient, so `backoff_retry!` draws
/// intervals and re-reads the have map until the window exhausts, and both the
/// single-read and no-retry assertions below then fail.
#[tokio::test]
async fn test_key_not_found_drops_peer_without_retry() {
    // One content: the share the dead peer advertises. The resolver is ungated
    // ([0u8; 32]) so the digest gate passes and resolution reaches the have-map
    // read, where the key-not-found is injected.
    let advertised_file = temp_file(0x5au8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let advertised_index = Indexer::from_file(advertised_file.path())
        .await
        .expect("indexer")
        .index()
        .await
        .expect("index");

    // A stub connection serving the advertised share's DHT values locally and
    // recording every read, watch, and app message.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let real_rc = veilid_api.routing_context().unwrap();
    let mut api = StubAPI::new(veilid_api);
    api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
        Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
    }));
    let mut rc = StubRoutingContext::new(api);

    let get_dht_calls: Arc<std::sync::Mutex<Vec<(RecordKey, u32)>>> =
        Arc::new(std::sync::Mutex::new(vec![]));
    let (advertised_key, have_map_key) = stub_share_reads(
        real_rc.clone(),
        &mut rc,
        &advertised_index,
        None,
        get_dht_calls.clone(),
    )
    .await;

    // Read the share's header and index values back so the override below can
    // keep serving them; the have-map key is the one that is gone.
    let mut share_values = std::collections::HashMap::new();
    for subkey in 0..2u32 {
        let value = real_rc
            .get_dht_value(advertised_key.clone(), subkey, false)
            .await
            .unwrap()
            .expect("local DHT value");
        share_values.insert((advertised_key.clone(), subkey), value);
    }

    // The have-map read fails with `KeyNotFound`: the share record resolves, but
    // its paired have-map record was never published. This is the same error the
    // production `open_dht_record`/`read_keys` path surfaces for a missing
    // have-map record; `is_key_not_found` matches it anywhere in the chain.
    {
        let have_map_key = have_map_key.clone();
        let get_dht_calls = get_dht_calls.clone();
        rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, subkey, _| {
            get_dht_calls.lock().unwrap().push((key.clone(), subkey));
            if key == have_map_key {
                return Err(VeilidAPIError::key_not_found(key.opaque()));
            }
            Ok(share_values.get(&(key, subkey)).cloned())
        }));
    }

    let watch_calls: Arc<std::sync::Mutex<Vec<RecordKey>>> =
        Arc::new(std::sync::Mutex::new(vec![]));
    {
        let watch_calls = watch_calls.clone();
        rc.watch_dht_values = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, _, _, _| {
            watch_calls.lock().unwrap().push(key);
            Ok(true)
        }));
    }
    let app_messages: Arc<std::sync::Mutex<Vec<Vec<u8>>>> = Arc::new(std::sync::Mutex::new(vec![]));
    {
        let app_messages = app_messages.clone();
        rc.app_message = Arc::new(tokio::sync::Mutex::new(move |_target, message| {
            app_messages.lock().unwrap().push(message);
            Ok(())
        }));
    }
    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    let resolver = ShareResolver::new_task(
        conn.clone(),
        advertised_file.path().parent().unwrap(),
        [0u8; 32],
    );

    let local_share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: advertised_index.clone(),
        want_index_digest: [0u8; 32],
        root: advertised_file.path().parent().unwrap().to_path_buf(),
    };

    // Drive the gossip task through its run loop so the `backoff_retry!` around
    // `add_known_peer` is exercised: a reverted drop would draw backoff intervals
    // here, which the no-retry assertion below observes.
    let (advertise_peer_tx, advertise_peer_rx) = flume::unbounded();
    let peer_gossip = PeerGossip::new(
        conn.clone(),
        local_share,
        resolver,
        Arc::new(advertise_peer_rx),
    )
    .await
    .expect("peer gossip");

    let cancel = CancellationToken::new();
    // A fast window so a reverted retry exhausts quickly instead of hanging.
    let backoff = RecordingBackoff::new(Duration::from_millis(10), Some(Duration::from_millis(100)));
    let retry = Retry(Arc::new(tokio::sync::Mutex::new(backoff.clone())));
    let cancel_for_task = cancel.clone();
    let run_handle = tokio::spawn(async move {
        peer_gossip.run(cancel_for_task, retry).await
    });

    advertise_peer_tx
        .send(proto::AdvertisePeerRequest {
            key: advertised_key.clone(),
        })
        .expect("send advertise request");

    // Bound the whole observation so a revert fails rather than hangs: the task
    // must attempt the dead key, and any retry it schedules must occur within the
    // fast backoff window.
    tokio::time::timeout(Duration::from_secs(2), async {
        // Wait for the dead key's have-map read to be attempted at least once.
        loop {
            let attempted = get_dht_calls
                .lock()
                .unwrap()
                .iter()
                .any(|(key, _)| key == &have_map_key);
            if attempted {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Let a reverted task exhaust its retries inside the backoff window.
        tokio::time::sleep(Duration::from_millis(300)).await;
    })
    .await
    .expect("the gossip task must attempt the dead key within the bound, not hang");

    cancel.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), run_handle).await;

    // The dead peer is dropped after a single resolve attempt: its have-map is
    // read exactly once and no backoff retry is scheduled. A revert would retry
    // until the window exhausts, drawing intervals and re-reading the have map.
    let have_map_reads = get_dht_calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(key, _)| key == &have_map_key)
        .count();
    assert_eq!(
        have_map_reads, 1,
        "the dead key must be resolved exactly once, not retried"
    );
    assert!(
        backoff.drawn.lock().unwrap().is_empty(),
        "no backoff retry may be scheduled for a dropped peer (a revert retries the dead key)"
    );
    assert!(
        app_messages.lock().unwrap().is_empty(),
        "the dead peer must not be chased"
    );
    assert!(
        watch_calls.lock().unwrap().is_empty(),
        "the dead share must not be watched"
    );
}

/// The have map must survive the subscription race that stranded fetchers in
/// T9: every piece update lands before the seeder subscribes — the old
/// `Share::start` verify loop ran in the same task before the seeder was first
/// polled — and the verifier delivers a completed piece only to handlers
/// subscribed at that instant. The production ordering constructs the seeder
/// (which subscribes), re-verifies every piece, and only then runs; the
/// re-verification must still publish every piece. Neutralizing the
/// re-verification strands the map empty and this test fails.
#[tokio::test]
async fn test_seeder_republishes_pieces_verified_before_subscription() {
    // Two pieces of local content to seed.
    let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS * 2);
    let indexer = Indexer::from_file(tf.path()).await.expect("indexer");
    let mut index = indexer.index().await.expect("index");
    let n_pieces = index.payload().pieces().len();

    let share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: index.clone(),
        want_index_digest: index.digest().expect("index digest"),
        root: tf.path().parent().unwrap().to_path_buf(),
    };
    let verifier = PieceVerifier::new(Arc::new(RwLock::new(index))).await;

    // Reproduce the race: every piece update lands before the seeder
    // subscribes, exactly as Share::start's verify loop did. These statuses
    // are recorded but never delivered — no handler exists yet.
    for (piece_index, piece) in share.want_index.payload().pieces().iter().enumerate() {
        for block_index in 0..piece.block_count() {
            verifier
                .update_piece(PieceState::new(
                    0,
                    piece_index,
                    0,
                    piece.block_count(),
                    block_index,
                ))
                .await
                .expect("update piece");
        }
    }

    // A stub connection that records every have-map write and serves a fresh
    // (empty) record on construction reads.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut rc = StubRoutingContext::new(StubAPI::new(veilid_api));
    rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _| Ok(None)));
    let writes = Arc::new(std::sync::Mutex::new(Vec::<(u32, Vec<u8>)>::new()));
    {
        let writes = writes.clone();
        rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            move |_key, subkey, data: Vec<u8>, _options| {
                writes.lock().unwrap().push((subkey, data.clone()));
                Ok(None)
            },
        ));
    }
    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    // The production ordering: construct the seeder (which subscribes), then
    // re-verify every piece, then run.
    let cancel = CancellationToken::new();
    let (_block_req_handler, block_request_rx) = block_request_handler(cancel.child_token());
    let seeder = Seeder::new(conn, share, verifier.clone(), Arc::new(block_request_rx))
        .await
        .expect("seeder");
    seeder
        .verify_all_pieces()
        .await
        .expect("verify all pieces");
    let seeder_task = tokio::spawn(seeder.run(cancel.clone(), Retry::default()));

    // The re-verification reaches the subscribed seeder: the published map
    // must carry every piece. Poll until the last write holds them all, since
    // the per-piece syncs land one at a time.
    let published = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let complete = writes
                .lock()
                .unwrap()
                .last()
                .map(|(_, data)| {
                    let map = PieceMap::from(data.as_slice());
                    (0..n_pieces).all(|piece_index| map.get(piece_index as u32))
                })
                .unwrap_or(false);
            if complete {
                return writes.lock().unwrap().last().expect("write").1.clone();
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the seeder must publish a have map holding every piece");
    let published_map = PieceMap::from(published.as_slice());
    for piece_index in 0..n_pieces {
        assert!(
            published_map.get(piece_index as u32),
            "piece {piece_index} must be in the published have map"
        );
    }

    // Cancellation ends the seeder with a cancellation error.
    cancel.cancel();
    let err = tokio::time::timeout(Duration::from_secs(5), seeder_task)
        .await
        .expect("seeder task must end on cancellation")
        .expect("seeder task must not panic")
        .expect_err("seeder must end with a cancellation error");
    assert!(
        is_cancelled(&err),
        "expected a cancellation error, got: {err:?}"
    );
}

/// A restarted seeder must resume from the piece map it published before:
/// `Seeder::new` loads the existing record, so a fetcher that already relies on
/// a published piece keeps being served across a restart. A fresh seeder with
/// nothing published starts empty and serves nothing.
#[tokio::test]
async fn test_restarted_seeder_serves_previously_published_pieces() {
    // One piece of local content to seed.
    let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS);
    let indexer = Indexer::from_file(tf.path()).await.expect("indexer");
    let mut index = indexer.index().await.expect("index");

    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let real_rc = veilid_api.routing_context().unwrap();
    let mut api = StubAPI::new(veilid_api);
    // Capture the seeder's block-request replies so the test can observe them.
    let replies = Arc::new(std::sync::Mutex::new(vec![]));
    {
        let replies = replies.clone();
        api.app_call_reply = Arc::new(tokio::sync::Mutex::new(move |call_id, message| {
            replies.lock().unwrap().push((call_id, message));
            Ok(())
        }));
    }
    let mut rc = StubRoutingContext::new(api);
    rc.set_dht_value =
        Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _data, _options| Ok(None)));
    // The published piece map a seeder finds on its record: `None` stands for
    // a record with nothing published yet. The test flips it between phases.
    let published: Arc<std::sync::Mutex<Option<ValueData>>> =
        Arc::new(std::sync::Mutex::new(None));
    {
        let published = published.clone();
        rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(move |_key, _subkey, _watch| {
            Ok(published.lock().unwrap().clone())
        }));
    }
    // The map a previous seeder published: piece 0.
    let published_value = roundtrip_value(&real_rc, &rc, vec![0b1]).await;

    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    let share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: index.clone(),
        want_index_digest: index.digest().expect("index digest"),
        root: tf.path().parent().unwrap().to_path_buf(),
    };
    let verifier = PieceVerifier::new(Arc::new(RwLock::new(index))).await;
    let cancel = CancellationToken::new();
    let (block_req_handler, block_request_rx) = block_request_handler(cancel.child_token());
    let block_request_rx = Arc::new(block_request_rx);

    let block_req = proto::Request::BlockRequest(proto::BlockRequest { piece: 0, block: 0 });
    let app_call = VeilidAppCall::new(
        None,
        None,
        block_req.encode().expect("encode block request"),
        OperationId::from(42u64),
    );

    // Phase A: a fresh seeder finds nothing published and serves no blocks.
    let a_cancel = cancel.child_token();
    let seeder_a = Seeder::new(
        conn.clone(),
        share.clone(),
        verifier.clone(),
        block_request_rx.clone(),
    )
    .await
    .expect("seeder");
    let seeder_a_task = tokio::spawn(seeder_a.run(a_cancel.clone(), Retry::default()));
    block_req_handler.app_call(&app_call);
    let (_, reply) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(reply) = replies.lock().unwrap().first().cloned() {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the fresh seeder must reply to the block request");
    assert!(
        reply.is_empty(),
        "a fresh seeder with nothing published must not serve blocks"
    );
    a_cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), seeder_a_task)
        .await
        .expect("fresh seeder task must end on cancellation")
        .expect("fresh seeder task must not panic")
        .expect_err("fresh seeder must end with a cancellation error");
    replies.lock().unwrap().clear();

    // Phase B: the restarted seeder loads the published map and serves the
    // piece fetchers already rely on.
    *published.lock().unwrap() = Some(published_value.clone());
    let seeder_b = Seeder::new(conn, share, verifier.clone(), block_request_rx)
        .await
        .expect("restarted seeder");
    let seeder_b_task = tokio::spawn(seeder_b.run(cancel.clone(), Retry::default()));
    block_req_handler.app_call(&app_call);
    let (call_id, reply) = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(reply) = replies.lock().unwrap().first().cloned() {
                return reply;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the restarted seeder must reply to the block request");
    assert_eq!(call_id, OperationId::from(42u64));
    assert_eq!(reply.len(), BLOCK_SIZE_BYTES);
    assert!(reply.iter().all(|&b| b == 0xa5));

    // Cancellation ends the restarted seeder with a cancellation error.
    cancel.cancel();
    let err = tokio::time::timeout(Duration::from_secs(5), seeder_b_task)
        .await
        .expect("restarted seeder task must end on cancellation")
        .expect("restarted seeder task must not panic")
        .expect_err("restarted seeder must end with a cancellation error");
    assert!(
        is_cancelled(&err),
        "expected a cancellation error, got: {err:?}"
    );
}

/// A fetcher must complete when the peer's have map completes: the first
/// resolve offers only piece 0, so the pool fetches piece 0 and then stalls on
/// `NoMatchingPieces`. Once the peer publishes piece 1 and the share is
/// re-resolved, the fetcher reads the fresh map, fetches the missing piece, and
/// the index completes — the recovery path must not serve a stale map.
#[tokio::test]
async fn test_fetcher_completes_when_have_map_completes() {
    // Two pieces of remote content; the fetcher has nothing locally.
    let remote_file = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS * 2);
    let indexer = Indexer::from_file(remote_file.path())
        .await
        .expect("indexer");
    let mut remote_index = indexer.index().await.expect("index");
    let n_pieces = remote_index.payload().pieces().len();
    assert_eq!(n_pieces, 2, "the fixture must offer two pieces");
    let want_index_digest = remote_index.digest().expect("index digest");
    let content = vec![0xa5u8; BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS * 2];

    // Local fetch destination: empty, so the fetcher wants every block.
    let fetch_dir = TempDir::new().unwrap();
    let local_index = Index::new(
        fetch_dir.path().to_path_buf(),
        remote_index.payload().clone(),
        remote_index.files().clone(),
    );

    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let real_rc = veilid_api.routing_context().unwrap();
    let mut api = StubAPI::new(veilid_api);
    api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
        Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
    }));
    let mut rc = StubRoutingContext::new(api);

    // Serve the share's header, index, and a swappable have map from local
    // records: the test flips the have map's value between resolves.
    let share_record = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(2).unwrap(), None)
        .await
        .expect("share record")
        .key();
    let have_record = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
        .await
        .expect("have record")
        .key();
    let index_bytes = remote_index.encode().expect("encode index");
    let mut header = Header::from_index(&remote_index, &index_bytes, &[0xde, 0xad, 0xbe, 0xef]);
    header.set_have_map(HaveMapRef::new(have_record.clone(), 1));
    let values: Arc<
        std::sync::Mutex<std::collections::HashMap<(RecordKey, u32), ValueData>>,
    > = Arc::new(std::sync::Mutex::new(
        [
            (
                (share_record.clone(), 0),
                roundtrip_value(&real_rc, &rc, header.encode().expect("encode header")).await,
            ),
            (
                (share_record.clone(), 1),
                roundtrip_value(&real_rc, &rc, index_bytes.clone()).await,
            ),
            (
                (have_record.clone(), 0),
                roundtrip_value(&real_rc, &rc, vec![0b1]).await,
            ),
        ]
        .into_iter()
        .collect(),
    ));
    let have_full = roundtrip_value(&real_rc, &rc, vec![0b11]).await;
    {
        let values = values.clone();
        rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, subkey, _| {
            Ok(values.lock().unwrap().get(&(key, subkey)).cloned())
        }));
    }
    rc.watch_dht_values = Arc::new(tokio::sync::Mutex::new(|_key, _range, _options, _handler| {
        Ok(true)
    }));

    // Serve block requests from the local content.
    {
        let content = content.clone();
        rc.app_call = Arc::new(tokio::sync::Mutex::new(move |_target, message: Vec<u8>| {
            match proto::Request::decode(&message) {
                Ok(proto::Request::BlockRequest(block_req)) => {
                    let offset = (block_req.piece as usize) * PIECE_SIZE_BLOCKS * BLOCK_SIZE_BYTES
                        + (block_req.block as usize) * BLOCK_SIZE_BYTES;
                    Ok(content[offset..offset + BLOCK_SIZE_BYTES].to_vec())
                }
                Ok(_) => Ok(vec![]),
                Err(_) => Ok(vec![]),
            }
        }));
    }
    let mut conn = StubConnection::new(rc);
    conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

    let verifier = PieceVerifier::new(Arc::new(RwLock::new(local_index.clone()))).await;
    let local_share = LocalShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        want_index: local_index,
        want_index_digest,
        root: fetch_dir.path().to_path_buf(),
    };
    let resolver = ShareResolver::new_task(conn.clone(), fetch_dir.path(), want_index_digest);

    // First resolve: the peer offers only piece 0.
    let remote_share = resolver
        .add_share(&share_record)
        .await
        .expect("resolve share");
    assert!(remote_share.have_map.get(0), "the fixture must offer piece 0");
    assert!(
        !remote_share.have_map.get(1),
        "the fixture must not offer piece 1 yet"
    );

    // The fetcher starts from the resolved share, as production does.
    let fetcher =
        Fetcher::new(conn, local_share, verifier.clone(), resolver.clone(), vec![remote_share])
            .await;
    let status_rx = fetcher.subscribe_fetcher_status();
    let cancel = CancellationToken::new();
    let fetcher_task = tokio::spawn(fetcher.run(cancel.clone(), Retry::default()));

    // Production resolves each share key after spawning the fetcher, which
    // registers the peer's have map with the lease manager; mirror that so the
    // pool can acquire leases (the fetch loop does not seed peers itself).
    resolver
        .add_share(&share_record)
        .await
        .expect("prime share");

    // Wait for planning: the fetcher wants every block and is fetching.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Status::FetchProgress { .. } = &*status_rx.borrow() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the fetcher must reach the fetching state");

    // Piece 0 fetches and verifies; the pool then stalls on the partial map.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Status::FetchProgress {
                verify_position, ..
            } = &*status_rx.borrow()
            {
                if *verify_position >= 1 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the fetcher must fetch and verify piece 0 from the partial map");

    // The peer publishes piece 1; re-resolving reads the fresh map.
    values
        .lock()
        .unwrap()
        .insert((have_record.clone(), 0), have_full.clone());
    resolver
        .add_share(&share_record)
        .await
        .expect("re-resolve share");

    // The fetcher reads the fresh map, fetches the missing piece, and the
    // index completes.
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Status::FetchProgress {
                verify_position, ..
            } = &*status_rx.borrow()
            {
                if *verify_position >= n_pieces as u64 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the fetcher must complete when the have map completes");

    // Cancellation ends the completed fetcher normally.
    cancel.cancel();
    let result = tokio::time::timeout(Duration::from_secs(5), fetcher_task)
        .await
        .expect("fetcher task must end on cancellation")
        .expect("fetcher task must not panic");
    assert!(
        result.is_ok(),
        "a completed fetcher must end normally, got: {result:?}"
    );
}

/// A lost block-request reply must not hang the fetcher: `BlockFetcher`
/// bounds the `app_call` reply wait with `BLOCK_REQUEST_TIMEOUT`, so a peer
/// that never replies surfaces an error within that bound instead of hanging
/// the lease join forever (the T9 block-request stall). The stub's `app_call`
/// never returns here — the test holds the stub's `app_call` mutex, so the
/// call hangs at lock acquisition, the "stuck holder" hang mode. Without the
/// bound, `fetch_block` would hang and the test-level timeout below would fire
/// instead of the fetch failing.
#[tokio::test]
async fn test_block_request_timeout_bounds_lost_reply() {
    // One block of remote content, used only to build the `RemoteShareInfo`
    // the fetcher needs to address the request.
    let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES);
    let indexer = Indexer::from_file(tf.path()).await.expect("indexer");
    let mut index = indexer.index().await.expect("index");
    let index_digest = index.digest().expect("index digest");
    let remote_share = Arc::new(RemoteShareInfo {
        key: RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default()),
        header: Header::new([0xab; 32], 42, 1, [0xcd; 99].as_slice(), None, None),
        index,
        index_digest,
        route_id: RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])),
        have_map: PieceMap::new(),
    });

    // A stub routing context whose `app_call` never returns: hold the stub's
    // `app_call` mutex so the fetcher's call hangs at lock acquisition — a
    // lost reply.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let rc = StubRoutingContext::new(StubAPI::new(veilid_api));
    let stuck_app_call = rc.app_call.clone();
    let conn = StubConnection::new(rc);
    let _stuck_holder = stuck_app_call.lock().await;

    let mut block_fetcher =
        BlockFetcher::new(conn, tf.path().parent().unwrap().to_path_buf());
    let block = FileBlockFetch {
        file_index: 0,
        piece_index: 0,
        piece_offset: 0,
        block_index: 0,
    };

    // The fetch must fail within the bound, not hang. On revert (no timeout on
    // the `app_call`), `fetch_block` hangs forever and this test-level timeout
    // fires instead, failing the test rather than hanging the suite.
    let err = tokio::time::timeout(
        BLOCK_REQUEST_TIMEOUT + Duration::from_secs(10),
        block_fetcher.fetch_block(remote_share, &block, true),
    )
    .await
    .expect("block fetch must fail within the request timeout, not hang")
    .expect_err("a lost block reply must surface an error");
    assert!(
        err.to_string().contains("timed out"),
        "expected a block-request timeout error, got: {err:?}"
    );
}
