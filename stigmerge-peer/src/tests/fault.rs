//! Fault-injection tests pinning the resilience mechanisms this sprint adds.

use std::sync::Arc;
use std::time::Duration;

use backoff::{backoff::Backoff, ExponentialBackoff};
use stigmerge_fileindex::{Indexer, BLOCK_SIZE_BYTES, PIECE_SIZE_BLOCKS};
use tempfile::TempDir;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use veilid_core::{
    BareRecordKey, BareRouteId, OperationId, RecordKey, RouteId, VeilidAPIError, VeilidAppCall,
    CRYPTO_KIND_VLD0,
};
use veilnet::connection::{
    testing::{create_test_api, StubAPI, StubConnection, StubRoutingContext},
    RoutingContext, UpdateHandler,
};

use crate::{
    content_addressable::ContentAddressable,
    index_digest_mismatch, is_cancelled,
    peer_gossip::{advertise_peer_handler, PeerGossip},
    piece_leases::{LeaseManagerConfig, PieceLeaseManager},
    piece_map::PieceMap,
    piece_verifier::PieceVerifier,
    proto::{self, Encoder, Header},
    seeder::{block_request_handler, Seeder},
    share_resolver::{ShareNotifier, ShareResolver},
    tests::{stub_share_reads, temp_file},
    types::{LocalShareInfo, PieceState},
    Retry,
};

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
