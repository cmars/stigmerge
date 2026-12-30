use std::{sync::Arc, time::Duration};

use stigmerge_fileindex::Index;
use tokio::{
    select,
    sync::Mutex,
    time::{interval, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, trace, warn};
use veilid_core::{RouteId, Sequencing, Stability, VeilidRouteChange, VALID_CRYPTO_KINDS};
use veilnet::{
    connection::{RoutingContext, UpdateHandler, API},
    Connection,
};

use crate::{
    classify,
    content_addressable::ContentAddressable,
    proto::{Encoder, HaveMapRef, Header, PeerMapRef},
    record::{StableHaveMap, StablePeersRecord, StableShareRecord},
    retry::Retry,
    types::LocalShareInfo,
    CancelError, Failure, Result,
};

pub struct ShareAnnouncer<C: Connection> {
    cancel: CancellationToken,
    retry: Retry,
    conn: C,
    share_announce: Arc<Mutex<ShareAnnounce>>,
    route_change_rx: Arc<flume::Receiver<Vec<RouteId>>>,
}

/// Create the announcer's dead-routes update handler and its channel.
/// `Share::start` registers the handler on the connection exactly once; the
/// channel is shared across task restarts, so restarts never stack update
/// handlers on the shared connection.
pub fn dead_routes_update_handler(
    cancel: CancellationToken,
) -> (
    Box<dyn UpdateHandler + Send + Sync>,
    flume::Receiver<Vec<RouteId>>,
) {
    let (handler, rx) = DeadRoutesHandler::new(cancel);
    (Box::new(handler), rx)
}

impl<C: Connection + Send + Sync + 'static> ShareAnnouncer<C> {
    /// Construct the announcer. The dead-routes update handler is created by
    /// [`dead_routes_update_handler`] and registered on the connection once
    /// by `Share::start`; restarting the announcer task reuses the same
    /// channel, so restarts never stack update handlers.
    pub async fn new(
        cancel: CancellationToken,
        retry: Retry,
        mut conn: C,
        index: Index,
        dead_routes_rx: Arc<flume::Receiver<Vec<RouteId>>>,
    ) -> Result<Self> {
        let cancel = cancel.child_token();
        // Bound construction with the retry backoff: a transient DHT or table
        // error must not end startup, and the attempt is cancel-aware, so a
        // stuck await cannot hang the task. A Permanent error, or an exhausted
        // backoff window, propagates to the caller.
        let mut constructed: Option<ShareAnnounce> = None;
        let cancel_for_retry = cancel.clone();
        let retry_for_construction = retry.clone();
        backoff_retry!(cancel_for_retry, retry_for_construction, {
            let announce = ShareAnnounce::new(&mut conn, index.clone())
                .await
                .map_err(|err| match classify(&err) {
                    Failure::Permanent => backoff::Error::Permanent(err),
                    Failure::Transient | Failure::Cancelled => err.into(),
                })?;
            constructed = Some(announce);
        })?;
        let share_announce =
            constructed.expect("a successful retry implies construction succeeded");
        Ok(Self {
            cancel,
            retry,
            conn,
            share_announce: Arc::new(Mutex::new(share_announce)),
            route_change_rx: dead_routes_rx,
        })
    }

    pub async fn share_info(&self) -> LocalShareInfo {
        let share_announce = self.share_announce.lock().await;
        LocalShareInfo {
            key: share_announce.share_record.share_key().clone(),
            header: share_announce.header.clone(),
            want_index_digest: share_announce.index_digest,
            root: share_announce.index.root().to_path_buf(),
            want_index: share_announce.index.clone(),
        }
    }

    const REANNOUNCE_INTERVAL_SECS: u64 = 600;

    pub async fn run(mut self) -> Result<()> {
        let mut reannounce_interval = interval(Duration::from_secs(Self::REANNOUNCE_INTERVAL_SECS));
        reannounce_interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
        reannounce_interval.reset();
        loop {
            select! {
                _ = self.cancel.cancelled() => {
                    return Err(CancelError.into());
                }
                res = self.route_change_rx.recv_async() => {
                    let mut share_announce = self.share_announce.lock().await;
                    let dead_routes = res?;
                    if dead_routes.contains(&share_announce.route_id) {
                        backoff_retry!(self.cancel, self.retry, {
                            let route_id = share_announce.reannounce(&mut self.conn).await.map_err(backoff::Error::transient)?;
                            debug!(?route_id, "dead route, reannounce");
                        }, {
                            self.conn.reset().await?;
                        })?;
                    }
                }
                _ = reannounce_interval.tick() => {
                    backoff_retry!(self.cancel, self.retry, {
                        let route_id = self.share_announce.lock().await.reannounce(&mut self.conn).await.map_err(backoff::Error::transient)?;
                        info!(?route_id, interval = ?reannounce_interval.period(), "reannounce");
                    }, {
                        self.conn.reset().await?;
                    })?;
                }
            }
        }
    }
}

pub struct ShareAnnounce {
    index: Index,
    index_digest: [u8; 32],
    peers_record: StablePeersRecord,
    share_record: StableShareRecord,
    route_id: RouteId,
    header: Header,
}

impl ShareAnnounce {
    pub async fn new<C: Connection + Send + Sync + 'static>(
        conn: &mut C,
        mut index: Index,
    ) -> Result<ShareAnnounce> {
        let index_digest = index.digest()?;

        // Encode the index once: the share record schema must allocate the same
        // index subkeys the header advertises, so both derive from these bytes.
        let index_bytes = index.encode()?;

        // Establish and open peer & share records. These block on Veilid network attachment.
        let mut peers_record = StablePeersRecord::new_local(conn, &index).await?;
        let have_record = StableHaveMap::new_local(conn, &index).await?;
        let mut share_record =
            StableShareRecord::new_local(conn, &index, index_bytes.as_slice()).await?;

        let (mut header, route_id) = {
            let routing_context = conn.routing_context();
            let route_blob = routing_context
                .api()
                .new_custom_private_route(
                    &VALID_CRYPTO_KINDS,
                    Stability::LowLatency,
                    Sequencing::PreferUnordered,
                )
                .await?;
            (
                Header::from_index(&index, index_bytes.as_slice(), route_blob.blob.as_slice()),
                route_blob.route_id,
            )
        };

        header.set_peer_map(PeerMapRef::new(
            peers_record.key().clone(),
            StablePeersRecord::MAX_PEERS,
        ));
        if let Err(err) = peers_record.load_peers(conn).await {
            warn!(?err, peers_key = ?peers_record.key(), "failed to load peers");
        }

        header.set_have_map(HaveMapRef::new(
            have_record.key().clone(),
            have_record.subkeys(),
        ));

        share_record.write_header(conn, &header).await?;
        share_record.write_index(conn, &index).await?;

        Ok(ShareAnnounce {
            index,
            index_digest,
            peers_record,
            share_record,
            route_id,
            header,
        })
    }

    #[instrument(skip_all, err)]
    async fn reannounce<C: Connection + Send + Sync + 'static>(
        &mut self,
        conn: &mut C,
    ) -> Result<RouteId> {
        {
            conn.require_attachment().await?;
        }

        let route_id = {
            let routing_context = conn.routing_context();

            // Attempt to release a prior route
            if let Err(err) = routing_context
                .api()
                .release_private_route(self.route_id.clone())
            {
                debug!(?err, route_id = ?self.route_id, "release prior private route");
            }

            // Establish a new route
            let route_blob = routing_context
                .api()
                .new_custom_private_route(
                    &VALID_CRYPTO_KINDS,
                    Stability::LowLatency,
                    Sequencing::PreferUnordered,
                )
                .await?;
            // Update header with new route data
            self.header.set_route_data(route_blob.blob);
            self.route_id = route_blob.route_id.clone();
            route_blob.route_id
        };

        self.header.set_peer_map(PeerMapRef::new(
            self.peers_record.key().clone(),
            StablePeersRecord::MAX_PEERS,
        ));

        // Write updated share header
        self.share_record.write_header(conn, &self.header).await?;
        Ok(route_id)
    }
}

struct DeadRoutesHandler {
    cancel: CancellationToken,
    dead_routes_tx: flume::Sender<Vec<RouteId>>,
}

impl DeadRoutesHandler {
    fn new(cancel: CancellationToken) -> (DeadRoutesHandler, flume::Receiver<Vec<RouteId>>) {
        let (route_change_tx, route_change_rx) = flume::unbounded();
        (
            Self {
                cancel,
                dead_routes_tx: route_change_tx,
            },
            route_change_rx,
        )
    }
}

impl UpdateHandler for DeadRoutesHandler {
    fn route_change(&self, change: &VeilidRouteChange) {
        if change.dead_routes.is_empty() {
            return;
        }
        // A consumer that is already gone is not a dead task to diagnose: a
        // failed startup drops the channel's last receiver before the
        // announcer task is ever spawned, and the app is exiting, so warning
        // on every later route change would bury the startup error. Stay
        // quiet when no receiver is left.
        if self.dead_routes_tx.is_disconnected() {
            debug!(
                dead_routes = ?change.dead_routes,
                "route change dropped: consumer already gone"
            );
            return;
        }
        // A SendError means the consumer task died while the app was running;
        // cancelling here would turn one dead task into an app-wide shutdown,
        // so the handler logs the dead consumer and leaves the supervision
        // response to the supervisor.
        if let Err(err) = self.dead_routes_tx.send(change.dead_routes.to_owned()) {
            warn!(?err, "route change consumer task is dead");
        }
    }
    fn shutdown(&self) {
        trace!("shutdown");
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use stigmerge_fileindex::{FileSpec, Indexer, PayloadPiece};
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use veilid_core::{
        BareRouteId, RecordKey, RouteBlob, RouteId, VeilidAPIError, CRYPTO_KIND_VLD0,
    };
    use veilnet::connection::testing::{
        create_test_api, StubAPI, StubConnection, StubRoutingContext,
    };

    use crate::{
        content_addressable::ContentAddressable,
        proto::{Decoder, Header},
        share_announcer::{dead_routes_update_handler, ShareAnnounce, ShareAnnouncer},
        tests::temp_file,
        Retry,
    };

    #[tokio::test]
    async fn test_announce() {
        // Create a test file and index
        let tf = temp_file(0xa5u8, 65536);
        let indexer = Indexer::from_file(std::env::temp_dir().join(tf.path()).as_path())
            .await
            .expect("indexer");
        let index = indexer.index().await.expect("index");

        // Create a connection with mock behavior
        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let mut api = StubAPI::new(veilid_api);
        api.new_custom_private_route = Arc::new(tokio::sync::Mutex::new(|_, _, _| {
            Ok(RouteBlob {
                route_id: RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32])),
                blob: b"route data".to_vec(),
            })
        }));

        let mut routing_context = StubRoutingContext::new(api);
        let set_dht_key_calls = Arc::new(std::sync::Mutex::new(vec![]));
        {
            let set_dht_key_calls = set_dht_key_calls.clone();
            routing_context.set_dht_value = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, subkey, data, _| {
                    set_dht_key_calls.lock().unwrap().push((key, subkey, data));
                    Ok(None)
                },
            ));
        }
        // Stub get_dht_value to return None (no existing peers)
        routing_context.get_dht_value = Arc::new(tokio::sync::Mutex::new(
            move |_key: RecordKey, _subkey, _force_refresh| Ok(None),
        ));

        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

        let fake_route_id = RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32]));

        let announce = ShareAnnounce::new(&mut conn, index.clone())
            .await
            .expect("announce");

        let set_dht_key_calls = set_dht_key_calls.lock().unwrap();
        assert_eq!(set_dht_key_calls.len(), 2);

        assert_eq!(&set_dht_key_calls[0].0, announce.share_record.share_key());
        let announced_header = Header::decode(set_dht_key_calls[0].2.as_slice()).unwrap();
        assert_eq!(announced_header.route_data(), b"route data".as_slice());

        let (payload_pieces, file_specs) =
            <(Vec<PayloadPiece>, Vec<FileSpec>)>::decode(set_dht_key_calls[1].2.as_slice())
                .unwrap();
        assert_eq!(payload_pieces.len(), 1);
        assert_eq!(file_specs.len(), 1);
        assert_eq!(index.payload().pieces(), &payload_pieces);

        assert_eq!(announce.route_id, fake_route_id);
    }

    #[tokio::test]
    async fn test_reannounce() {
        // Create a test file and index
        let tf = temp_file(0xa5u8, 65536);
        let indexer = Indexer::from_file(std::env::temp_dir().join(tf.path()).as_path())
            .await
            .expect("indexer");
        let index = indexer.index().await.expect("index");

        // Create a connection with mock behavior
        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let mut api = StubAPI::new(veilid_api);

        // Mock route creation - first for initial announce, then for reannounce
        let route_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let route_counter_clone = route_counter.clone();
        api.new_custom_private_route = Arc::new(tokio::sync::Mutex::new(move |_, _, _| {
            let count = route_counter_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let route_id = if count == 0 {
                RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32])) // Initial route
            } else {
                RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0x5au8; 32])) // Reannounce route
            };
            let route_data = if count == 0 {
                b"initial route data".to_vec()
            } else {
                b"updated route data".to_vec()
            };
            Ok(RouteBlob {
                route_id,
                blob: route_data,
            })
        }));

        let release_private_route_calls = Arc::new(std::sync::Mutex::new(vec![]));
        {
            let release_private_route_calls = release_private_route_calls.clone();
            api.release_private_route = Arc::new(std::sync::Mutex::new(move |route_id| {
                release_private_route_calls.lock().unwrap().push(route_id);
                Ok(())
            }));
        }

        let mut routing_context = StubRoutingContext::new(api);
        let set_dht_key_calls = Arc::new(std::sync::Mutex::new(vec![]));
        {
            let set_dht_key_calls = set_dht_key_calls.clone();
            routing_context.set_dht_value = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, subkey, data, _| {
                    set_dht_key_calls.lock().unwrap().push((key, subkey, data));
                    Ok(None)
                },
            ));
        }
        // Stub get_dht_value to return None (no existing peers)
        routing_context.get_dht_value = Arc::new(tokio::sync::Mutex::new(
            move |_key: RecordKey, _subkey, _force_refresh| Ok(None),
        ));

        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

        // Create initial announce
        let mut announce = ShareAnnounce::new(&mut conn, index.clone())
            .await
            .expect("announce");

        // Clear the initial calls to focus on reannounce
        set_dht_key_calls.lock().unwrap().clear();
        release_private_route_calls.lock().unwrap().clear();

        // Call reannounce
        let new_route_id = announce.reannounce(&mut conn).await.expect("reannounce");

        // Verify the old route was released
        let release_calls = release_private_route_calls.lock().unwrap();
        assert_eq!(release_calls.len(), 1);
        assert_eq!(
            release_calls[0],
            RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32]))
        ); // Initial route

        // Verify the new route ID
        assert_eq!(
            new_route_id,
            RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0x5au8; 32]))
        ); // Updated route

        // Verify the header was updated with new route data
        let set_dht_calls = set_dht_key_calls.lock().unwrap();
        assert_eq!(set_dht_calls.len(), 1); // Only header should be written during reannounce

        assert_eq!(&set_dht_calls[0].0, announce.share_record.share_key());
        let updated_header = Header::decode(set_dht_calls[0].2.as_slice()).unwrap();
        assert_eq!(
            updated_header.route_data(),
            b"updated route data".as_slice()
        );
    }

    /// A transient route-creation error must not end construction: the retry
    /// backoff re-invokes `ShareAnnounce::new`, and the second attempt
    /// succeeds. A Permanent error would propagate instead; this pins the
    /// transient-retry path that keeps a transient DHT error from ending
    /// startup.
    #[tokio::test]
    async fn test_announce_construction_retries_transient_error() {
        // Create a test file and index
        let tf = temp_file(0xa5u8, 65536);
        let indexer = Indexer::from_file(std::env::temp_dir().join(tf.path()).as_path())
            .await
            .expect("indexer");
        let mut index = indexer.index().await.expect("index");
        let want_digest = index.digest().expect("index digest");

        // Create a connection with mock behavior
        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let mut api = StubAPI::new(veilid_api);
        // The first route creation fails transiently; the retry must re-invoke
        // construction and succeed on the second attempt.
        let route_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let route_calls = route_calls.clone();
            api.new_custom_private_route = Arc::new(tokio::sync::Mutex::new(move |_, _, _| {
                let call = route_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if call == 0 {
                    Err(VeilidAPIError::TryAgain {
                        message: "injected transient failure".into(),
                    })
                } else {
                    Ok(RouteBlob {
                        route_id: RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32])),
                        blob: b"route data".to_vec(),
                    })
                }
            }));
        }

        let mut routing_context = StubRoutingContext::new(api);
        routing_context.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            |_key: RecordKey, _subkey, _data, _options| Ok(None),
        ));
        routing_context.get_dht_value = Arc::new(tokio::sync::Mutex::new(
            |_key: RecordKey, _subkey, _force_refresh| Ok(None),
        ));

        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

        let cancel = CancellationToken::new();
        let (_handler, dead_routes_rx) = dead_routes_update_handler(cancel.clone());
        let announcer = ShareAnnouncer::new(
            cancel,
            Retry::default(),
            conn,
            index,
            Arc::new(dead_routes_rx),
        )
        .await
        .expect("a transient route error must be retried, not propagate");
        assert_eq!(
            route_calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "construction must retry the failed route creation exactly once"
        );
        let share_info = announcer.share_info().await;
        assert_eq!(share_info.want_index_digest, want_digest);
    }
}
