use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::Arc,
};

use tokio::{select, sync::Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{instrument, trace, warn};
use veilid_core::{RecordKey, RouteId, ValueSubkeyRangeSet, VeilidRouteChange};
use veilnet::{
    connection::{RoutingContext, UpdateHandler, API},
    Connection,
};

use crate::{
    content_addressable::ContentAddressable,
    error::{is_key_not_found, CancelError, IndexDigestMismatch},
    piece_map::PieceMap,
    record::{StableHaveMap, StableShareRecord},
    types::RemoteShareInfo,
    Error, Result, Retry,
};

/// Where a resolved share's have map came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaveMapSource {
    /// Read from the peer's published have-map record.
    Published,
    /// The have-map record was not yet in the DHT (`KeyNotFound`): the seeder
    /// creates the record in `ShareAnnounce::new` but writes it only on its
    /// first sync, so the resolver assumed a full map and lets the seeder's
    /// `has_piece` guard reject pieces it lacks.
    AssumedFull,
}

/// A have map with every piece set, sized by the index's piece count: the
/// optimistic stand-in for a seeder that has not published its have-map record
/// yet. The wanted-piece plan comes from the index, so a full map only widens
/// what the lease manager may offer; the seeder rejects pieces it lacks.
pub fn assumed_full_have_map(index: &stigmerge_fileindex::Index) -> PieceMap {
    let n_pieces = index.payload().pieces().len();
    let mut have_map = PieceMap::new();
    for piece_index in 0..n_pieces {
        have_map.set(TryInto::<u32>::try_into(piece_index).unwrap());
    }
    have_map
}

#[derive(Clone)]
pub struct ShareResolver<C: Connection> {
    inner: Arc<Mutex<ShareResolverInner<C>>>,
}

struct TaskArgs<C: Connection> {
    cancel: CancellationToken,
    retry: Retry,
    dead_routes_rx: Arc<flume::Receiver<Vec<RouteId>>>,
    inner: Arc<Mutex<ShareResolverInner<C>>>,
}

/// Create the resolver's dead-routes update handler and its channel.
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

impl<C: Connection + Send + Sync + 'static> ShareResolver<C> {
    /// Construct the resolver. The dead-routes update handler is created by
    /// [`dead_routes_update_handler`] and registered on the connection once
    /// by `Share::start`; restarting the resolver task reuses the same
    /// channel, so restarts never stack update handlers.
    ///
    /// `want_index_digest` is the index digest of the content this node wants:
    /// resolving a share whose index digest differs aborts before its have map
    /// is read or watched. `[0u8; 32]` means no wanted digest: accept any share.
    pub fn new_task(conn: C, root: &Path, want_index_digest: [u8; 32]) -> Self {
        let inner = Arc::new(Mutex::new(ShareResolverInner::new(
            conn,
            root,
            want_index_digest,
        )));
        Self { inner }
    }

    /// Produce the resolver's supervision-loop future for a supervisor factory
    /// closure. Re-invoking restarts the task with fresh backoff state; the
    /// resolver state (shared with the gossip and fetch tasks) and the
    /// dead-routes channel survive restarts.
    pub fn task_future(
        &self,
        cancel: CancellationToken,
        retry: Retry,
        dead_routes_rx: Arc<flume::Receiver<Vec<RouteId>>>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>> {
        let inner = self.inner.clone();
        Box::pin(async move {
            Self::run(TaskArgs {
                cancel,
                retry,
                dead_routes_rx,
                inner,
            })
            .await
        })
    }

    pub async fn subscribe(&self, handler: Box<dyn ShareHandler + Send + Sync>) {
        self.inner.lock().await.add_share_handler(handler).await
    }

    /// Resolve a remote share and watch it. A share whose index digest differs
    /// from the resolver's wanted digest aborts with an index-digest-mismatch
    /// error (detected with [`index_digest_mismatch`](crate::index_digest_mismatch))
    /// before its have map is read or watched.
    #[instrument(skip(self), err)]
    pub async fn add_share(&self, key: &RecordKey) -> Result<RemoteShareInfo> {
        let share_info = self.inner.lock().await.resolve_and_watch(key).await?;
        Ok(share_info)
    }

    /// The source of the have map from the most recent resolve of `key`: whether
    /// it was read from the peer's published record or assumed full because the
    /// record was not yet in the DHT. `None` if `key` has never been resolved.
    /// The fetcher uses this to tell a productive peer (real map) from one still
    /// unproductive (assumed map) when resetting its pool-restart backoff.
    pub async fn have_map_source(&self, key: &RecordKey) -> Option<HaveMapSource> {
        self.inner.lock().await.have_map_sources.get(key).copied()
    }

    pub async fn refresh_share(&self, route_id: &RouteId) -> Result<()> {
        let mut inner = self.inner.lock().await;
        let share = {
            inner
                .remote_shares
                .get(route_id)
                .ok_or(Error::msg("route_id not found"))?
                .clone()
        };
        inner.refresh(share).await?;
        Ok(())
    }

    pub async fn remove_share(&self, key: &RecordKey) -> Result<()> {
        self.inner.lock().await.remove(key).await?;
        Ok(())
    }

    async fn run(args: TaskArgs<C>) -> Result<()> {
        loop {
            select! {
                _ = args.cancel.cancelled() => {
                    return Err(CancelError.into());
                }
                res = args.dead_routes_rx.recv_async() => {
                    let dead_routes = res?;
                    for dead_route in dead_routes.iter() {
                        let share = {
                            args.inner.lock().await.remote_shares.get(dead_route).cloned()
                        };
                        if let Some(share) = share {
                            backoff_retry!(args.cancel, args.retry, {
                                args.inner.lock().await.refresh(share.clone()).await?;
                            })?;
                        }
                    }
                }
            }
        }
    }
}

struct ShareResolverInner<C: Connection> {
    conn: C,
    root: PathBuf,
    /// The index digest of the content this node wants; `[0u8; 32]` accepts any
    /// share.
    want_index_digest: [u8; 32],
    remote_shares: HashMap<RouteId, RemoteShareInfo>,
    /// The have-map source of each resolved share, keyed by share key: whether
    /// the last resolve read the peer's published record or assumed a full map.
    have_map_sources: HashMap<RecordKey, HaveMapSource>,
    handlers: HandlerChain,
}

impl<C: Connection + Send + Sync + 'static> ShareResolverInner<C> {
    fn new(conn: C, root: &Path, want_index_digest: [u8; 32]) -> Self {
        Self {
            conn,
            root: root.to_path_buf(),
            want_index_digest,
            remote_shares: HashMap::new(),
            have_map_sources: HashMap::new(),
            handlers: HandlerChain::default(),
        }
    }

    async fn add_share_handler(&mut self, handler: Box<dyn ShareHandler + Send + Sync>) {
        self.handlers.add(handler);
    }

    #[instrument(skip(self), err)]
    async fn resolve_and_watch(&mut self, key: &RecordKey) -> Result<RemoteShareInfo> {
        {
            self.conn.require_attachment().await?;
        }
        // Ensure record is open before reading
        let (_, header) = StableShareRecord::new_remote(&mut self.conn, key).await?;
        trace!(
            ?key,
            want_index_digest = hex::encode(header.payload_digest()),
            "read header"
        );
        let mut index =
            StableShareRecord::read_index(&mut self.conn, key, &header, self.root.as_path())
                .await?;
        let index_digest = index.digest()?;
        trace!(?key, index_digest = hex::encode(index_digest), "read index");

        // The index digest only exists once the share resolves, so this is the
        // earliest point the gate can run: abort before reading the have map or
        // watching the share, so a share offering different content is never
        // recorded, watched, or notified.
        let want = self.want_index_digest;
        if want != [0u8; 32] && want != index_digest {
            return Err(Error::new(IndexDigestMismatch {
                want,
                got: index_digest,
            }));
        }

        let have_map = match header.have_map() {
            Some(have_map_ref) => {
                match StableHaveMap::read_remote(&mut self.conn, have_map_ref.key(), &index).await {
                    Ok(have_map) => {
                        self.have_map_sources
                            .insert(key.clone(), HaveMapSource::Published);
                        have_map
                    }
                    // The have map is a lease-filtering optimization, not a fetch
                    // dependency: the seeder creates the record in
                    // `ShareAnnounce::new` but writes it only on its first sync,
                    // so a share resolved in that window references a record key
                    // that is not yet in the DHT. The wanted-piece plan comes from
                    // the index, and the seeder's `has_piece` guard replies `None`
                    // for pieces it lacks, so assume the peer has every piece
                    // instead of treating the missing record as terminal. An empty
                    // map (record present, zero bits) is a positive statement that
                    // the peer has nothing yet and keeps its own value.
                    Err(err) if is_key_not_found(&err) => {
                        warn!(
                            ?key,
                            "have map not published yet; assuming the peer has every piece"
                        );
                        self.have_map_sources
                            .insert(key.clone(), HaveMapSource::AssumedFull);
                        assumed_full_have_map(&index)
                    }
                    Err(err) => return Err(err),
                }
            }
            None => {
                return Err(Error::msg("missing have map"));
            }
        };

        let routing_context = self.conn.routing_context();
        let route_id = routing_context
            .api()
            .import_remote_private_route(header.route_data().to_vec())?;
        trace!(?key, ?route_id, "private route to remote");

        routing_context
            .watch_dht_values(
                key.clone(),
                Some(ValueSubkeyRangeSet::single(0)),
                None,
                None,
            )
            .await?;

        let share = RemoteShareInfo {
            key: key.clone(),
            header: header.clone(),
            index,
            index_digest,
            route_id,
            have_map,
        };
        self.remote_shares
            .insert(share.route_id.clone(), share.clone());
        self.handlers.share_changed(&share)?;
        Ok(share)
    }

    async fn refresh(&mut self, mut share: RemoteShareInfo) -> Result<()> {
        {
            self.conn.require_attachment().await?;
        }
        let header = StableShareRecord::read_header(&mut self.conn, &share.key).await?;
        if header.route_data() == share.header.route_data() {
            return Ok(());
        }

        let routing_context = self.conn.routing_context();
        let route_id = routing_context
            .api()
            .import_remote_private_route(header.route_data().to_vec())?;
        let prior_route_id = share.route_id;
        share.route_id = route_id;
        if let Err(err) = routing_context.api().release_private_route(prior_route_id) {
            warn!(?err, route_id = ?share.route_id, "release prior route");
        }

        self.remote_shares
            .insert(share.route_id.clone(), share.clone());
        self.handlers.share_changed(&share)?;
        Ok(())
    }

    async fn remove(&mut self, key: &RecordKey) -> Result<()> {
        let routing_context = self.conn.routing_context();
        if let Err(err) = routing_context
            .cancel_dht_watch(key.clone(), Some(ValueSubkeyRangeSet::single(0)))
            .await
        {
            warn!(?err, ?key, "cancel share watch");
        }

        let share = { self.remote_shares.values().find(|s| &s.key == key).cloned() };
        if let Some(share) = share {
            self.remote_shares.remove(&share.route_id);
        }
        Ok(())
    }
}

pub trait ShareHandler {
    fn share_changed(&mut self, share: &RemoteShareInfo) -> Result<()>;
}

pub struct ShareNotifier {
    remote_share_tx: flume::Sender<RemoteShareInfo>,
    label: String,
}

impl ShareNotifier {
    pub fn new(label: &str) -> (Self, flume::Receiver<RemoteShareInfo>) {
        let (remote_share_tx, remote_share_rx) = flume::unbounded();
        (
            Self {
                remote_share_tx,
                label: label.to_string(),
            },
            remote_share_rx,
        )
    }
}

impl ShareHandler for ShareNotifier {
    #[instrument(skip_all, fields(label = self.label), err)]
    fn share_changed(&mut self, share: &RemoteShareInfo) -> Result<()> {
        self.remote_share_tx.send(share.clone())?;
        Ok(())
    }
}

#[derive(Default)]
struct HandlerChain {
    handlers: Vec<Box<dyn ShareHandler + Send + Sync>>,
}

impl HandlerChain {
    fn add(&mut self, handler: Box<dyn ShareHandler + Send + Sync>) {
        self.handlers.push(handler);
    }
}

impl ShareHandler for HandlerChain {
    #[instrument(skip_all, fields(key = ?share.key))]
    fn share_changed(&mut self, share: &RemoteShareInfo) -> Result<()> {
        let mut to_remove = VecDeque::new();
        for (i, handler) in self.handlers.iter_mut().enumerate() {
            if let Err(err) = handler.share_changed(share) {
                warn!(?err);
                to_remove.push_back(i);
            }
        }
        if !to_remove.is_empty() {
            self.handlers = self
                .handlers
                .drain(..)
                .enumerate()
                .filter(|(i, _)| {
                    if to_remove.is_empty() {
                        return true;
                    }
                    if to_remove[0] != *i {
                        true
                    } else {
                        to_remove.pop_front();
                        false
                    }
                })
                .map(|(_, h)| h)
                .collect();
        }
        Ok(())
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
        if !change.dead_remote_routes.is_empty() {
            // A SendError means the consumer task is already dead; cancelling
            // here would turn one dead task into an app-wide shutdown, so the
            // handler logs the dead consumer and leaves the supervision
            // response to the supervisor.
            if let Err(err) = self
                .dead_routes_tx
                .send(change.dead_remote_routes.to_owned())
            {
                warn!(?err, "route change consumer task is dead");
            }
        }
    }
    fn shutdown(&self) {
        trace!("shutdown");
        self.cancel.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::{str::FromStr, sync::Arc};

    use stigmerge_fileindex::{Indexer, BLOCK_SIZE_BYTES, PIECE_SIZE_BLOCKS};
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;
    use veilid_core::{
        BareRouteId, DHTSchema, RecordKey, RouteId, ValueSubkeyRangeSet, VeilidAPIError,
        CRYPTO_KIND_VLD0,
    };
    use veilnet::connection::{
        testing::{create_test_api, StubAPI, StubConnection, StubRoutingContext},
        RoutingContext,
    };

    use crate::{
        content_addressable::ContentAddressable,
        piece_map::PieceMap,
        proto::{Encoder, HaveMapRef, Header, PeerMapRef},
        retry::Retry,
        share_resolver::{dead_routes_update_handler, HaveMapSource, ShareResolver},
        tests::temp_file,
    };

    // ValueData has no public constructor. Populate local records and replay their
    // values so resolver reads can be observed without contacting the network.
    async fn stub_share_reads(
        real_rc: veilid_core::RoutingContext,
        rc: &mut StubRoutingContext,
        index: &stigmerge_fileindex::Index,
        peer_map: Option<PeerMapRef>,
        calls: Arc<std::sync::Mutex<Vec<(RecordKey, u32)>>>,
    ) -> (RecordKey, RecordKey) {
        let share = rc
            .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(2).unwrap(), None)
            .await
            .unwrap()
            .key();
        let have = rc
            .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
            .await
            .unwrap()
            .key();
        let index_bytes = index.encode().expect("encode index");
        let mut header = Header::from_index(index, &index_bytes, &[0xde, 0xad, 0xbe, 0xef]);
        header.set_have_map(HaveMapRef::new(have.clone(), 1));
        if let Some(peer_map) = peer_map {
            header.set_peer_map(peer_map);
        }
        let mut values = std::collections::HashMap::new();
        for (key, subkey, bytes) in [
            (&share, 0, header.encode().expect("encode header")),
            (&share, 1, index_bytes),
            (&have, 0, vec![0u8; 100]),
        ] {
            real_rc
                .set_dht_value(key.clone(), subkey, bytes, None)
                .await
                .unwrap();
            let value = real_rc
                .get_dht_value(key.clone(), subkey, false)
                .await
                .unwrap()
                .expect("local DHT value");
            values.insert((key.clone(), subkey), value);
        }
        rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, subkey, _| {
            calls.lock().unwrap().push((key.clone(), subkey));
            Ok(values.get(&(key, subkey)).cloned())
        }));
        (share, have)
    }

    #[tokio::test]
    async fn test_resolve_index() {
        let tf = temp_file(0xa5u8, 65536);
        let indexer = Indexer::from_file(std::env::temp_dir().join(tf.path()).as_path())
            .await
            .expect("indexer");
        let mut index = indexer.index().await.expect("index");
        // Create a connection with mock behavior
        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let real_rc = veilid_api.routing_context().unwrap();
        let mut api = StubAPI::new(veilid_api);

        // Mock route import
        api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
            Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
        }));

        let get_dht_calls = Arc::new(std::sync::Mutex::new(vec![]));
        let watch_calls = Arc::new(std::sync::Mutex::new(vec![]));
        let cancel_watch_calls = Arc::new(std::sync::Mutex::new(Vec::<RecordKey>::new()));

        let mut routing_context = StubRoutingContext::new(api);
        let (fake_key, _) = stub_share_reads(
            real_rc,
            &mut routing_context,
            &index,
            None,
            get_dht_calls.clone(),
        )
        .await;

        {
            let watch_calls = watch_calls.clone();
            routing_context.watch_dht_values = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, _values: Option<ValueSubkeyRangeSet>, _expiration, _count| {
                    watch_calls.lock().unwrap().push(key);
                    Ok(true) // Return true instead of ()
                },
            ));
        }

        {
            let cancel_watch_calls = cancel_watch_calls.clone();
            routing_context.cancel_dht_watch = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, _values: Option<ValueSubkeyRangeSet>| {
                    cancel_watch_calls.lock().unwrap().push(key);
                    Ok(true) // Return true instead of ()
                },
            ));
        }
        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));
        conn.add_update_handler = Arc::new(std::sync::Mutex::new(|_| ()));

        let cancel = CancellationToken::new();
        let retry = Retry::default();
        let (dead_routes_handler, dead_routes_rx) =
            dead_routes_update_handler(cancel.child_token());
        veilnet::Connection::add_update_handler(&conn, dead_routes_handler);
        let index_digest = index.digest().expect("index digest");
        let resolver = ShareResolver::new_task(conn, index.root(), index_digest);
        let resolver_task = resolver.task_future(cancel.clone(), retry, Arc::new(dead_routes_rx));

        // Test adding a share - this should resolve to index
        let share_info = resolver.add_share(&fake_key).await.expect("add share");

        // Verify the resolved share info
        assert_eq!(share_info.key, fake_key);
        assert_eq!(share_info.index.root(), index.root());

        // Verify the header was created correctly
        let expected_index_bytes = index.encode().expect("encode index");
        let expected_header = Header::from_index(
            &index,
            expected_index_bytes.as_slice(),
            &[0xde, 0xad, 0xbe, 0xef],
        );
        assert_eq!(share_info.header.route_data(), expected_header.route_data());

        // Verify DHT calls were made
        let get_dht_calls = get_dht_calls.lock().unwrap();
        assert_eq!(get_dht_calls.len(), 3); // Header (subkey 0) and index (subkey 1), have map
        assert_eq!(get_dht_calls[0].0, fake_key);
        assert_eq!(get_dht_calls[0].1, 0); // Header subkey
        assert_eq!(get_dht_calls[1].0, fake_key);
        assert_eq!(get_dht_calls[1].1, 1); // Index subkey

        let watch_calls = watch_calls.lock().unwrap();
        assert_eq!(watch_calls.len(), 1);
        assert_eq!(watch_calls[0], fake_key);

        // Test removing the share
        resolver
            .remove_share(&fake_key)
            .await
            .expect("remove share");

        let cancel_watch_calls = cancel_watch_calls.lock().unwrap();
        assert_eq!(cancel_watch_calls.len(), 1);
        assert_eq!(cancel_watch_calls[0], fake_key);

        // Initiate a shutdown
        cancel.cancel();

        // Service run terminates
        resolver_task.await.unwrap_err();
    }

    #[tokio::test]
    async fn test_resolve_header() {
        let tf = temp_file(0xa5u8, 65536);
        let indexer = Indexer::from_file(std::env::temp_dir().join(tf.path()).as_path())
            .await
            .expect("indexer");
        let mut index = indexer.index().await.expect("index");

        let fake_peer_map_key =
            RecordKey::from_str("VLD0:hIfQGdXUq-oO5wwzODJukR7zOGwpNznKYaFoh6uTp2A").expect("key");

        // Create a connection with mock behavior
        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let real_rc = veilid_api.routing_context().unwrap();
        let mut api = StubAPI::new(veilid_api);

        // Mock route import
        api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
            Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
        }));

        let get_dht_calls = Arc::new(std::sync::Mutex::new(vec![]));
        let watch_calls = Arc::new(std::sync::Mutex::new(vec![]));

        let mut routing_context = StubRoutingContext::new(api);
        let (fake_key, fake_have_map_key) = stub_share_reads(
            real_rc,
            &mut routing_context,
            &index,
            Some(PeerMapRef::new(fake_peer_map_key.clone(), 1)),
            get_dht_calls.clone(),
        )
        .await;

        {
            let watch_calls = watch_calls.clone();
            routing_context.watch_dht_values = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, _values: Option<ValueSubkeyRangeSet>, _expiration, _count| {
                    watch_calls.lock().unwrap().push(key);
                    Ok(true) // Return true instead of ()
                },
            ));
        }
        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));
        conn.add_update_handler = Arc::new(std::sync::Mutex::new(|_| ()));

        let cancel = CancellationToken::new();
        let retry = Retry::default();
        let (dead_routes_handler, dead_routes_rx) =
            dead_routes_update_handler(cancel.child_token());
        veilnet::Connection::add_update_handler(&conn, dead_routes_handler);
        let index_digest = index.digest().expect("index digest");
        let resolver = ShareResolver::new_task(conn, index.root(), index_digest);
        let resolver_task = resolver.task_future(cancel.clone(), retry, Arc::new(dead_routes_rx));

        // Test adding a share - this should resolve to header with peer_map and have_map
        let share_info = resolver.add_share(&fake_key).await.expect("add share");

        // Verify the resolved share info
        assert_eq!(share_info.key, fake_key);
        assert_eq!(share_info.index.root(), index.root());

        // Verify the header was created correctly with peer_map and have_map
        assert_eq!(
            share_info.header.have_map().map(|m| m.key()),
            Some(&fake_have_map_key),
        );
        assert_eq!(
            share_info.header.peer_map().map(|m| m.key()),
            Some(&fake_peer_map_key)
        );
        assert_eq!(
            share_info.header.have_map().map(|m| m.subkeys()),
            Some(1u16)
        );
        assert_eq!(
            share_info.header.peer_map().map(|m| m.subkeys()),
            Some(1u16)
        );

        // Verify DHT calls were made
        let get_dht_calls = get_dht_calls.lock().unwrap();
        assert_eq!(get_dht_calls.len(), 3); // Header (subkey 0) and index (subkey 1), have map
        assert_eq!(get_dht_calls[0].0, fake_key);
        assert_eq!(get_dht_calls[0].1, 0); // Header subkey
        assert_eq!(get_dht_calls[1].0, fake_key);
        assert_eq!(get_dht_calls[1].1, 1); // Index subkey

        let watch_calls = watch_calls.lock().unwrap();
        assert_eq!(watch_calls.len(), 1);
        assert_eq!(watch_calls[0], fake_key);

        // Initiate a shutdown
        cancel.cancel();

        // Service run terminates with either cancelled or receive error
        resolver_task.await.unwrap_err();
    }

    /// A share whose seeder has not yet written its have-map record must not
    /// kill the resolver. The have-map read fails with `KeyNotFound` (the record
    /// is created in `ShareAnnounce::new` but only written on the seeder's first
    /// sync), and the resolver substitutes a full map sized by the index's piece
    /// count instead of propagating. The have map only filters which pieces a
    /// peer can serve; the wanted-piece plan comes from the index, and the
    /// seeder's `has_piece` guard rejects pieces it lacks. Reverting the
    /// optimistic fallback makes `add_share` fail with the injected `KeyNotFound`
    /// and this test fails.
    #[tokio::test]
    async fn test_key_not_found_have_map_resolves_with_assumed_full_map() {
        // Two pieces: the assumed-full map must cover both.
        let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS * 2);
        let index = Indexer::from_file(tf.path())
            .await
            .expect("indexer")
            .index()
            .await
            .expect("index");
        let n_pieces = index.payload().pieces().len();
        assert_eq!(n_pieces, 2, "the fixture must offer two pieces");

        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let real_rc = veilid_api.routing_context().unwrap();
        let mut api = StubAPI::new(veilid_api);
        api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
            Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
        }));
        let mut rc = StubRoutingContext::new(api);

        let get_dht_calls = Arc::new(std::sync::Mutex::new(vec![]));
        let (share_key, have_map_key) = stub_share_reads(
            real_rc.clone(),
            &mut rc,
            &index,
            None,
            get_dht_calls.clone(),
        )
        .await;

        // Read the share's header and index values back so the override below can
        // keep serving them; the have-map read is the one that fails.
        let mut share_values = std::collections::HashMap::new();
        for subkey in 0..2u32 {
            let value = real_rc
                .get_dht_value(share_key.clone(), subkey, false)
                .await
                .unwrap()
                .expect("local DHT value");
            share_values.insert((share_key.clone(), subkey), value);
        }

        // The have-map read fails with `KeyNotFound`: the seeder created the
        // record but has not written it yet. This is the same error the
        // production `open_dht_record`/`read_keys` path surfaces for a
        // not-yet-published have-map record; `is_key_not_found` matches it.
        {
            let have_map_key = have_map_key.clone();
            let get_dht_calls = get_dht_calls.clone();
            rc.get_dht_value =
                Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, subkey, _| {
                    get_dht_calls.lock().unwrap().push((key.clone(), subkey));
                    if key == have_map_key {
                        return Err(VeilidAPIError::key_not_found(key.opaque()));
                    }
                    Ok(share_values.get(&(key, subkey)).cloned())
                }));
        }

        let watch_calls = Arc::new(std::sync::Mutex::new(vec![]));
        {
            let watch_calls = watch_calls.clone();
            rc.watch_dht_values =
                Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, _, _, _| {
                    watch_calls.lock().unwrap().push(key);
                    Ok(true)
                }));
        }
        let mut conn = StubConnection::new(rc);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

        let resolver = ShareResolver::new_task(conn, index.root(), [0u8; 32]);

        // Resolution proceeds instead of dying with `Key not found`.
        let share_info = resolver
            .add_share(&share_key)
            .await
            .expect("a not-yet-published have map must not be terminal");

        // The substituted map carries every piece, sized by the index's piece
        // count, and is recorded as assumed (not published).
        for piece_index in 0..n_pieces {
            assert!(
                share_info.have_map.get(piece_index as u32),
                "the assumed map must carry piece {piece_index}"
            );
        }
        assert_eq!(
            share_info.have_map.as_ref().len(),
            PieceMap::capacity(n_pieces),
            "the assumed map must be sized by the index's piece count"
        );
        assert_eq!(
            resolver.have_map_source(&share_key).await,
            Some(HaveMapSource::AssumedFull)
        );
        // Resolution completed fully: the share was watched.
        assert_eq!(
            watch_calls.lock().unwrap().as_slice(),
            std::slice::from_ref(&share_key)
        );
    }

    /// An empty have-map (record present, zero bits) is a positive statement that
    /// the peer has nothing yet: it must NOT get the full-map fallback, which is
    /// only for a missing record. The resolver keeps the empty map, so the peer
    /// offers no pieces until it publishes more. This pins the boundary: a
    /// fallback that also substituted on an empty map fails this test.
    #[tokio::test]
    async fn test_empty_have_map_does_not_get_full_map_fallback() {
        let tf = temp_file(0xa5u8, BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS * 2);
        let index = Indexer::from_file(tf.path())
            .await
            .expect("indexer")
            .index()
            .await
            .expect("index");
        let n_pieces = index.payload().pieces().len();
        assert_eq!(n_pieces, 2, "the fixture must offer two pieces");

        let temp_dir = TempDir::new().unwrap();
        let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
        let real_rc = veilid_api.routing_context().unwrap();
        let mut api = StubAPI::new(veilid_api);
        api.import_remote_private_route = Arc::new(std::sync::Mutex::new(|_route_data| {
            Ok(RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0u8; 32])))
        }));
        let mut rc = StubRoutingContext::new(api);

        let get_dht_calls = Arc::new(std::sync::Mutex::new(vec![]));
        // `stub_share_reads` writes a zero-filled have-map value: the record is
        // present and the read succeeds, but no piece is set.
        let (share_key, _have_map_key) = stub_share_reads(
            real_rc.clone(),
            &mut rc,
            &index,
            None,
            get_dht_calls.clone(),
        )
        .await;

        rc.watch_dht_values = Arc::new(tokio::sync::Mutex::new(
            |_key, _range, _options, _handler| Ok(true),
        ));
        let mut conn = StubConnection::new(rc);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));

        let resolver = ShareResolver::new_task(conn, index.root(), [0u8; 32]);

        let share_info = resolver
            .add_share(&share_key)
            .await
            .expect("an empty published have map resolves");

        // The empty map is kept: no piece is offered, and the full-map fallback
        // did not fire.
        for piece_index in 0..n_pieces {
            assert!(
                !share_info.have_map.get(piece_index as u32),
                "an empty published map must not be substituted with a full map"
            );
        }
        assert_eq!(
            resolver.have_map_source(&share_key).await,
            Some(HaveMapSource::Published)
        );
    }
}
