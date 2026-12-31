use std::{
    collections::HashMap, future::Future, ops::Deref, path::PathBuf, sync::Arc, time::Duration,
};

use anyhow::{Error, Result};
use path_absolutize::Absolutize;
use stigmerge_fileindex::{Indexer, Progress};
use stigmerge_peer::{
    content_addressable::ContentAddressable,
    fetcher, index_digest_mismatch, is_key_not_found,
    peer_gossip::{self, PeerGossip},
    piece_verifier,
    proto::Digest,
    record::{StableHaveMap, StableShareRecord},
    seeder, share_announcer, share_resolver,
    types::{LocalShareInfo, RemoteShareInfo},
    CancelError, Retry,
};
use tokio::{
    select,
    sync::{broadcast, watch, RwLock},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use veilid_core::RecordKey;
use veilnet::{
    connection::{RoutingContext, API},
    Connection,
};

#[derive(Debug)]
pub enum Mode {
    Seed {
        /// Local file to seed.
        path: PathBuf,
    },
    Fetch {
        /// Local directory where the fetched file(s) will be placed.
        root: PathBuf,

        /// Content digest of the share index (not the payload itself).
        ///
        /// The index digest is used to authenticate other peers advertising
        /// that they offer the same payload. If their share DHT has an index
        /// that doesn't match, they're not.
        want_index_digest: Option<Digest>,

        /// Share key(s) used to bootstrap into the swarm of peers sharing this
        /// content. At least one is required.
        share_keys: Vec<RecordKey>,
    },
}

impl Mode {
    pub fn share_keys(&self) -> &[RecordKey] {
        match self {
            Mode::Seed { .. } => &[],
            Mode::Fetch { share_keys, .. } => share_keys,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Event {
    /// Share info has been published to the Veilid DHT.
    ShareInfo(Box<LocalShareInfo>),

    /// Fetch status has changed.
    FetcherStatus(fetcher::Status),

    /// Seeder is indexing and verify the local copy of the share. For a large
    /// local share, this can take a little while, so progress is reported.
    SeederLoading {
        index_progress: stigmerge_fileindex::Progress,
        verify_progress: stigmerge_fileindex::Progress,
    },

    /// Seeder is available to service block requests. The share may still be
    /// incomplete. FetcherStatus(fetcher::Status::Done) indicates the share is
    /// complete.
    SeederAvailable,
}

pub struct Share<C: Connection> {
    conn: C,
    mode: Mode,

    events_tx: broadcast::Sender<Event>,
    events_rx: broadcast::Receiver<Event>,

    pub(crate) tasks: JoinSet<Result<()>>,

    /// Factory map for supervised tasks, keyed by the JoinSet task id of the
    /// currently running instance. The supervisor re-invokes a factory to
    /// restart a task after a Transient failure or a panic.
    task_factories: TaskFactoryMap,
}

/// A closure that constructs and runs one supervised task. Restarting a task
/// re-invokes its factory; update handlers are registered once in
/// [`Share::start`], so re-invoking a factory never stacks handlers on the
/// shared connection.
pub(crate) type TaskFactory =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send>> + Send + Sync>;

/// Maps each live supervised task's JoinSet task id to its name and factory.
pub(crate) type TaskFactoryMap = HashMap<tokio::task::Id, (String, TaskFactory)>;

/// Run a supervised task's future so that a panic inside it surfaces as an Err
/// result the supervisor can classify and restart, instead of a JoinError that
/// the JoinSet cannot attribute to a task id.
async fn supervise<F>(future: F) -> Result<()>
where
    F: Future<Output = Result<()>> + Send + 'static,
{
    let handle = tokio::spawn(future);
    match handle.await {
        Ok(result) => result,
        Err(join_err) => Err(join_err.into()),
    }
}

const SHARE_EVENTS_CAPACITY: usize = 131072;

/// Bound on shutdown: after cancellation, supervised tasks get this long to
/// end before the supervisor aborts the remainder, so one hung task cannot
/// keep the process resident.
const SHARE_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

impl<C: Connection + Clone + Send + Sync + 'static> Share<C> {
    pub fn new(conn: C, mode: Mode) -> Result<Self> {
        let (events_tx, events_rx) = broadcast::channel(SHARE_EVENTS_CAPACITY);
        let share = Self {
            conn,
            mode,
            events_tx,
            events_rx,
            tasks: JoinSet::new(),
            task_factories: TaskFactoryMap::new(),
        };
        Ok(share)
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<Event> {
        self.events_rx.resubscribe()
    }

    pub async fn start(&mut self, cancel: CancellationToken) -> Result<()> {
        let root = match self.mode {
            Mode::Seed { ref path } => path
                .absolutize()?
                .parent()
                .ok_or(Error::msg("cannot determine parent directory"))?
                .to_path_buf(),
            Mode::Fetch { ref root, .. } => root.to_owned(),
        };

        // Each supervised task below gets its own backoff state: a component's
        // failures advance only its own interval, and its exhausted path resets
        // only its own window.

        // Resolve or create index based on mode
        let mut want_index = None;
        let mut remote_shares = vec![];
        match &self.mode {
            Mode::Fetch {
                share_keys,
                want_index_digest,
                ..
            } => {
                for share_key in share_keys.iter() {
                    let want_index_digest: Option<[u8; 32]> = match want_index_digest {
                        Some(digest_string) => {
                            let digest = hex::decode(digest_string)?;
                            Some(
                                digest
                                    .try_into()
                                    .map_err(|_| Error::msg("Invalid digest length"))?,
                            )
                        }
                        None => None,
                    };

                    // Resolve the index from the bootstrap peer
                    let (_, header) =
                        StableShareRecord::new_remote(&mut self.conn, share_key).await?;
                    let mut index =
                        StableShareRecord::read_index(&mut self.conn, share_key, &header, &root)
                            .await?;
                    let remote_index_digest = index.digest()?;

                    // Verify the index matches what we want
                    if let Some(want_digest) = want_index_digest {
                        if remote_index_digest != want_digest {
                            warn!(
                                "remote share does not match wanted index digest: expected {}, got {}",
                                hex::encode(&want_digest[..]),
                                hex::encode(&remote_index_digest[..])
                            );
                            continue;
                        }
                    }

                    if let Err(err) = async {
                        let route_id = self
                            .conn
                            .routing_context()
                            .api()
                            .import_remote_private_route(header.route_data().to_vec())?;
                        let have_map = match StableHaveMap::read_remote(
                            &mut self.conn,
                            header.have_map().unwrap().key(),
                            &index,
                        )
                        .await
                        {
                            Ok(have_map) => have_map,
                            // The bootstrap resolve already required the share
                            // header and index to exist — a share is discoverable
                            // only via its header — so a missing have-map record
                            // is necessarily ephemeral: the seeder creates the
                            // record but writes it only on its first sync.
                            // Assuming the peer has every piece is safe and
                            // self-resolving (the wanted-piece plan comes from the
                            // index and the seeder's `has_piece` guard replies
                            // `None` for pieces it lacks), and the T11 per-peer
                            // restart backoff throttles that window. Mirrors the
                            // resolver's fallback in `share_resolver.rs`.
                            Err(err) if is_key_not_found(&err) => {
                                share_resolver::assumed_full_have_map(&index)
                            }
                            Err(err) => return Err(err),
                        };

                        // Store the remote share
                        remote_shares.push(RemoteShareInfo {
                            key: share_key.clone(),
                            header,
                            index: index.clone(),
                            index_digest: remote_index_digest,
                            route_id,
                            have_map,
                        });
                        Ok::<(), anyhow::Error>(())
                    }
                    .await
                    {
                        warn!(?err, ?share_key, "failed to resolve share");
                        continue;
                    }

                    // Store the index for piece verification below
                    want_index.get_or_insert(index);
                }
            }
            Mode::Seed { path } => {
                let indexer = Indexer::from_file(path).await?;
                self.tasks.spawn(Self::send_indexer_progress(
                    cancel.clone(),
                    indexer.subscribe_index_progress(),
                    indexer.subscribe_digest_progress(),
                    self.events_tx.clone(),
                ));
                let index = indexer.index().await?;
                want_index.get_or_insert(index);
            }
        };
        let mut index = want_index.ok_or(Error::msg("failed to resolve index"))?;

        // Set up share resolver: register its dead-routes update handler once
        // on the connection, then spawn the supervised task through a factory
        // the supervisor can re-invoke. Restarts reuse the same handler and
        // channel, so they never stack update handlers on the connection.
        let resolver_handler_token = cancel.child_token();
        let (dead_routes_handler, dead_routes_rx) =
            share_resolver::dead_routes_update_handler(resolver_handler_token.clone());
        self.conn.add_update_handler(dead_routes_handler);
        let dead_routes_rx = Arc::new(dead_routes_rx);
        let share_resolver =
            share_resolver::ShareResolver::new_task(self.conn.clone(), &root, index.digest()?);
        let resolver_handle = share_resolver.clone();
        self.spawn_supervised(
            "share_resolver",
            Arc::new(move || {
                let resolver = resolver_handle.clone();
                let dead_routes_rx = dead_routes_rx.clone();
                resolver.task_future(
                    resolver_handler_token.clone(),
                    Retry::default(),
                    dead_routes_rx,
                )
            }),
        );

        // For seeding, announce our own share. The dead-routes update handler
        // is registered once on the connection; the supervised task is spawned
        // through a factory the supervisor can re-invoke, so restarts never
        // stack update handlers.
        let share = {
            let announcer_handler_token = cancel.child_token();
            let (dead_routes_handler, dead_routes_rx) =
                share_announcer::dead_routes_update_handler(announcer_handler_token.clone());
            self.conn.add_update_handler(dead_routes_handler);
            let dead_routes_rx = Arc::new(dead_routes_rx);
            let share_announcer =
                match share_announcer::ShareAnnouncer::new(
                    announcer_handler_token.clone(),
                    Retry::default(),
                    self.conn.clone(),
                    index.clone(),
                    dead_routes_rx.clone(),
                )
                .await
                {
                    Ok(share_announcer) => share_announcer,
                    Err(err) => {
                        // The process is exiting on this error: record it
                        // before propagating, so the captured log holds the
                        // failing step even though startup ends here.
                        error!(?err, "failed to construct share announcer");
                        // A failed startup is fatal: cancel the token so the
                        // app's ctrl-c handler unblocks, the connection
                        // closes, and the process exits with this error
                        // instead of hanging at the handler await.
                        cancel.cancel();
                        return Err(err);
                    }
                };
            let share_info = share_announcer.share_info().await;
            debug!(key = ?share_info.key, index_digest = hex::encode(share_info.want_index_digest));
            let conn = self.conn.clone();
            let index_for_task = index.clone();
            self.spawn_supervised(
                "share_announcer",
                Arc::new(move || {
                    let conn = conn.clone();
                    let index = index_for_task.clone();
                    let dead_routes_rx = dead_routes_rx.clone();
                    let announcer_handler_token = announcer_handler_token.clone();
                    Box::pin(async move {
                        let share_announcer = share_announcer::ShareAnnouncer::new(
                            announcer_handler_token,
                            Retry::default(),
                            conn,
                            index,
                            dead_routes_rx,
                        )
                        .await?;
                        share_announcer.run().await
                    })
                }),
            );

            self.events_tx
                .send(Event::ShareInfo(Box::new(share_info.clone())))?;
            share_info
        };

        // Set up peer gossip: register its advertise-peer update handler once
        // on the connection, then spawn the supervised task through a factory
        // the supervisor can re-invoke.
        let (advertise_peer_handler, advertise_peer_rx) = peer_gossip::advertise_peer_handler();
        self.conn.add_update_handler(advertise_peer_handler);
        let advertise_peer_rx = Arc::new(advertise_peer_rx);
        let conn = self.conn.clone();
        let share_for_task = share.clone();
        let resolver_for_task = share_resolver.clone();
        let gossip_cancel = cancel.clone();
        self.spawn_supervised(
            "peer_gossip",
            Arc::new(move || {
                let conn = conn.clone();
                let share = share_for_task.clone();
                let resolver = resolver_for_task.clone();
                let advertise_peer_rx = advertise_peer_rx.clone();
                let cancel = gossip_cancel.clone();
                Box::pin(async move {
                    let peer_gossip =
                        PeerGossip::new(conn, share, resolver, advertise_peer_rx).await?;
                    peer_gossip.run(cancel, Retry::default()).await
                })
            }),
        );

        // Set up piece verifier
        let shared_index = Arc::new(RwLock::new(index.clone()));
        let piece_verifier = piece_verifier::PieceVerifier::new(shared_index.clone()).await;

        // All peers are seeders. The block-request update handler is registered
        // once on the connection; the supervised task is spawned through a
        // factory the supervisor can re-invoke.
        let seeder_handler_token = cancel.child_token();
        let (block_req_handler, block_request_rx) =
            seeder::block_request_handler(seeder_handler_token.clone());
        self.conn.add_update_handler(block_req_handler);
        let block_request_rx = Arc::new(block_request_rx);
        let conn = self.conn.clone();
        let share_for_task = share.clone();
        let verifier_for_task = piece_verifier.clone();
        let events_tx = self.events_tx.clone();
        let seed_mode = matches!(self.mode, Mode::Seed { .. });
        self.spawn_supervised(
            "seeder",
            Arc::new(move || {
                let conn = conn.clone();
                let share = share_for_task.clone();
                let verifier = verifier_for_task.clone();
                let block_request_rx = block_request_rx.clone();
                let seeder_handler_token = seeder_handler_token.clone();
                let events_tx = events_tx.clone();
                Box::pin(async move {
                    let seeder =
                        seeder::Seeder::new(conn, share, verifier, block_request_rx).await?;
                    if seed_mode {
                        // Verify all pieces to mark them as available for
                        // seeding. This runs inside the seeder task, after
                        // `Seeder::new` subscribed to the piece verifier:
                        // the verifier delivers a completed piece only to
                        // handlers subscribed at that instant, so a loop run
                        // here before the task was first polled would strand
                        // those pieces and leave fetchers on an empty have map.
                        seeder.verify_all_pieces().await?;
                        // A lost event must not end the seeder: the event is
                        // UI state, and a send failure here would restart the
                        // whole task through the factory.
                        if let Err(err) = events_tx.send(Event::SeederAvailable) {
                            warn!(?err, "send SeederAvailable event");
                        }
                    }
                    seeder.run(seeder_handler_token, Retry::default()).await
                })
            }),
        );

        match &self.mode {
            Mode::Seed { .. } => {
                // The verify loop and the SeederAvailable event moved into the
                // seeder factory above, so they run only after the seeder
                // task subscribed to the piece verifier.
            }
            Mode::Fetch { .. } => {
                if remote_shares.is_empty() {
                    anyhow::bail!("failed to resolve initial shares");
                }

                // Set up fetcher for fetching mode. The status channel is
                // created here, once, and the sender is handed to the
                // supervised fetcher through its factory. No fetcher may be
                // constructed outside the factory: `Fetcher::new` subscribes a
                // resolver notifier, so a fetcher that drops right after
                // construction would leave that notifier's sender dead in the
                // resolver's handler chain, and the next `share_changed` would
                // fail with a closed channel. The factory closure holds a
                // sender clone so the channel also survives restarts of the
                // fetcher task.
                let (status_tx, status_rx) = watch::channel(fetcher::Status::NotStarted);
                let remote_shares_for_task = remote_shares.clone();

                // Add any remote shares we resolved
                for share_key in self.mode.share_keys() {
                    // A bootstrap share whose index digest differs is tolerated,
                    // like the mismatched bootstrap shares resolved above: the
                    // resolver rejects it, but the node still starts.
                    if let Err(err) = share_resolver.add_share(share_key).await {
                        if let Some(mismatch) = index_digest_mismatch(&err) {
                            warn!(
                                "remote share does not match wanted index digest: expected {}, got {}",
                                hex::encode(&mismatch.want[..]),
                                hex::encode(&mismatch.got[..])
                            );
                            continue;
                        }
                        return Err(err);
                    }
                }

                self.tasks.spawn(Self::send_fetch_progress(
                    cancel.clone(),
                    status_rx,
                    self.events_tx.clone(),
                ));
                let conn = self.conn.clone();
                let share_for_task = share.clone();
                let verifier_for_task = piece_verifier.clone();
                let resolver_for_task = share_resolver.clone();
                let fetcher_cancel = cancel.clone();
                self.spawn_supervised(
                    "fetcher",
                    Arc::new(move || {
                        let conn = conn.clone();
                        let share = share_for_task.clone();
                        let verifier = verifier_for_task.clone();
                        let resolver = resolver_for_task.clone();
                        let remote_shares = remote_shares_for_task.clone();
                        let status_tx = status_tx.clone();
                        let cancel = fetcher_cancel.clone();
                        Box::pin(async move {
                            let fetcher = fetcher::Fetcher::new_with_status(
                                status_tx,
                                conn,
                                share,
                                verifier,
                                resolver,
                                remote_shares,
                            )
                            .await;
                            fetcher.run(cancel, Retry::default()).await
                        })
                    }),
                );
            }
        }

        Ok(())
    }

    /// Register a supervised task: spawn its first instance through the factory
    /// and record the factory so the supervisor can re-invoke it to restart the
    /// task after a Transient failure or a panic.
    fn spawn_supervised(&mut self, name: &str, factory: TaskFactory) {
        let task_id = self.tasks.spawn(supervise(factory())).id();
        self.task_factories
            .insert(task_id, (name.to_owned(), factory));
    }

    /// Supervision loop: first-error-wins over the spawned tasks.
    ///
    /// The first task to end with a non-cancelled error classifies it via
    /// [`stigmerge_peer::classify`]: Transient restarts the task through its
    /// factory after a backoff delay, Permanent ends the process with
    /// diagnostics naming the task, and Cancelled shuts down. Each supervised
    /// task gets its own [`stigmerge_peer::Retry`] backoff window as its
    /// restart budget: restarts are spaced by the growing interval (an error
    /// escaping a component constructor cannot hot-loop), and once the window
    /// is exhausted the failure escalates to Permanent. The loop is bounded
    /// after cancellation: once the cancel token fires, tasks get
    /// [`SHARE_SHUTDOWN_TIMEOUT`] to drain before the remainder are aborted, so
    /// one hung task cannot keep the process resident or hide other tasks' errors.
    ///
    /// A task that ends Ok(()) completed by design (progress handlers on
    /// completion, the fetcher in fetch mode); it is not an error, so fetch-mode
    /// residency stays normal.
    pub async fn join(mut self, cancel: CancellationToken) -> Result<()> {
        let mut factories = self.task_factories;
        // Per-task restart budgets: each supervised task's consecutive
        // Transient failures draw from its own exponential-backoff window
        // (the `Retry` pattern). Once a window is exhausted the failure
        // escalates to Permanent instead of restarting again.
        let mut restart_backoffs: HashMap<String, Retry> = HashMap::new();
        let mut shutdown_armed = false;
        loop {
            // Once cancellation has been observed, bound the drain: a task that
            // never observes cancellation cannot keep the process resident or
            // hide other tasks' errors.
            let completion = if shutdown_armed {
                match tokio::time::timeout(SHARE_SHUTDOWN_TIMEOUT, self.tasks.join_next_with_id())
                    .await
                {
                    Ok(completion) => completion,
                    Err(_elapsed) => {
                        warn!("shutdown timed out; aborting remaining tasks");
                        self.tasks.abort_all();
                        return Err(CancelError.into());
                    }
                }
            } else {
                self.tasks.join_next_with_id().await
            };
            let Some(completion) = completion else {
                // The set drained: every task ended.
                return if shutdown_armed {
                    Err(CancelError.into())
                } else {
                    Ok(())
                };
            };
            let (task_id, joined) = match completion {
                Ok(joined) => joined,
                Err(join_err) => {
                    // Defensive: a JoinError with no attributable task id (e.g.,
                    // an abort during bounded shutdown). Log and keep supervising.
                    warn!(
                        ?join_err,
                        "task ended with a join error; no restart available"
                    );
                    continue;
                }
            };
            let name = factories
                .get(&task_id)
                .map(|(name, _)| name.clone())
                .unwrap_or_else(|| format!("task {task_id}"));
            match joined {
                Ok(()) => {
                    // Task completed by design; leave it completed.
                }
                Err(err) => {
                    use stigmerge_peer::Failure;
                    match stigmerge_peer::classify(&err) {
                        Failure::Transient => {
                            if cancel.is_cancelled() {
                                // Cancellation is in progress: a task that keeps
                                // failing must not spin the supervisor during
                                // shutdown; let the bounded drain finish.
                                debug!(task = %name, ?err, "task failed during cancellation; not restarting");
                                shutdown_armed = true;
                                continue;
                            }
                            let factory = factories.remove(&task_id);
                            match factory {
                                Some((_, factory)) => {
                                    // Bounded consecutive-restart policy: the
                                    // per-task backoff window spaces restarts
                                    // out, and once exhausted `next_backoff`
                                    // returns None, escalating to Permanent.
                                    let retry = restart_backoffs.entry(name.clone()).or_default();
                                    let Some(delay) = retry.0.lock().await.next_backoff() else {
                                        error!(task = %name, ?err, "task exceeded its restart budget; ending process");
                                        cancel.cancel();
                                        return Err(err);
                                    };
                                    select! {
                                        _ = cancel.cancelled() => {
                                            debug!(task = %name, "cancellation during restart backoff; not restarting");
                                            shutdown_armed = true;
                                        }
                                        _ = tokio::time::sleep(delay) => {
                                            info!(task = %name, ?delay, "restarting task after transient failure");
                                            let new_id = self.tasks.spawn(supervise(factory())).id();
                                            factories.insert(new_id, (name, factory));
                                        }
                                    }
                                }
                                // Unsupervised task (UI helpers in app.rs):
                                // nothing to restart; keep supervising the rest.
                                None => {
                                    warn!(task = %name, ?err, "unsupervised task failed; no restart available");
                                }
                            }
                        }
                        Failure::Permanent => {
                            error!(task = %name, ?err, "permanent task failure; ending process");
                            cancel.cancel();
                            return Err(err);
                        }
                        Failure::Cancelled => {
                            debug!(task = %name, "task cancelled; shutting down");
                            cancel.cancel();
                            shutdown_armed = true;
                        }
                    }
                }
            }
        }
    }

    async fn send_indexer_progress(
        cancel: CancellationToken,
        mut subscribe_index_progress: watch::Receiver<stigmerge_fileindex::Progress>,
        mut subscribe_digest_progress: watch::Receiver<stigmerge_fileindex::Progress>,
        events_tx: broadcast::Sender<Event>,
    ) -> Result<()> {
        let mut index_progress = Progress::default();
        let mut verify_progress = Progress::default();
        loop {
            select! {
                _ = cancel.cancelled() => {
                    return Err(CancelError.into());
                }
                res = subscribe_index_progress.changed() => {
                    res?;
                    let progress = subscribe_index_progress.borrow_and_update();
                    progress.clone_into(&mut index_progress);
                    events_tx.send(Event::SeederLoading{
                        index_progress,
                        verify_progress,
                    })?;
                }
                res = subscribe_digest_progress.changed() => {
                    res?;
                    let progress = subscribe_digest_progress.borrow_and_update();
                    progress.clone_into(&mut verify_progress);
                    events_tx.send(Event::SeederLoading{
                        index_progress,
                        verify_progress,
                    })?;
                    if progress.length == progress.position {
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn send_fetch_progress(
        cancel: CancellationToken,
        mut subscribe_fetcher_status: watch::Receiver<fetcher::Status>,
        events_tx: broadcast::Sender<Event>,
    ) -> Result<()> {
        loop {
            select! {
                _ = cancel.cancelled() => {
                    return Err(CancelError.into());
                }
                res = subscribe_fetcher_status.changed() => {
                    res?;
                    let progress = subscribe_fetcher_status.borrow_and_update();
                    events_tx.send(Event::FetcherStatus(progress.clone()))?;
                    if let &fetcher::Status::Done = progress.deref() {
                        return Ok(());
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;
    use stigmerge_peer::{
        classify,
        proto::{Encoder, Header, HaveMapRef},
        Failure,
    };
    use tokio_util::sync::CancellationToken;
    use tracing_subscriber::fmt::MakeWriter;
    use veilid_core::{
        BareRouteId, DHTSchema, RecordKey, RouteBlob, RouteId, VeilidAPIError, VeilidRouteChange,
        CRYPTO_KIND_VLD0,
    };
    use veilnet::connection::{
        testing::{create_test_api, StubAPI, StubConnection, StubRoutingContext},
        UpdateHandler,
    };

    /// An error the failure classification treats as recoverable: the supervisor
    /// must restart the task through its factory, not end the process.
    fn transient_error() -> anyhow::Error {
        anyhow::Error::new(VeilidAPIError::TryAgain {
            message: "injected transient failure".into(),
        })
    }

    /// A stub connection backed by an isolated veilid test node, following the
    /// fault-test pattern in `stigmerge_peer`. The supervised tasks under test
    /// never touch the connection; the stub exists to satisfy `Share::new`'s
    /// `Connection` bound and to observe update-handler registrations.
    async fn stub_connection(tag: &str) -> (StubConnection, std::path::PathBuf) {
        let dir =
            std::env::temp_dir().join(format!("stigmerge-fault-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let veilid_api = create_test_api(&dir).await.expect("veilid test api");
        (
            StubConnection::new(StubRoutingContext::new(StubAPI::new(veilid_api))),
            dir,
        )
    }

    /// A stub connection whose announcer construction fails permanently:
    /// route creation fails with `VeilidAPIError::Shutdown`, which `?` carries
    /// into the error chain un-wrapped, so `classify` sees it as Permanent and
    /// construction propagates instead of retrying. The record constructors
    /// before it run against the real test node, with the DHT value hooks
    /// stubbed as `test_announce` does.
    async fn failing_stub_connection(tag: &str) -> (StubConnection, std::path::PathBuf) {
        let dir = std::env::temp_dir()
            .join(format!("stigmerge-modeA-conn-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let veilid_api = create_test_api(&dir).await.expect("veilid test api");
        let mut api = StubAPI::new(veilid_api);
        api.new_custom_private_route = Arc::new(tokio::sync::Mutex::new(|_, _, _| {
            Err(VeilidAPIError::Shutdown)
        }));
        let mut routing_context = StubRoutingContext::new(api);
        routing_context.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            |_key: RecordKey, _subkey, _data, _options| Ok(None),
        ));
        routing_context.get_dht_value = Arc::new(tokio::sync::Mutex::new(
            |_key: RecordKey, _subkey, _force_refresh| Ok(None),
        ));
        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));
        (conn, dir)
    }

    /// A small real file for Seed-mode startup: `Share::start` indexes the
    /// file before it constructs the announcer, so the test needs a file that
    /// indexes cleanly.
    fn seed_file(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("stigmerge-modeA-seed-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("payload.bin");
        std::fs::write(&path, vec![0xa5u8; 4096]).expect("write seed file");
        path
    }

    /// Capture tracing output emitted inside a test scope, so a test can
    /// assert which events fired.
    #[derive(Clone)]
    struct CaptureWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CaptureWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CaptureWriter {
        type Writer = CaptureWriter;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// A supervised task that fails with a Transient error is restarted through
    /// its factory, and the app recovers rather than exiting: once the restarted
    /// task completes, the supervision loop ends normally instead of surfacing
    /// the transient error.
    #[tokio::test]
    async fn test_transient_error_restarts_task() {
        // The mode is never exercised: the test drives `spawn_supervised` and
        // `join` directly rather than `Share::start`.
        let (conn, dir) = stub_connection("transient").await;
        let mut share = Share::new(
            conn,
            Mode::Seed {
                path: PathBuf::from("/nonexistent"),
            },
        )
        .expect("share");

        // Pin the failure classification of the injected failure: a Veilid
        // TryAgain is recoverable, so the supervisor restarts the task.
        assert_eq!(classify(&transient_error()), Failure::Transient);

        let factory_calls = Arc::new(AtomicUsize::new(0));
        let factory: TaskFactory = Arc::new({
            let factory_calls = factory_calls.clone();
            move || {
                let call = factory_calls.fetch_add(1, Ordering::SeqCst) + 1;
                Box::pin(async move {
                    if call == 1 {
                        Err(transient_error())
                    } else {
                        Ok(())
                    }
                })
            }
        });
        share.spawn_supervised("transient-task", factory);

        let joined = tokio::time::timeout(
            Duration::from_secs(30),
            share.join(CancellationToken::new()),
        )
        .await
        .expect("supervision loop must not hang");
        // The app recovered: the first failure was classified Transient, the
        // supervisor re-invoked the factory, and the restarted task completed,
        // so the loop ended Ok rather than exiting with the transient error.
        assert!(
            joined.is_ok(),
            "supervision must recover after a transient failure, got: {joined:?}"
        );
        // One transient failure produced exactly one restart, and the second
        // instance completed the set.
        assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A supervised task that panics is restarted by the supervisor, and update
    /// handler registrations do not stack across restarts: handlers are
    /// registered once in `Share::start`, and the restart path re-invokes only
    /// the factory. The test counts `add_update_handler` calls on the stub
    /// connection at every factory invocation; the count never grows.
    #[tokio::test]
    async fn test_panicked_task_restarts() {
        const PANIC_FAILURES: usize = 3;

        let (mut conn, dir) = stub_connection("panic").await;
        let registrations = Arc::new(AtomicUsize::new(0));
        {
            let registrations = registrations.clone();
            conn.add_update_handler = Arc::new(std::sync::Mutex::new(move |_handler| {
                registrations.fetch_add(1, Ordering::SeqCst);
            }));
        }

        // Register one update handler through the production constructor, exactly
        // as `Share::start` does once per component.
        let (handler, _rx) =
            stigmerge_peer::seeder::block_request_handler(CancellationToken::new());
        conn.add_update_handler(handler);
        assert_eq!(registrations.load(Ordering::SeqCst), 1);

        // Sample the registration count at every factory invocation: restarts
        // must never stack handlers on the connection.
        let registrations_seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let factory_calls = Arc::new(AtomicUsize::new(0));
        let factory: TaskFactory = Arc::new({
            let factory_calls = factory_calls.clone();
            let registrations = registrations.clone();
            let registrations_seen = registrations_seen.clone();
            move || {
                let call = factory_calls.fetch_add(1, Ordering::SeqCst) + 1;
                registrations_seen
                    .lock()
                    .unwrap()
                    .push(registrations.load(Ordering::SeqCst));
                Box::pin(async move {
                    if call <= PANIC_FAILURES {
                        panic!("injected panic in supervised task (invocation {call})");
                    }
                    Ok(())
                })
            }
        });

        let mut share = Share::new(
            conn,
            Mode::Seed {
                path: PathBuf::from("/nonexistent"),
            },
        )
        .expect("share");
        share.spawn_supervised("panicking-task", factory);

        let joined = tokio::time::timeout(
            Duration::from_secs(30),
            share.join(CancellationToken::new()),
        )
        .await
        .expect("supervision loop must not hang");
        // The app recovered: each panic was classified Transient and restarted
        // through the factory, and the final instance completed the set.
        assert!(
            joined.is_ok(),
            "supervision must recover after panics, got: {joined:?}"
        );
        // Three panics produced exactly three restarts; the fourth invocation
        // completed.
        assert_eq!(factory_calls.load(Ordering::SeqCst), PANIC_FAILURES + 1);
        // Handlers did not stack: the single registration survived every restart.
        assert_eq!(registrations.load(Ordering::SeqCst), 1);
        assert_eq!(
            *registrations_seen.lock().unwrap(),
            vec![1; PANIC_FAILURES + 1]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// When announcer construction fails, `Share::start` returns `Err`
    /// and the error path cancels the token, so the app's exit machinery
    /// (the ctrl-c handler awaiting the token, then closing the connection)
    /// completes instead of hanging. The test mirrors `App::run`: a task
    /// selects on the token and closes the connection, exactly as the
    /// ctrl-c handler does; on a revert the handler never unblocks and the
    /// timeout fails the test instead of the process hanging.
    #[tokio::test]
    async fn test_failed_start_cancels_token_so_exit_path_completes() {
        let (mut conn, dir) = failing_stub_connection("exit").await;
        let closed = Arc::new(AtomicBool::new(false));
        {
            let closed = closed.clone();
            conn.close = Arc::new(std::sync::Mutex::new(move || {
                closed.store(true, Ordering::SeqCst);
                Ok(())
            }));
        }
        conn.add_update_handler = Arc::new(std::sync::Mutex::new(|_handler| {}));

        let cancel = CancellationToken::new();
        // The exit-path stand-in: it blocks on the token, then closes the
        // connection, mirroring the ctrl-c handler in `App::run`.
        let handler_cancel = cancel.clone();
        let handler_conn = conn.clone();
        let handler = tokio::spawn(async move {
            select! {
                _ = handler_cancel.cancelled() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            handler_cancel.cancel();
            handler_conn.close().await?;
            Ok::<(), anyhow::Error>(())
        });

        let path = seed_file("exit");
        let seed_dir = path.parent().expect("seed file has a parent").to_path_buf();
        let mut share = Share::new(conn, Mode::Seed { path }).expect("share");
        let start = tokio::time::timeout(Duration::from_secs(60), share.start(cancel))
            .await
            .expect("Share::start must return on a failed construction, not hang");
        assert!(
            start.is_err(),
            "failed announcer construction must return Err"
        );

        // The exit path must complete: the handler unblocked on the cancelled
        // token and closed the connection.
        let handler_result = tokio::time::timeout(Duration::from_secs(30), handler)
            .await
            .expect("the ctrl-c handler stand-in must unblock when the token is cancelled")
            .expect("handler task must not panic");
        assert!(handler_result.is_ok(), "handler must close the connection cleanly");
        assert!(
            closed.load(Ordering::SeqCst),
            "the connection must be closed on the error path"
        );
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(seed_dir);
    }

    /// After `Share::start` returns `Err`, the announcer's dead-routes handler
    /// must not warn "route change consumer task is dead": a failed startup
    /// drops the channel's last receiver before the announcer task is ever
    /// spawned, and the app is exiting, so the warning would bury the real
    /// error. On a revert the handler warns and the capture catches it.
    #[tokio::test]
    async fn test_dead_routes_handler_silent_after_failed_start() {
        let (mut conn, dir) = failing_stub_connection("dead-routes").await;
        let handlers: Arc<std::sync::Mutex<Vec<Box<dyn UpdateHandler + Send + Sync>>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let handlers = handlers.clone();
            conn.add_update_handler = Arc::new(std::sync::Mutex::new(move |handler| {
                handlers.lock().unwrap().push(handler);
            }));
        }

        let path = seed_file("dead-routes");
        let seed_dir = path.parent().expect("seed file has a parent").to_path_buf();
        let mut share = Share::new(conn, Mode::Seed { path }).expect("share");
        let cancel = CancellationToken::new();
        let start = tokio::time::timeout(Duration::from_secs(60), share.start(cancel))
            .await
            .expect("Share::start must return on a failed construction, not hang");
        assert!(start.is_err(), "failed announcer construction must return Err");

        // A route change arrives after the failed startup: the announcer's
        // consumer is gone. The handler must stay quiet about it.
        let route_change = VeilidRouteChange {
            dead_routes: vec![RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xa5u8; 32]))],
            ..Default::default()
        };
        let captured: Arc<std::sync::Mutex<Vec<u8>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        {
            let captured = captured.clone();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(CaptureWriter(captured))
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                for handler in handlers.lock().unwrap().iter() {
                    handler.route_change(&route_change);
                }
            });
        }
        let log = String::from_utf8(captured.lock().unwrap().clone()).expect("utf8 log");
        assert!(
            !log.contains("route change consumer task is dead"),
            "dead-consumer warning must not fire after a failed startup, got: {log}"
        );
        let _ = std::fs::remove_dir_all(dir);
        let _ = std::fs::remove_dir_all(seed_dir);
    }

    /// A connection stubbed for fetch-mode startup. The bootstrap share's
    /// header, index, and have map are replayed from values materialized on
    /// the real test node, the pattern `stigmerge_peer`'s resolver tests use,
    /// since `ValueData` has no public constructor. Route imports return a
    /// fixed route so the resolver records the bootstrap share, and update
    /// handlers are captured so the test can drive the resolver's dead-routes
    /// handler directly.
    struct FetchStub {
        conn: StubConnection,
        /// The bootstrap share key `Share::start` resolves.
        share_key: RecordKey,
        /// The fetch-mode root directory. Kept empty: the supervised fetcher
        /// finds no local content and stays in the fetching state, so its
        /// resolver notifier stays subscribed for the duration of the test.
        root: PathBuf,
        /// The route the resolver imports for the bootstrap share. Driving a
        /// route change with this id makes the resolver refresh the share.
        route_id: RouteId,
        /// Route-import call count. `Share::start` imports twice: the
        /// bootstrap resolve and the resolver's `add_share`. The driven
        /// dead-route refresh imports a third time; its `share_changed` runs
        /// synchronously after that import returns, so crossing the count
        /// proves the notification fired.
        imports: Arc<AtomicUsize>,
        /// Update handlers registered on the connection, in registration
        /// order. `Share::start` registers the resolver's dead-routes handler
        /// first.
        handlers: Arc<std::sync::Mutex<Vec<Box<dyn UpdateHandler + Send + Sync>>>>,
        /// Temp directory to remove when the test ends.
        dir: PathBuf,
    }

    /// How the stubbed have-map record read answers: the seeder has published
    /// its have-map record (`Published`, the empty value materialized on the
    /// test node), or the record is not yet in the DHT and veilid answers
    /// `KeyNotFound` (`KeyNotFound`, the window between the seeder creating
    /// the record and writing it on its first sync).
    #[derive(Clone, Copy)]
    enum HaveMapRead {
        Published,
        KeyNotFound,
    }

    async fn fetch_mode_stub(tag: &str, have_map_read: HaveMapRead) -> FetchStub {
        let dir =
            std::env::temp_dir().join(format!("stigmerge-modeB1-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let veilid_api = create_test_api(&dir).await.expect("veilid test api");
        let real_rc = veilid_api.routing_context().expect("routing context");

        // Index a small file to stand in as the bootstrap share's content.
        let file = dir.join("payload.bin");
        std::fs::write(&file, vec![0xa5u8; 65536]).expect("write payload");
        let indexer = Indexer::from_file(&file).await.expect("indexer");
        let index = indexer.index().await.expect("index");
        let index_bytes = index.encode().expect("encode index");

        // Materialize the bootstrap share's DHT values on the real test node.
        // Every read of the share header returns a distinct header: the
        // bootstrap resolve reads one, the resolver's `add_share` reads one
        // and records it, and the driven dead-route refresh re-reads and
        // compares against the recorded header. A distinct header per read
        // means the refresh's re-read always differs from whatever header was
        // recorded last, so the refresh always proceeds to import and notify.
        // Five reads fit the test window (bootstrap, add_share, refresh, and
        // two from the peer-gossip task's reaction to the refresh's
        // notification), so six headers are materialized.
        const HEADER_READS: usize = 6;
        let share_key = real_rc
            .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(2).unwrap(), None)
            .await
            .expect("create share record")
            .key();
        let have_key = real_rc
            .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
            .await
            .expect("create have map record")
            .key();
        let scratch_key = real_rc
            .create_dht_record(
                CRYPTO_KIND_VLD0,
                DHTSchema::dflt(HEADER_READS as u16).unwrap(),
                None,
            )
            .await
            .expect("create scratch record")
            .key();
        let headers: Vec<Header> = (0..HEADER_READS)
            .map(|read| {
                let mut header =
                    Header::from_index(&index, &index_bytes, format!("route-{read}").as_bytes());
                header.set_have_map(HaveMapRef::new(have_key.clone(), 1));
                header
            })
            .collect();
        for (key, subkey, bytes) in [
            (&share_key, 0, headers[0].encode().expect("encode header")),
            (&share_key, 1, index_bytes.clone()),
            (&have_key, 0, vec![0u8; 100]),
        ] {
            real_rc
                .set_dht_value(key.clone(), subkey, bytes, None)
                .await
                .expect("set dht value");
        }
        let index_value = real_rc
            .get_dht_value(share_key.clone(), 1, false)
            .await
            .expect("get index")
            .expect("index value");
        let have_value = real_rc
            .get_dht_value(have_key.clone(), 0, false)
            .await
            .expect("get have map")
            .expect("have map value");
        let mut header_values = Vec::with_capacity(HEADER_READS);
        for (read, header) in headers.into_iter().enumerate() {
            real_rc
                .set_dht_value(
                    scratch_key.clone(),
                    read as u32,
                    header.encode().expect("encode header"),
                    None,
                )
                .await
                .expect("set header value");
            header_values.push(
                real_rc
                    .get_dht_value(scratch_key.clone(), read as u32, false)
                    .await
                    .expect("get header value")
                    .expect("header value"),
            );
        }

        let route_id = RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xb1u8; 32]));
        let imports = Arc::new(AtomicUsize::new(0));
        let handlers: Arc<std::sync::Mutex<Vec<Box<dyn UpdateHandler + Send + Sync>>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));

        let mut api = StubAPI::new(veilid_api);
        api.new_custom_private_route = Arc::new(tokio::sync::Mutex::new(|_, _, _| {
            // The announcer's own route; distinct from the imported remote
            // route so the two components never collide.
            Ok(RouteBlob {
                route_id: RouteId::new(CRYPTO_KIND_VLD0, BareRouteId::new(&[0xb2u8; 32])),
                blob: b"local route".to_vec(),
            })
        }));
        {
            let imports = imports.clone();
            let route_id = route_id.clone();
            api.import_remote_private_route = Arc::new(std::sync::Mutex::new(move |_blob| {
                imports.fetch_add(1, Ordering::SeqCst);
                Ok(route_id.clone())
            }));
        }
        api.release_private_route = Arc::new(std::sync::Mutex::new(|_route_id| Ok(())));

        let mut routing_context = StubRoutingContext::new(api);
        {
            let header_reads = Arc::new(AtomicUsize::new(0));
            let hook_share_key = share_key.clone();
            let hook_have_key = have_key.clone();
            routing_context.get_dht_value = Arc::new(tokio::sync::Mutex::new(
                move |key: RecordKey, subkey, _force_refresh| {
                    if key == hook_share_key {
                        return Ok(Some(if subkey == 0 {
                            // Each header read returns the next distinct
                            // header; reads past the materialized set replay
                            // the last one.
                            let read = header_reads.fetch_add(1, Ordering::SeqCst);
                            header_values[read.min(HEADER_READS - 1)].clone()
                        } else {
                            index_value.clone()
                        }));
                    }
                    if key == hook_have_key {
                        return match have_map_read {
                            HaveMapRead::Published => Ok(Some(have_value.clone())),
                            HaveMapRead::KeyNotFound => {
                                Err(VeilidAPIError::key_not_found(key.opaque()))
                            }
                        };
                    }
                    // Local records the announcer and seeder create read
                    // nothing back; empty values are the tested-empty shape.
                    Ok(None)
                },
            ));
        }
        routing_context.set_dht_value = Arc::new(tokio::sync::Mutex::new(
            |_key, _subkey, _data, _options| Ok(None),
        ));
        routing_context.watch_dht_values =
            Arc::new(tokio::sync::Mutex::new(|_key, _subkeys, _expiration, _count| Ok(true)));
        routing_context.cancel_dht_watch =
            Arc::new(tokio::sync::Mutex::new(|_key, _subkeys| Ok(true)));
        // The peer-gossip task reacts to the refresh's `share_changed` by
        // sending an advertise request to the resolved peer, and the stub's
        // default `app_message` panics on any message. Answer it so the gossip
        // task completes its reaction instead of panicking into a supervisor
        // restart.
        routing_context.app_message =
            Arc::new(tokio::sync::Mutex::new(|_target, _data| Ok(())));

        let mut conn = StubConnection::new(routing_context);
        conn.require_attachment = Arc::new(tokio::sync::Mutex::new(|| Ok(())));
        conn.reset = Arc::new(tokio::sync::Mutex::new(|| Ok(())));
        conn.close = Arc::new(std::sync::Mutex::new(|| Ok(())));
        {
            let handlers = handlers.clone();
            conn.add_update_handler = Arc::new(std::sync::Mutex::new(move |handler| {
                handlers.lock().unwrap().push(handler);
            }));
        }

        let root = dir.join("fetch-root");
        std::fs::create_dir_all(&root).expect("create fetch root");
        FetchStub {
            conn,
            share_key,
            root,
            route_id,
            imports,
            handlers,
            dir,
        }
    }

    /// Poll the captured log until `needle` appears, bounded by `timeout`.
    /// The runtime is single-threaded, so every task's logs land in the same
    /// capture buffer; the sleep yields to let those tasks run.
    async fn wait_for_log(
        captured: &Arc<std::sync::Mutex<Vec<u8>>>,
        needle: &str,
        timeout: Duration,
    ) {
        let msg = format!("timed out waiting for {needle:?} in the captured log");
        tokio::time::timeout(timeout, async {
            loop {
                if String::from_utf8_lossy(&captured.lock().unwrap()).contains(needle) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{msg}"));
    }

    /// Poll the route-import count until it reaches `count`, bounded by
    /// `timeout`.
    async fn wait_for_imports(imports: &Arc<AtomicUsize>, count: usize, timeout: Duration) {
        tokio::time::timeout(timeout, async {
            while imports.load(Ordering::SeqCst) < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the resolver must process the dead-route refresh");
    }

    /// A fetch-mode `Share::start` must not leave a dead fetcher
    /// notifier in the resolver's handler chain. `Fetcher::new` subscribes a
    /// resolver notifier; a fetcher constructed outside the supervised factory
    /// drops at the end of the fetch arm and takes its receiver with it, so
    /// the chain's sender dies and the next `share_changed` logs a closed-
    /// channel ERROR/WARN pair before dropping the dead handler.
    ///
    /// The resolver's `HandlerChain` is private with no counting hook, so the
    /// test asserts the observable behavior instead: after `Share::start`
    /// returns, a dead-route refresh drives `share_changed` through the real
    /// resolver task, and the captured log must hold no "sending on a closed
    /// channel" line. Waiting for the supervised fetcher's first state line
    /// first pins that a live fetcher notifier is subscribed, so a pass is
    /// not vacuous. On a revert the throwaway fetcher's dead notifier fires
    /// the pair during that refresh and the assertion fails.
    #[tokio::test]
    async fn test_fetch_start_leaves_no_dead_fetcher_notifier() {
        let FetchStub {
            conn,
            share_key,
            root,
            route_id,
            imports,
            handlers,
            dir,
        } = fetch_mode_stub("b1", HaveMapRead::Published).await;

        let mut share = Share::new(
            conn,
            Mode::Fetch {
                root,
                want_index_digest: None,
                share_keys: vec![share_key],
            },
        )
        .expect("share");
        // `Share::start` sends the share-info event; a receiver must exist.
        let _events = share.subscribe_events();
        let cancel = CancellationToken::new();

        // Capture every log on this thread: the test runtime is single-
        // threaded, so the resolver, fetcher, and supervisor tasks log here
        // too, and the guard stays set across the awaits below.
        let captured: Arc<std::sync::Mutex<Vec<u8>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(CaptureWriter(captured.clone()))
            .finish();
        let dispatch = tracing::dispatcher::Dispatch::new(subscriber);
        let _capture = tracing::dispatcher::set_default(&dispatch);

        let start = tokio::time::timeout(Duration::from_secs(60), share.start(cancel.clone()))
            .await
            .expect("Share::start must not hang");
        assert!(
            start.is_ok(),
            "fetch-mode start must succeed against the stub, got: {start:?}"
        );

        // Startup imports exactly twice: the bootstrap resolve and the
        // resolver's `add_share`. Pin that baseline so the import wait below
        // cannot pass before the driven refresh runs.
        assert_eq!(
            imports.load(Ordering::SeqCst),
            2,
            "fetch-mode startup must import exactly twice (bootstrap resolve + add_share)"
        );

        // Wait for the supervised fetcher to come up: the factory constructs
        // the fetcher (subscribing its resolver notifier) before `run`
        // logs its first state, so seeing the state line proves a live
        // fetcher notifier is in the chain.
        wait_for_log(&captured, "state=Indexing", Duration::from_secs(30)).await;

        // Drive a dead remote route through the resolver's dead-routes
        // handler (the first update handler `Share::start` registers), so
        // the resolver refreshes the bootstrap share and calls
        // `share_changed`. The stub returns a distinct header per read, so
        // the refresh's re-read differs from the recorded header and the
        // refresh proceeds to import and notify.
        let route_change = VeilidRouteChange {
            dead_remote_routes: vec![route_id],
            ..Default::default()
        };
        handlers.lock().unwrap()[0].route_change(&route_change);
        // Wait for the refresh's import, the third. The refresh's
        // `share_changed` runs synchronously after that import returns, so
        // once the count reaches 3 the notification has already run: a dead
        // notifier in the chain would have logged its closed-channel pair.
        wait_for_imports(&imports, 3, Duration::from_secs(30)).await;

        let log = String::from_utf8(captured.lock().unwrap().clone()).expect("utf8 log");
        assert!(
            !log.contains("sending on a closed channel"),
            "the resolver's handler chain must not hold a dead fetcher \n\
             notifier after fetch-mode startup; a closed-channel send means \n\
             one does. Captured log: {log}"
        );

        cancel.cancel();
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The bootstrap resolve's have-map read failing with `KeyNotFound` must
    /// not kill fetch-mode startup: the seeder creates the have-map record but
    /// writes it only on its first sync, so a share resolved in that window
    /// references a record key that is not yet in the DHT. `Share::start`
    /// substitutes a full have map — mirroring the resolver's T11 fallback in
    /// `share_resolver.rs` — and startup proceeds past the bootstrap instead
    /// of dying at "failed to resolve index". Reverting the substitution makes
    /// the bootstrap resolve skip the share, `want_index` stay `None`, and
    /// `start` return that error; this test fails.
    #[tokio::test]
    async fn test_fetch_start_survives_unpublished_have_map() {
        let FetchStub {
            conn,
            share_key,
            root,
            dir,
            ..
        } = fetch_mode_stub("b2-have-map-missing", HaveMapRead::KeyNotFound).await;

        let mut share = Share::new(
            conn,
            Mode::Fetch {
                root,
                want_index_digest: None,
                share_keys: vec![share_key],
            },
        )
        .expect("share");
        // `Share::start` sends the share-info event; a receiver must exist.
        let _events = share.subscribe_events();
        let cancel = CancellationToken::new();

        let start = tokio::time::timeout(Duration::from_secs(60), share.start(cancel.clone()))
            .await
            .expect("Share::start must not hang");
        assert!(
            start.is_ok(),
            "fetch-mode start must survive a KeyNotFound have-map read at \
             the bootstrap, got: {start:?}"
        );

        cancel.cancel();
        let _ = std::fs::remove_dir_all(dir);
    }
}
