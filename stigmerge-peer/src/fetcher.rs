use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use backoff::{backoff::Backoff, ExponentialBackoff};
use stigmerge_fileindex::{Index, Indexer};
use tokio::select;
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinHandle, JoinSet};
use tokio::time;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, instrument, trace, warn};
use veilid_core::RecordKey;
use veilnet::Connection;

use crate::block_fetcher::BlockFetcher;
use crate::content_addressable::ContentAddressable;
use crate::error::{classify, CancelError, Failure, Unrecoverable};
use crate::piece_leases::{
    self, CompletionResult, FailureReason, LeaseManagerConfig, PieceLease, PieceLeaseManager,
    RejectedReason,
};
use crate::piece_map::PieceMap;
use crate::piece_verifier::{PieceStatus, PieceStatusNotifier, PieceVerifier};
use crate::share_resolver::{HaveMapSource, ShareNotifier, ShareResolver};
use crate::types::{FileBlockFetch, LocalShareInfo, PieceState, RemoteShareInfo};
use crate::{piece_verifier, Error, Result, Retry};

pub struct Fetcher<C: Connection> {
    conn: C,
    share: LocalShareInfo,

    // State and notifications
    state: State,
    status_tx: watch::Sender<Status>,
    status_rx: watch::Receiver<Status>,

    piece_verifier: PieceVerifier,

    remote_share_rx: flume::Receiver<crate::types::RemoteShareInfo>,

    piece_verified_rx: flume::Receiver<piece_verifier::PieceStatus>,
    share_resolver: ShareResolver<C>,

    // Piece lease management
    piece_lease_manager: PieceLeaseManager,

    initial_shares: Vec<RemoteShareInfo>,

    /// Per-peer pool-restart backoff, keyed by remote share key. Grows on
    /// consecutive pool exits and resets when a re-resolve returns the peer's
    /// real (published) have map. Persists across `fetch` invocations so a peer
    /// that keeps exiting stays throttled.
    peer_restarts: HashMap<RecordKey, PeerRestartBackoff>,

    /// Peers whose pool restart is scheduled, keyed by remote share key with
    /// the earliest instant the restart is allowed. Drives the `fetch` loop's
    /// restart timer arm; empty means no peer is throttled.
    pending_restarts: HashMap<RecordKey, time::Instant>,
}

#[derive(Debug)]
pub enum State {
    Indexing,
    Planning { have_index: Index },
    Fetching,
    Done,
}

impl Display for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            State::Indexing => write!(f, "Indexing"),
            State::Planning { have_index } => match have_index.files().len() {
                0 => write!(f, "Planning"),
                n => write!(
                    f,
                    "Planning {}{}",
                    have_index.files()[0].path().to_str().unwrap_or(""),
                    if n > 1 { "..." } else { "" },
                ),
            },
            State::Fetching => write!(f, "Fetching"),
            State::Done => write!(f, "Done"),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Status {
    NotStarted,
    IndexProgress {
        position: u64,
        length: u64,
    },
    DigestProgress {
        position: u64,
        length: u64,
    },
    FetchProgress {
        fetch_position: i64,
        fetch_length: u64,
        verify_position: u64,
        verify_length: u64,
    },
    Done,
}

/// Per-peer backoff for restarting a fetch pool after it exits.
///
/// A fetch pool exits when it can offer nothing more (for example the peer's
/// have map has not arrived yet, so the lease manager has no piece to grant).
/// Re-resolving and restarting immediately on every exit hot-loops on such a
/// peer. Each peer therefore gets its own [`PeerRestartBackoff`], keyed by
/// remote share key: the delay grows on consecutive pool exits (initial
/// 500 ms, doubling to a 30 s max) and resets when a re-resolve returns the
/// peer's real (published) have map, so a peer that becomes productive is
/// resumed promptly instead of staying throttled.
///
/// The total capped delay is 60 s: once the cumulative applied delay reaches
/// the cap the backoff resets, so a peer is never throttled or retried forever
/// (it is never permanently evicted). The fetcher enforces the delay with a
/// timer arm, never by sleeping in its `select!` loop.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PeerRestartBackoff {
    /// Delay before the next pool restart; doubles on consecutive exits.
    delay: Duration,
    /// Cumulative delay applied across exits, compared against the total cap.
    total_applied: Duration,
    /// Consecutive pool exits recorded since the last reset.
    restarts: usize,
}

impl PeerRestartBackoff {
    /// Delay before the first throttled pool restart.
    const INITIAL_DELAY: Duration = Duration::from_millis(500);
    /// Upper bound on a single restart delay.
    const MAX_DELAY: Duration = Duration::from_secs(30);
    /// Total capped cumulative delay: once the applied delay reaches this, the
    /// backoff resets so the peer keeps being retried (never evicted).
    const TOTAL_CAP: Duration = Duration::from_secs(60);

    fn new() -> Self {
        Self {
            delay: Self::INITIAL_DELAY,
            total_applied: Duration::ZERO,
            restarts: 0,
        }
    }

    /// Record a pool exit and return the delay to wait before restarting the
    /// peer's pool. The delay doubles on consecutive exits up to [`MAX_DELAY`]
    /// (500 ms, 1 s, 2 s, ...). Once the cumulative applied delay reaches the
    /// total cap, the backoff resets so the peer is retried from the initial
    /// delay again rather than being throttled forever.
    fn record_pool_exit(&mut self) -> Duration {
        self.restarts += 1;
        let delay = self.delay;
        self.total_applied += delay;
        self.delay = (self.delay * 2).min(Self::MAX_DELAY);
        if self.total_applied >= Self::TOTAL_CAP {
            // Total cap reached: give the peer a fresh start so it keeps being
            // retried promptly instead of being throttled or evicted forever.
            self.reset();
        }
        delay
    }

    /// Reset the backoff to the initial delay. The fetcher calls this when a
    /// re-resolve returns the peer's real (published) have map, so a peer that
    /// has become productive is resumed promptly.
    fn reset(&mut self) {
        *self = Self::new();
    }

    /// The current delay (before the next doubling). Test-only accessor: the
    /// fetcher drives the backoff through `record_pool_exit`/`reset` and the
    /// unit tests assert on this.
    #[cfg(test)]
    fn current_delay(&self) -> Duration {
        self.delay
    }

    /// Consecutive pool exits recorded since the last reset. Test-only, as above.
    #[cfg(test)]
    fn restarts(&self) -> usize {
        self.restarts
    }
}

impl<C: Connection + Clone + Send + Sync + 'static> Fetcher<C> {
    /// Construct a fetcher that owns its status channel. Callers that need
    /// the status channel to outlive this fetcher instance should use
    /// [`Fetcher::new_with_status`] and pass an external sender instead.
    pub async fn new(
        conn: C,
        share: LocalShareInfo,
        piece_verifier: PieceVerifier,
        share_resolver: ShareResolver<C>,
        initial_shares: Vec<RemoteShareInfo>,
    ) -> Self {
        let (status_tx, _status_rx) = watch::channel(Status::NotStarted);
        Self::new_with_status(
            status_tx,
            conn,
            share,
            piece_verifier,
            share_resolver,
            initial_shares,
        )
        .await
    }

    /// Construct a fetcher that reports progress through an external status
    /// channel. The caller keeps a sender clone so the channel outlives this
    /// fetcher instance across restarts; the fetcher's receiver subscribes to
    /// that channel.
    pub async fn new_with_status(
        status_tx: watch::Sender<Status>,
        conn: C,
        share: LocalShareInfo,
        piece_verifier: PieceVerifier,
        share_resolver: ShareResolver<C>,
        initial_shares: Vec<RemoteShareInfo>,
    ) -> Self {
        let status_rx = status_tx.subscribe();

        let (share_notifier, remote_share_rx) = ShareNotifier::new("fetcher");
        share_resolver.subscribe(Box::new(share_notifier)).await;

        let (piece_notifier, piece_verified_rx) = PieceStatusNotifier::new();
        piece_verifier.subscribe(Box::new(piece_notifier)).await;

        // Initialize piece lease manager with default config
        let lease_config = LeaseManagerConfig::default();
        let piece_lease_manager = PieceLeaseManager::new(lease_config);

        Fetcher {
            conn,
            share,

            state: State::Indexing,
            status_tx,
            status_rx,

            piece_verifier,

            remote_share_rx,

            piece_verified_rx,
            share_resolver,
            piece_lease_manager,

            initial_shares,

            peer_restarts: HashMap::new(),
            pending_restarts: HashMap::new(),
        }
    }

    pub fn subscribe_fetcher_status(&self) -> watch::Receiver<Status> {
        self.status_rx.clone()
    }

    #[instrument(skip_all, err)]
    pub async fn run(mut self, cancel: CancellationToken, retry: Retry) -> Result<()> {
        loop {
            info!(state = %self.state);
            if matches!(self.state, State::Done) {
                cancel.cancelled().await;
                return Ok(());
            }
            backoff_retry!(
                cancel,
                retry,
                {
                    let cancel_iter = cancel.clone();
                    self.state =
                        match self.state {
                            // Only unrecoverable failures are permanent; a
                            // transient failure retries with backoff.
                            State::Indexing => self.index(cancel_iter).await.map_err(|err| {
                                match classify(&err) {
                                    Failure::Permanent => backoff::Error::Permanent(err),
                                    Failure::Transient | Failure::Cancelled => err.into(),
                                }
                            })?,
                            State::Planning { ref have_index } => self
                                .plan(cancel_iter, have_index.clone())
                                .await
                                .map_err(|err| match classify(&err) {
                                    Failure::Permanent => backoff::Error::Permanent(err),
                                    Failure::Transient | Failure::Cancelled => err.into(),
                                })?,
                            State::Fetching => self.fetch(cancel_iter).await?,
                            State::Done => {
                                info!("done");
                                cancel.cancelled().await;
                                return Ok(());
                            }
                        };
                },
                {
                    self.conn.reset().await?;
                }
            )?;
        }
    }

    #[instrument(skip_all, err)]
    async fn index(&mut self, cancel: CancellationToken) -> Result<State> {
        let indexer = Indexer::from_wanted(&self.share.want_index)
            .await
            .context(Unrecoverable::new("indexer"))?;

        // Set status updates while indexing
        let mut index_progress = indexer.subscribe_index_progress();
        let mut digest_progress = indexer.subscribe_digest_progress();
        let status_tx = self.status_tx.clone();
        let status_cancel = cancel.child_token();
        let status_task_cancel = status_cancel.clone();
        let status_task: JoinHandle<Result<()>> = tokio::spawn(async move {
            loop {
                select! {
                    _ = status_cancel.cancelled() => {
                        return Ok(());
                    }
                    res = index_progress.changed() => {
                        res.context(Unrecoverable::new("receive index progress"))?;
                        let progress = index_progress.borrow_and_update();
                        status_tx.send_replace(
                            Status::IndexProgress{
                                position: progress.position,
                                length: progress.length,
                            });
                    }
                    res = digest_progress.changed() => {
                        res.context(Unrecoverable::new("receive digest progress"))?;
                        let progress = digest_progress.borrow_and_update();
                        status_tx.send_replace(
                            Status::DigestProgress{
                                position: progress.position,
                                length: progress.length,
                            });
                    }
                }
            }
        });

        // Index the file
        let have_index = indexer
            .index()
            .await
            .context(Unrecoverable::new("index local share"))?;

        // Stop status updates
        status_task_cancel.cancel();
        match status_task.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!("status progress: {e}"),
            Err(e) => warn!("status progress task: {e}"),
        };

        // Ready for planning
        Ok(State::Planning { have_index })
    }

    #[instrument(skip_all, err, fields(
        root = ?have_index.root(),
        file_names = ?have_index.files().iter().map(|f| f.path()).collect::<Vec<&std::path::Path>>(),
    ))]
    async fn plan(&mut self, _cancel: CancellationToken, have_index: Index) -> Result<State> {
        let diff = self.share.want_index.diff(&have_index);
        let mut want_length = 0;
        let total_length = self.share.want_index.payload().length();

        // Initialize wanted pieces in lease manager
        let mut wanted_pieces = PieceMap::new();
        for want_block in &diff.want {
            wanted_pieces.set(TryInto::<u32>::try_into(want_block.piece_index).unwrap());
            want_length += want_block.block_length;
        }
        self.piece_lease_manager
            .set_wanted_pieces(&wanted_pieces)
            .await;
        for have_block in diff.have {
            self.piece_verifier
                .update_piece(PieceState::new(
                    have_block.file_index,
                    have_block.piece_index,
                    have_block.piece_offset,
                    self.share.want_index.payload().pieces()[have_block.piece_index].block_count(),
                    have_block.block_index,
                ))
                .await?;
        }
        self.status_tx.send_modify(|status| {
            *status = Status::FetchProgress {
                fetch_position: 0,
                fetch_length: total_length.try_into().unwrap(),
                verify_position: 0,
                verify_length: TryInto::<u64>::try_into(
                    self.share.want_index.payload().pieces().len(),
                )
                .unwrap(),
            };
        });
        Ok(if want_length == 0 {
            self.status_tx.send_replace(Status::Done);
            State::Done
        } else {
            State::Fetching
        })
    }

    #[instrument(skip_all, err)]
    async fn fetch(&mut self, cancel: CancellationToken) -> Result<State> {
        let mut tasks = JoinSet::new();
        let mut task_shares = HashMap::new();
        let mut share_tasks: HashMap<RecordKey, AbortHandle> = HashMap::new();
        let task_cancel = cancel.child_token();

        for remote_share in self.initial_shares.iter() {
            // Register the peer's have map before spawning its pool: the lease
            // manager rejects leases from peers it does not know, so without
            // this the pool's first pop_piece fails with NoMatchingPieces.
            self.piece_lease_manager
                .add_peer(&remote_share.key, &remote_share.have_map)
                .await;
            let remote_share_key = remote_share.key.clone();
            let remote_share = Arc::new(remote_share.clone());
            let pool = FetchPool::new(FetchPoolParams {
                conn: self.conn.clone(),
                local_share: self.share.clone(),
                remote_share,
                piece_verifier: self.piece_verifier.clone(),
                piece_lease_manager: self.piece_lease_manager.clone(),
            });
            {
                let task_cancel = task_cancel.child_token();
                let handle = tasks.spawn(pool.run(task_cancel));
                task_shares.insert(handle.id(), remote_share_key.clone());
                share_tasks.insert(remote_share_key, handle);
            }
        }

        loop {
            // Arm the earliest scheduled peer restart. While a peer is throttled
            // this sleep is what keeps the loop from spinning on its pool exit;
            // it is superseded by any share/piece event or by `cancel`, and
            // parks forever when no peer is throttled. The delay is never slept
            // inside a select arm body.
            let restart_at = self.pending_restarts.values().min().copied();
            let restart_sleep = async {
                match restart_at {
                    Some(at) => time::sleep_until(at).await,
                    None => std::future::pending::<()>().await,
                }
            };
            // Only offer the pool-exit arm while a pool is actually running.
            // An empty JoinSet makes join_next_with_id() ready immediately with
            // None, which would spin the loop and swallow the restart timer.
            let join_next = async {
                if tasks.is_empty() {
                    std::future::pending::<Option<_>>().await
                } else {
                    tasks.join_next_with_id().await
                }
            };
            select! {
                _ = restart_sleep => {
                    // A peer's backoff window elapsed: re-resolve it and restart
                    // its pool. The re-resolve reads the peer's current have map;
                    // a real (published) map resets that peer's backoff so it is
                    // resumed promptly rather than staying throttled.
                    let now = time::Instant::now();
                    let due: Vec<RecordKey> = self
                        .pending_restarts
                        .iter()
                        .filter(|(_, &at)| at <= now)
                        .map(|(key, _)| key.clone())
                        .collect();
                    for remote_share_key in due {
                        let remote_share =
                            self.share_resolver.add_share(&remote_share_key).await?;
                        self.pending_restarts.remove(&remote_share_key);
                        if self.share_resolver.have_map_source(&remote_share_key).await
                            == Some(HaveMapSource::Published)
                        {
                            if let Some(backoff) = self.peer_restarts.get_mut(&remote_share_key) {
                                backoff.reset();
                            }
                        }
                        self.piece_lease_manager
                            .add_peer(&remote_share.key, &remote_share.have_map)
                            .await;
                        let pool = FetchPool::new(FetchPoolParams {
                            conn: self.conn.clone(),
                            local_share: self.share.clone(),
                            remote_share: Arc::new(remote_share),
                            piece_verifier: self.piece_verifier.clone(),
                            piece_lease_manager: self.piece_lease_manager.clone(),
                        });
                        {
                            let task_cancel = task_cancel.child_token();
                            let handle = tasks.spawn(pool.run(task_cancel));
                            task_shares.insert(handle.id(), remote_share_key.clone());
                            share_tasks.insert(remote_share_key, handle);
                        }
                    }
                }
                _ = cancel.cancelled() => {
                    for handle in share_tasks.values() {
                        handle.abort();
                    }
                    tasks
                        .join_all()
                        .await
                        .into_iter()
                        .collect::<Result<()>>()?;
                    if self.piece_verifier.is_complete().await && self.piece_lease_manager.is_empty().await {
                        return Ok(State::Done);
                    }
                    return Err(CancelError.into());
                }
                res = self.remote_share_rx.recv_async() => {
                    // TODO: This could be improved to self-moderate, limiting
                    // the number of remote shares being fetched from, evicting
                    // known unproductive fetchpools to try new ones. As it
                    // stands now, we'd promiscuously fetch from every remote
                    // peer we discover up to the max, which for a popular
                    // share, could exhaust compute & memory.
                    let mut remote_share = res?;

                    // Shouldn't happen, but ignore self-resolves.
                    if self.share.key == remote_share.key {
                        trace!("ignoring self-resolved share");
                        continue;
                    }

                    // Ignore remote shares that have the wrong index.
                    let remote_index_digest = remote_share.index.digest()?;
                    if remote_index_digest != self.share.want_index_digest {
                        warn!(
                            key = ?remote_share.key,
                            remote_index_digest = hex::encode(remote_index_digest),
                            want_index_digest = hex::encode(self.share.want_index_digest),
                            "remote share does not match wanted index",
                        );
                        continue;
                    }
                    self.piece_lease_manager.add_peer(&remote_share.key, &remote_share.have_map).await;
                    if !share_tasks.contains_key(&remote_share.key) {
                        let remote_share_key = remote_share.key.clone();
                        let pool = FetchPool::new(FetchPoolParams {
                            conn: self.conn.clone(),
                            local_share: self.share.clone(),
                            remote_share: Arc::new(remote_share),
                            piece_verifier: self.piece_verifier.clone(),
                            piece_lease_manager: self.piece_lease_manager.clone(),
                        });
                        {
                            let task_cancel = task_cancel.child_token();
                            let handle = tasks.spawn(pool.run(task_cancel));
                            task_shares.insert(handle.id(), remote_share_key.clone());
                            share_tasks.insert(remote_share_key, handle);
                        }
                    }
                }
                res = join_next => {
                    let (id, res) = match res {
                        Some(res) => res?,
                        None => continue,
                    };
                    trace!(?res, ?id, "pool exited");
                    let remote_share_key = match task_shares.get(&id) {
                        Some(key) => key.clone(),
                        None => {
                            trace!(?id, "no tasks scheduled");
                            continue;
                        }
                    };
                    share_tasks.remove(&remote_share_key);

                    // Record this pool exit and schedule a delayed re-resolve +
                    // restart instead of doing it inline. Re-resolving and
                    // restarting immediately on every exit hot-loops on a peer
                    // whose have map has not arrived: the lease manager grants
                    // nothing, the pool exits at once, and the fetcher spins.
                    // The per-peer backoff grows the delay on consecutive exits;
                    // the loop's restart timer arm performs the re-resolve when
                    // the delay elapses and resets the backoff when the re-resolve
                    // returns the peer's real (published) have map. The delay is
                    // enforced by the timer arm, never by sleeping in this select.
                    let delay = self
                        .peer_restarts
                        .entry(remote_share_key.clone())
                        .or_insert_with(PeerRestartBackoff::new)
                        .record_pool_exit();
                    debug!(
                        key = ?remote_share_key,
                        delay_ms = delay.as_millis() as u64,
                        "pool exited; peer restart scheduled after backoff",
                    );
                    self.pending_restarts
                        .insert(remote_share_key, time::Instant::now() + delay);
                }
                res = self.piece_verified_rx.recv_async() => {
                    let piece_status = res?;
                    match piece_status {
                        PieceStatus::ValidPiece{ index_complete, piece_index, .. } => {
                            let piece_length = self.share.want_index.payload().pieces()[piece_index].length();
                            if let Err(err) = self.piece_lease_manager.release_piece(
                                piece_index,
                                CompletionResult::Success,
                            ).await {
                                warn!(?err, ?piece_index, "failed to release valid piece");
                            }
                            self.status_tx.send_modify(|status| {
                                if let Status::FetchProgress { verify_position, fetch_position, .. } = status {
                                    *verify_position += 1;
                                    *fetch_position += TryInto::<i64>::try_into(piece_length).unwrap();
                                }
                            });
                            if index_complete {
                                task_cancel.cancel();
                                return Ok(State::Done);
                            }
                        }
                        PieceStatus::InvalidPiece{ piece_index, .. } => {
                            // Re-queue all the blocks in the failed piece
                            if let Err(err) = self.piece_lease_manager.release_piece(
                                piece_index,
                                CompletionResult::Failure(FailureReason::VerificationFailed),
                            ).await {
                                warn!(?err, ?piece_index, "failed to release invalid piece");
                            }
                        }
                        PieceStatus::IncompletePiece { .. } => {}
                    }
                }
            }
        }
    }
}

struct FetchPool<C: Connection + Clone> {
    conn: C,
    local_share: LocalShareInfo,
    remote_share: Arc<RemoteShareInfo>,

    piece_verifier: PieceVerifier,
    piece_lease_manager: PieceLeaseManager,
}

/// Parameters for creating a FetchPool
struct FetchPoolParams<C: Connection + Clone> {
    conn: C,
    local_share: LocalShareInfo,
    remote_share: Arc<RemoteShareInfo>,
    piece_verifier: PieceVerifier,
    piece_lease_manager: PieceLeaseManager,
}

impl<C: Connection + Clone + Send + Sync + 'static> FetchPool<C> {
    fn new(params: FetchPoolParams<C>) -> Self {
        Self {
            conn: params.conn,
            local_share: params.local_share,
            remote_share: params.remote_share,
            piece_verifier: params.piece_verifier,
            piece_lease_manager: params.piece_lease_manager,
        }
    }

    #[tracing::instrument(skip_all, err)]
    async fn run(mut self, cancel: CancellationToken) -> Result<()> {
        debug!(share_key = ?self.remote_share.key, "starting fetch pool");
        let mut backoff = ExponentialBackoff {
            initial_interval: Duration::from_millis(50),
            max_interval: Duration::from_secs(30),
            max_elapsed_time: Some(Duration::from_secs(60)),
            ..Default::default()
        };

        loop {
            select! {
                biased;
                _ = cancel.cancelled() => {
                    return Err(CancelError.into());
                }
                res = async {
                    trace!("requesting lease");
                    self.piece_lease_manager.acquire_lease(&self.remote_share.key).await
                } => {
                    trace!(is_ok = res.is_ok(), "response from lease manager");
                    let err = match res {
                        Ok(lease) => {
                            match self.fetch_lease(&lease, cancel.clone()).await {
                                Ok(()) => {
                                    backoff.reset();
                                    continue;
                                }
                                Err(err) => {
                                    // After expiry reclamation this release can
                                    // fail with LeaseNotFound: the piece is
                                    // already back in `wanted`, so log it and
                                    // let the fetch loop restart the pool rather
                                    // than ending the pool on a stale lease.
                                    if let Err(release_err) = self.piece_lease_manager
                                        .release_piece(
                                            lease.piece_index(),
                                            CompletionResult::Failure(FailureReason::NetworkError),
                                        )
                                        .await
                                    {
                                        warn!(
                                            ?release_err,
                                            piece_index = lease.piece_index(),
                                            "failed to release lease after fetch failure"
                                        );
                                    }
                                    return Err(err);
                                }
                            }
                        }
                        Err(err) => {
                            if let piece_leases::Error::LeaseRejected(RejectedReason::PeerAtCapacity) = err { backoff.reset() }
                            err
                        }
                    };
                    warn!(?err, share_key = ?self.remote_share.key);
                    let delay = backoff
                        .next_backoff()
                        .ok_or(Error::msg("max attempts reached"))?;
                    tokio::time::sleep(delay).await;
                    debug!(?delay, "resuming");
                }
            }
        }
    }

    /// Fetch a leased piece
    async fn fetch_lease(&mut self, lease: &PieceLease, cancel: CancellationToken) -> Result<()> {
        let task_cancel = cancel.child_token();

        // Generate blocks for the leased piece
        let file_index = self
            .local_share
            .want_index
            .file_index_for_piece(lease.piece_index());
        let piece_info = &self.local_share.want_index.payload().pieces()[lease.piece_index()];

        let (blocks_tx, blocks_rx) = flume::bounded(piece_info.block_count());

        for block_index in 0..piece_info.block_count() {
            blocks_tx.send(FileBlockFetch {
                file_index,
                piece_index: lease.piece_index(),
                piece_offset: 0,
                block_index,
            })?;
        }
        // Close the channel once every block of the piece is queued: when the
        // buffer drains, `recv_async` returns Disconnected and a fetcher task
        // finishes. Leaving the sender alive would park the remaining tasks on
        // `recv_async` forever, so one failed block fetch (e.g. a block-request
        // timeout) could hang the lease join on a sibling that will never
        // receive another block.
        drop(blocks_tx);

        // Five concurrent block fetchers
        let mut tasks = JoinSet::new();
        for _ in 0..5 {
            let blocks_rx = blocks_rx.clone();
            let cancel = task_cancel.clone();
            let conn = self.conn.clone();
            let local_root = self.local_share.root.clone();
            let remote_share = self.remote_share.clone();
            let piece_verifier = self.piece_verifier.clone();
            tasks.spawn(async move {
                let mut block_fetcher = BlockFetcher::new(conn, local_root);
                loop {
                    let block_fetch = select! {
                        _ = cancel.cancelled() => return Err(CancelError.into()),
                        res = blocks_rx.recv_async() => match res {
                            Ok(block_fetch) => block_fetch,
                            // Channel closed: every block of the piece has been
                            // queued (and likely fetched by a sibling); done.
                            // `RecvError` has only the `Disconnected` variant.
                            Err(flume::RecvError::Disconnected) => return Ok(()),
                        },
                    };
                    // Cover the block fetch with cancellation as well as the
                    // fetcher's own request timeout, so a hung or slow peer
                    // reply cannot keep this task (and the lease join) alive
                    // past cancellation.
                    let result = select! {
                        _ = cancel.cancelled() => return Err(CancelError.into()),
                        result = block_fetcher.fetch_block(remote_share.clone(), &block_fetch, true) => result,
                    };
                    match result {
                        Ok((piece_state, _)) => {
                            piece_verifier.update_piece(piece_state).await?;
                        }
                        Err(err) => {
                            return Err(err);
                        }
                    }
                }
            });
        }

        tasks
            .join_all()
            .await
            .into_iter()
            .find(|res| res.is_err())
            .unwrap_or(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::PeerRestartBackoff;
    use std::time::Duration;

    /// Consecutive pool exits double the restart delay from the initial 500 ms
    /// up to the 30 s ceiling: 500 ms, 1 s, 2 s, 4 s, 8 s, 16 s, 30 s. This is
    /// the "increasing delays" half of the backoff contract; a fixed or
    /// always-reset delay would fail it.
    #[test]
    fn peer_restart_backoff_delay_increases_on_consecutive_pool_exits() {
        let mut backoff = PeerRestartBackoff::new();
        let expected = [
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
            Duration::from_secs(16),
            Duration::from_secs(30),
        ];
        for (i, want) in expected.iter().enumerate() {
            let got = backoff.record_pool_exit();
            assert_eq!(&got, want, "pool exit {} delay", i + 1);
        }
        assert!(
            expected.windows(2).all(|w| w[0] < w[1]),
            "delays must strictly increase up to the ceiling"
        );
    }

    /// A peer that publishes a real (published) have map gets its backoff reset,
    /// so the next pool exit retries at the initial delay instead of the grown
    /// one. This is "prompt resume": the peer is throttled only until it becomes
    /// productive, then resumes promptly. The fetcher triggers this reset when a
    /// re-resolve returns a `Published` have map.
    #[test]
    fn peer_restart_backoff_real_have_map_reset_resumes_promptly() {
        let mut backoff = PeerRestartBackoff::new();
        // Two pool exits grow the delay past the initial value.
        backoff.record_pool_exit(); // returns 500 ms
        backoff.record_pool_exit(); // returns 1 s
        assert!(
            backoff.current_delay() > PeerRestartBackoff::INITIAL_DELAY,
            "the peer must be throttled (delay grown past the initial) before the reset"
        );
        let throttled_delay = backoff.current_delay();

        // The fetcher resets when a re-resolve returns the peer's real map.
        backoff.reset();
        assert_eq!(
            backoff.current_delay(),
            PeerRestartBackoff::INITIAL_DELAY,
            "reset must return the backoff to the initial delay"
        );
        assert_eq!(
            backoff.restarts(),
            0,
            "reset must clear the consecutive-exit count"
        );

        // The next pool exit retries at the initial delay, not the grown one: the
        // peer resumes promptly instead of staying throttled.
        let resumed = backoff.record_pool_exit();
        assert_eq!(
            resumed,
            PeerRestartBackoff::INITIAL_DELAY,
            "after the reset the peer must retry at the initial delay"
        );
        assert!(
            resumed < throttled_delay,
            "the resumed delay must be shorter than the grown (throttled) delay"
        );
    }

    /// Distinguishes "throttled" from "hung": a single delay never exceeds the
    /// 30 s ceiling, and the 60 s total cap resets the backoff so the peer keeps
    /// being retried. A hung fetcher would stop retrying entirely; a throttled
    /// one retries at bounded delays and is never permanently evicted.
    #[test]
    fn peer_restart_backoff_total_cap_resets_so_peer_is_never_evicted() {
        let mut backoff = PeerRestartBackoff::new();
        let mut reached_cap_and_resumed = false;
        for _ in 0..20 {
            let delay = backoff.record_pool_exit();
            assert!(
                delay <= PeerRestartBackoff::MAX_DELAY,
                "a single delay must never exceed the ceiling (throttled, not hung)"
            );
            if backoff.restarts() == 0 {
                // The total cap was just reached and the backoff reset inside this
                // call. The next exit must retry at the initial delay: the peer is
                // retried, never evicted.
                let next = backoff.record_pool_exit();
                assert_eq!(
                    next,
                    PeerRestartBackoff::INITIAL_DELAY,
                    "after the total-cap reset the peer must retry at the initial delay"
                );
                reached_cap_and_resumed = true;
                break;
            }
        }
        assert!(
            reached_cap_and_resumed,
            "the total cap must be reached and the backoff reset within 20 exits"
        );
    }
}
