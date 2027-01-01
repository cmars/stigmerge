# Changelog

All notable changes to this project will be documented in this file.

## [stigmerge-v0.6.6] - 2027-01-01

### 🐛 Bug Fixes

- *(docker)* Install tools without default features
- *(docker)* Bump rust image base to 1.101
- Hold the retry backoff lock only to pick the delay
- Print the version banner on the --version path
- Clear four deny-level clippy errors and gate clippy in CI
- Enable sha2 asm for non-Windows builds
- Fix the e2e runner for large-file transfer runs
- Read the file once while indexing
- Size the share record schema from the encoded index
- Resolve a missing have-map optimistically and throttle peer restarts
- Resolve a missing have-map optimistically at the bootstrap
- Register initial-share peers and park the idle fetch loop
- Add unit tests for the indexing buffer pool and read-failure path

### 🧹 Other

- Add a measure profile for perf runs
- Add an index workload example for measurement

## [stigmerge-v0.6.5] - 2026-12-29

### 🧹 Fixes

- Drop the sha2 asm feature that breaks the Windows build

## [stigmerge-v0.6.4] - 2026-12-29

### Fixes

- *(stigmerge)* Release v0.6.4
- Drop a gossip peer whose records are gone instead of retrying

The gossip task retried a dead key until its backoff window exhausted.

A peer learned by gossip can advertise a share whose paired have-map
record was never published. The share record still resolves, so the
digest gate passes, but the later have-map read fails with veilid's
KeyNotFound for the have-map key (the "Key not found: VLD0:<key>" lines
in the after-batch seed logs). add_known_peer propagated that error, and
backoff_retry! turned it into a transient retry, so the task re-resolved
the dead key on every backoff tick until the window ran out.

Treat key-not-found as terminal. is_key_not_found walks the error chain
for VeilidAPIError::KeyNotFound. add_known_peer, the advertise_self
known-peer loop, and the peers-of-peers path now drop the peer instead
of retrying it: no peer is recorded, no peer is chased, and no retry is
scheduled.

KeyNotFound is terminal because veilid only emits it after a node has
explicitly answered that the record does not exist; an offline node or a
fanout nobody answered surfaces as TryAgain, which stays retryable. A
dropped peer is not lost: it re-enters through later gossip if it comes
back.

The fault test drives the gossip run loop with a stub connection whose
have-map read returns KeyNotFound and asserts the dead key is resolved
exactly once, no backoff interval is drawn, and the peer is neither
recorded nor chased. Reverting the drop makes the test fail with five
resolves instead of one.
- Release v0.6.4

### 📦 Dependencies

- Update veilnet to 0.4.6 and veilid-core to 0.5.8

Co-authored-by: factory-droid[bot] <138933559+factory-droid[bot]@users.noreply.github.com>
- Update veilnet to 0.5.1 and veilid-core to 0.6.0

veilid-core 0.6.0 requires Rust 1.95, so raise rust-version and the
Docker base images to match.

Co-authored-by: factory-droid[bot] <138933559+factory-droid[bot]@users.noreply.github.com>

### 🧹 Other

- Add the in-place upgrade e2e test

The new script builds the old binary from the last release tag in a
temporary git worktree, seeds a 2 MiB file with it, stops the old
seeder, then runs the new binary against the same state directory to
seed and fetch. It verifies that a state directory written by the
previous release opens in place under veilid-core 0.6.0: the node
identity and share key load, the table store migrates from
keyvaluedb to async-sqlite, and the fetched file matches the original
digest.

Verified against the live network. The script passes; the residual
fetch-stall flakiness matches the pre-existing baseline on both stacks
and is tracked for a later sprint.
- Add error classification for retry supervision
- Interrupt a hung retry attempt when the cancel token fires

The backoff_retry! attempt block now selects against the cancel token, so a hung Veilid API call or a mutex wait behind a stuck holder is interrupted and the task returns CancelError instead of hanging the process. The peer_gossip reannounce arm gets the same treatment. A fault-injection test pins the fix.
- Add the e2e runner with failure classification

The stigmerge-e2e workspace member replaces the orchestration in both e2e scripts with one typed runner: it spawns the stigmerge binary, polls, classifies each run (pass, fetch-stall, hung-process, dead-process), and writes one JSON record per run with the provenance, outcome, duration, and evidence the measurement protocol names. The scripts become thin wrappers with unchanged interfaces, so CI keeps working. The crate sets publish = false so release-plz leaves it alone.
- Retry transient failures instead of ending the task

The seeder's two have_map.sync sites and the update_piece call go through backoff retry, so a failed DHT write retries instead of ending the seeder. The fetcher's Indexing and Planning arms map only unrecoverable errors to Permanent; the rest retry. The SendError handlers log the dead consumer instead of cancelling app-wide, leaving the supervision response to T5.
- Give each supervised task its own backoff state

Share no longer holds one Arc<Mutex<ExponentialBackoff>> shared by the resolver, announcer, gossip, fetcher, and seeder. Each component gets its own Retry::default() where Share::start constructs it, so a component's failure storm advances only its own interval and its exhausted path resets only its own 15-minute window. A task restart begins a fresh window.
- Restart failed tasks and end the process only on permanent errors

Share::join applies first-error-wins instead of JoinSet::join_all, so the first task to fail with a non-cancelled error cancels its siblings and surfaces that error instead of letting one hung task hide the others. App::run classifies the surfaced error: Transient restarts the task through its factory, Permanent ends the process with diagnostics naming the task, Cancelled shuts down within a bounded timeout. Handler registration moves out of the component constructors into Share::start, so a restart reuses the connection handlers instead of stacking new ones, and each supervised task gets its own Retry::default() whose exhausted window escalates to Permanent rather than restarting forever. PieceVerifier's handler chain is self-healing, so a restarted seeder or fetcher no longer poisons update_piece for later calls.
- Reclaim piece leases whose holder died

acquire_lease now reclaims expired leases before granting a new one, at most once per cleanup_interval. A lease whose holder died (panic, abort, or a dropped fetch JoinSet) previously stranded its piece forever: it left the wanted set and no pool ever fetched it again, which is the suspected stall root cause. cleanup_expired_leases routes each expired lease through the existing release_piece(CompletionResult::Expired) path, so the piece returns to wanted, the holder's current_leases decrements, and its peer ranking records an expiry. The fetcher's release_piece call in FetchPool::run no longer propagates a LeaseNotFound with ?; it logs and lets the fetch loop restart the pool, so a reclaimed lease cannot end the pool or mask the real fetch error. test_stranded_lease_reclaimed pins the behavior: a lease whose holder is dropped returns to wanted and is re-acquired, and the test fails if reclamation is reverted.
- Reject peers whose share index digest does not match

ShareResolver::new_task takes the wanted index digest, and resolve_and_watch gates on it after computing the resolved index digest and before reading the have map, importing the route, watching DHT values, or notifying share_changed. A resolved share whose index digest differs from the wanted digest is rejected with a typed IndexDigestMismatch error instead of being chased, which closes the gossip path that produced the mystery-share Key not found noise. add_known_peer rejects a mismatched advertised peer rather than resolving then removing it. The fetch-mode bootstrap loop tolerates a mismatched configured key the way it already tolerates one resolved from a bootstrap peer, so a stale configured key warns and continues instead of ending startup. test_index_digest_mismatch_rejects_peer pins the gate: the resolver aborts before the have-map read and the watch, and the test fails if the gate is reverted.
- Preserve per-run e2e logs under an override directory

The runner deletes each run's temp dirs when the run ends, so the process
logs behind the classification evidence die with the run. Setting
STIGMERGE_E2E_LOG_DIR to a non-empty directory writes the per-run seed and
fetch logs there, named by run index so batch runs do not clobber each
other; unset or empty keeps the default behavior. The T9 batches used this
to keep hung-run logs for post-run analysis.
- Publish every piece the seeder verifies

A Seed-mode share spawned the seeder through spawn_supervised, but
Share::start ran the verify loop in the same task right after, calling
piece_verifier.update_piece for every block before the seeder task was
first polled. Seeder::new subscribes to the piece verifier inside that
task, so the subscription happens only on first poll, and the verifier
delivers a completed piece only to handlers subscribed at that instant.
Pieces that completed before the subscription ran were recorded by the
verifier but never delivered, so Seeder::run never called
have_map.update_piece. StableHaveMap::new_local started empty, sync
early-returned while not dirty, and update_piece was driven only from the
drained verified_rx, so the published have map stayed empty. Fetchers
read that empty map through read_remote, found no matching pieces, hit
LeaseRejected(NoMatchingPieces), exhausted the pool backoff, and
re-resolved into the same stale map in a loop.

The verify loop moves into the seeder factory, so it runs after
Seeder::new subscribed and before seeder.run, inside the supervised
task; a restart re-runs it. verify_all_pieces re-drives update_piece for
every block of every piece, and the SeederAvailable send failure is
logged rather than propagated, because a lost UI event must not restart
the seeder task through its factory.

The have map now heals itself. load_existing reads the published piece
map from the record on startup, so a restarted seeder serves the pieces
it already published instead of starting empty. sync compares the piece
map against a stored published copy and attempts the write on the
periodic tick, skipping the DHT write when the published map already
matches, so a stranded piece is republished within one tick even if the
verified_rx delivery was missed.

The fetcher's exit handler re-registers the peer's freshly-read have map
with the lease manager before building the replacement pool, so a
re-resolve cannot race the resolver notification and restart against a
stale map.

Three fault tests cover the behavior.
test_seeder_republishes_pieces_verified_before_subscription verifies
every piece before Seeder::new subscribes, then runs the production
ordering and asserts the seeder publishes a have map holding every
piece; neutralizing verify_all_pieces makes it fail. The test lives in
stigmerge-peer and builds the seeder directly, so it pins the rescue
mechanism; the share.rs factory wiring is covered by the seed-fetch e2e
smoke rather than a cross-crate unit test.
test_restarted_seeder_serves_previously_published_pieces loads a
published map on restart and serves its blocks.
test_fetcher_completes_when_have_map_completes drives a fetcher to
completion when the peer's have map completes.
- Bound the block-request await so a lost reply cannot hang the fetcher

The block fetch path awaited `routing_context.app_call` with no bound. A lost
seeder reply (a dropped app_call, a transient connection error, or a reply
dropped in the seeder's unjoined reply JoinSet) never returned, and the block
task's select covered only cancellation and the block channel, not the fetch
itself. The task and the `fetch_lease` JoinSet join hung forever, so
`FetchPool::run` never exited and the fetcher never self-recovered (the T9
block-request stall).

`BlockFetcher::request_block` now wraps the `app_call` in
`tokio::time::timeout(BLOCK_REQUEST_TIMEOUT, ...)`. A lost reply surfaces as an
error within the bound, logged at warn with the piece index, block index, and
target. `BLOCK_REQUEST_TIMEOUT` is 30 s: about 180x the ~164 ms median DHT
latency in e2e logs and 3x the seeder helper's 10 s reply wait, so a slow but
healthy peer is not failed. It equals the pool's 30 s backoff `max_interval`,
so a failed lease retries on the same cadence, and it is 1/10 of the 300 s
`lease_duration`, so the lease never expires mid-fetch. A lost reply fails well
inside the ~325 s e2e poll budget. No per-block retry: the existing piece-level
recovery (lease release, backoff, re-resolve, re-lease) already retries the
piece, and a lost reply is indistinguishable from a dead peer.

`fetch_lease` now drops the block sender once every block is queued, so
`recv_async` returns Disconnected when the buffer drains and each task finishes.
The sender previously stayed alive across `tasks.join_all()`, parking the
remaining tasks on `recv_async` forever, so one failed block fetch could hang
the join on a sibling. The normal case only completed via the timing-dependent
`is_empty` check. The block task's select now also covers the `fetch_block`
await, so cancellation interrupts a hung or slow reply.

`tests::fault::test_block_request_timeout_bounds_lost_reply` reproduces the
hang with a stub routing context whose `app_call` never returns and asserts the
fetch fails within the bound. It is wrapped in a test-level timeout, so
reverting the bound fails the test (Elapsed) instead of hanging the suite.
- Exit cleanly when share startup fails instead of hanging

A transient failure constructing the share announcer left the process
hung. Share::start returned Err, nothing cancelled the token, and the
ctrl-c handler in App::run awaited it forever. The error was never
logged, and dropping the dead-routes channel made the handler warn
"route change consumer task is dead" on every later route change.

Share::start now logs the announcer construction error at error level
and cancels the token before returning Err. App::run clones the token
into run_with_connection and cancels it again when the result is Err,
so the ctrl-c handler unblocks, the connection closes, run() logs the
error and returns, and main prints it before the runtime shuts down.

ShareAnnouncer::new builds its ShareAnnounce behind the existing Retry
backoff with backoff_retry!, so a transient DHT or table error
re-invokes construction instead of ending startup. Permanent errors
propagate immediately, and the attempt is cancel-aware, so a stuck
await cannot hang the task.

The dead-routes handler checks whether the channel's last receiver is
gone before warning. A failed startup drops the receiver before the
announcer task spawns, so the handler logs at debug and stays quiet
instead of burying the startup error behind a dead-consumer warning.
The warn for a consumer that dies while the app runs is unchanged.

The e2e runner captures child stderr next to the stdout log, so the
error path's final diagnostics land in the per-run logs.

Tests:
- test_failed_start_cancels_token_so_exit_path_completes fails on
  revert via its 30s timeout: the handler stand-in never unblocks.
- test_dead_routes_handler_silent_after_failed_start fails on revert
  because the captured log contains the dead-consumer warning.
- test_announce_construction_retries_transient_error fails on revert
  because construction returns the injected transient error instead
  of retrying.
- Stop the throwaway fetcher from leaving a dead notifier

The Fetch arm of Share::start constructed a throwaway fetcher outside the
supervised factory to serve subscribe_fetcher_status. Fetcher::new
subscribes a ShareNotifier to the resolver, and that fetcher dropped at
the end of the arm, taking its receiver with it. The resolver's
HandlerChain kept the sender side, so the next share_changed failed with
"sending on a closed channel" (ERROR in the notifier span, WARN in the
resolver), removed the dead handler, and lost the notification window.

Move the status watch channel into Share::start: send_fetch_progress
watches the shared receiver, and the factory closure holds a sender clone
so the channel survives supervised fetcher restarts. Fetcher::new keeps
its signature by delegating to a new Fetcher::new_with_status that takes
an external sender, so the fault-test and example callers compile
unchanged. No fetcher is constructed outside the factory now, so no
soon-to-drop fetcher subscribes a notifier.

Add test_fetch_start_leaves_no_dead_fetcher_notifier: a fetch-mode
Share::start against a stubbed connection resolves a bootstrap share,
waits for the supervised fetcher's first state line, drives a dead-route
refresh through the resolver's update handler, and asserts the captured
log stays free of closed-channel lines. The resolver's handler chain is
private with no counting hook, so the test asserts the observable
behavior: a dead notifier in the chain manifests exactly as the
closed-channel pair on the next share_changed. To keep that refresh from
being a no-op, the stub returns a distinct header on every read of the
share header, so the refresh's re-read differs from the recorded header
and the refresh imports and notifies instead of early-returning. The
test pins the two startup imports as a baseline and waits for the
refresh's third import, so the wait cannot pass before the driven refresh
runs, and the stub answers the peer-gossip task's app_message so that
task completes its reaction instead of panicking into a supervisor
restart. Verified to fail on a revert that reintroduces a soon-to-drop
fetcher.
- Rewrite comments to describe current state, not sprint history

Per the PR #450 review, comments now describe the code as it is.

Dropped historical-lineage framing ("the way the scripts do", "reproduces
this script's orchestration"), sprint and task references (T1/T9, Mode
A/B1, "the sprint's measurement instrument"), em dashes, and restatements
of what the code already does. The BLOCK_REQUEST_TIMEOUT doc trades the
median-latency and backoff arithmetic for a plain statement that a lost
reply fails within a generous bound. The classify doc drops the numbered
rule enumeration that duplicated the match arms and Outcome docs.

Comment-only; no code or behavior changed. cargo check --workspace
--all-targets and the stigmerge-e2e, stigmerge_peer, and stigmerge test
suites pass.
- Fix nix flake

Update stale pins, use correct toolchain to build, cleanup
- Add a two-stage release pipeline

Stage 1 runs on the operator's Linux box. release.sh preflights the tree,
plan.sh renders the changelog for review, the crates.io adapter publishes
the three crates, and the driver pushes the bump commit and the annotated
crate tags last.

Stage 2 is a tag-triggered GitHub Action. A matrix job with fail-fast false
builds each target natively, and artifacts.sh publishes the artifacts through
the github and docker adapters. The github adapter reads the release body from
CHANGELOG.md, so the action does not install git-cliff.

The changelog rules live in cliff.toml, which routes unconventional commits
into categories. The release scripts and the two stages are documented in
release/README.md.
- Publish crates in dependency order

cargo publish strips the path from each workspace dep and resolves it against
crates.io, so each crate must be published after the crates it depends on. The
old order published stigmerge first, which forced the resolver to match
stigmerge_peer against older published versions whose veilid-core conflicts
with the workspace's 0.6.0.

## [0.3.1] - 2024-06-07

### 🐛 Bug Fixes

- Improve fetch task coordination
- Backoff retry initial reset, seeder reset/reannounce
- Improve progress bars

<!-- generated by git-cliff -->
## [0.3.0] - 2024-05-21

### 🚀 Features

- [**breaking**] Observability with progress watches

### 🐛 Bug Fixes

- *(deps)* Update rust crate tokio-util to v0.7.11
- Indexer race between scanner join and results aggregation
- Fetcher cancellation

<!-- generated by git-cliff -->
## [0.2.0] - 2024-05-03

### 🚀 Features

- Version subcommand

### 🐛 Bug Fixes

- Disable ansi colors in no-ui mode
- Rename subcommands, update readme
- Fetch this file message in tui

### 🚜 Refactor

- [**breaking**] Introduce peer abstraction, goal-seeking behavior

### ⚙️ Miscellaneous Tasks

- Update readme to reflect streamlined development
- Readme typo

<!-- generated by git-cliff -->
## [0.1.11] - 2024-03-31

### 🐛 Bug Fixes

- Reconnect seeder when network lost
- Fallback to data local dir

### ⚙️ Miscellaneous Tasks

- Fix readme badges, link license file

<!-- generated by git-cliff -->
## [0.1.10] - 2024-03-29

### 🐛 Bug Fixes

- Rust docs, veilid upgrade

<!-- generated by git-cliff -->
## [0.1.9] - 2024-03-28

### 🐛 Bug Fixes

- Log scrolling in tui, fetch digest

### ⚙️ Miscellaneous Tasks

- Nix flake build

<!-- generated by git-cliff -->
## [0.1.8] - 2024-03-25

### 🚀 Features

- Terminal ui

<!-- generated by git-cliff -->
## [0.1.7] - 2024-03-12

### 🚀 Features

- Concurrent verification of fetched pieces
- Concurrent verification of fetched pieces

### ⚙️ Miscellaneous Tasks

- Add test workflow

<!-- generated by git-cliff -->
## [0.1.6] - 2024-03-08

### 🐛 Bug Fixes

- Improve indexing performance with sha2 crate

<!-- generated by git-cliff -->
## [0.1.5] - 2024-03-03

### ⚙️ Miscellaneous Tasks

- Only announce top-level crate

<!-- generated by git-cliff -->
## [0.1.4] - 2024-03-03

### ⚙️ Miscellaneous Tasks

- Dockerfile
- Update readme and cargo-dist config

<!-- generated by git-cliff -->
## [0.1.3] - 2024-03-02

### 🚀 Features

- Concurrent fetch, default state dir

### 🐛 Bug Fixes

- Improve index performance
- Default state dirs for cli, inter-crate deps
- Fetcher seek, seeder ignores non-shutdown errors

### ⚙️ Miscellaneous Tasks

- Rustfmt, instrument errors in refresh_header
- Remove unused import

<!-- generated by git-cliff -->
## [0.1.2] - 2024-02-25

### ⚙️ Miscellaneous Tasks

- Attempt to improve tool installation time
- Also improve tools install for release-plz
- Try using matrix.runner to key off of build platform
- Typo in tools script path
- More typos in the build scripts
- Fix tools script in release-plz workflow as well
- More tool fixes
- Isolate temporary downloaded tools files to tempdir

<!-- generated by git-cliff -->
## [0.1.1] - 2024-02-25

### 🚀 Features

- Add fileindex crate

### ⚙️ Miscellaneous Tasks

- Move veilid node to sub-crate
- Reorganize workspace & subcrates.
- Update stigmerge-peer dependency on fileindex
- Top-level bin package depends on 0.1.0
- Add release-plz and git-cliff config
- Add cargo-dist
- Update repository to github
- Regenerate wix file
- Release sub-crates
- Hack to fake out veilid-core build script
- Enable cargo-dist allow-dirty for ci
- Support same env build bypass as veilid-core
- Skipping capnp won't work, let's install it
- Disable windows for now, sudo install capnp
- Fix tool dep installation for linux & macos
- Install tools needs sudo cleanup
- Trying to get macos build to pass
- Fix uname command for macos
- Typo in tools script

### Index

- :from_file test

<!-- generated by git-cliff -->
