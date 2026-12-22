//! Orchestration: spawn the stigmerge binary, poll, classify, record.
//!
//! The runner reproduces the orchestration of `scripts/e2e_seed_fetch.sh` and
//! `scripts/e2e_upgrade.sh`: a seeder process announces a share key, the
//! fetcher process fetches it, and the run is classified by the state of the
//! process that was supposed to produce convergence. One record is written per
//! run so the before/after comparison is mechanical.

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use tokio::{process::Command, time::sleep};

use crate::{
    classify::{classify, ClassificationInput, Outcome, ProcessState},
    observe::{self, ProgressTracker},
    provenance::{self, Provenance},
    record::{Evidence, Record, Subject},
};

/// The e2e scenario to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Scenario {
    /// Both roles run the selected binaries: `--seeder-bin` seeds and
    /// `--fetcher-bin` fetches. The two selections are independent, which is
    /// what the controlled experiment varies.
    SeedFetch,
    /// The seeder role starts from a binary built at `--old-ref` (the
    /// upgrade path: the old version writes the state directory), then the
    /// `--fetcher-bin` binary takes over in place and fetches.
    Upgrade,
}

impl Scenario {
    /// The scenario name used in record lines.
    pub fn as_str(&self) -> &'static str {
        match self {
            Scenario::SeedFetch => "seed-fetch",
            Scenario::Upgrade => "upgrade",
        }
    }
}

/// The scripts' polling schedule: delays of 1, 2, ..., max seconds, for an
/// overall budget of 1+2+...+max seconds (325s at the default of 25).
pub const DEFAULT_MAX_POLL_DELAY: u64 = 25;

/// The size of the e2e test file: 2 MiB + 1 byte, as the scripts use.
const TEST_FILE_LEN: usize = 2_097_153;

/// The runner's configuration for one batch of runs.
#[derive(Debug, Clone)]
pub struct Config {
    /// Which scenario to run.
    pub scenario: Scenario,
    /// The seeder binary (seed-fetch scenario).
    pub seeder_bin: PathBuf,
    /// The fetcher binary.
    pub fetcher_bin: PathBuf,
    /// The git ref the upgrade scenario builds its old seeder binary from.
    pub old_ref: String,
    /// How many runs to perform.
    pub runs: usize,
    /// The largest poll delay in seconds; delays ramp 1..=this value.
    pub max_poll_delay: u64,
    /// Where records are appended; `None` writes them to stdout.
    pub records: Option<PathBuf>,
}

/// The batch result: how many runs passed.
#[derive(Debug, Clone, Copy)]
pub struct Summary {
    /// The number of runs performed.
    pub runs: usize,
    /// The number of runs that passed.
    pub passed: usize,
}

impl Summary {
    fn new(runs: usize) -> Self {
        Self { runs, passed: 0 }
    }

    /// The number of runs that did not pass.
    pub fn failed(&self) -> usize {
        self.runs - self.passed
    }
}

/// The binaries whose provenance goes in the record, computed once per batch.
struct Binaries {
    seeder: Provenance,
    fetcher: Provenance,
}

/// The opt-in per-run log directory: when `STIGMERGE_E2E_LOG_DIR` is set to
/// a non-empty value, per-run process logs go there (named with the run
/// index, so runs in one batch do not clobber each other) instead of the
/// per-run temp dirs that are deleted when the runner exits. Unset or empty
/// leaves the default behavior unchanged.
fn run_log_dir() -> Option<PathBuf> {
    match std::env::var("STIGMERGE_E2E_LOG_DIR") {
        Ok(dir) if !dir.is_empty() => Some(PathBuf::from(dir)),
        _ => None,
    }
}

/// The log file path for one process log: under the run's temp dir by
/// default, or under `STIGMERGE_E2E_LOG_DIR` (named `run<index>-<name>`) when
/// the override is active.
fn log_path_for(run_index: usize, temp_dir: &Path, name: &str) -> PathBuf {
    run_log_dir().map_or_else(
        || temp_dir.join(name),
        |dir| dir.join(format!("run{run_index}-{name}")),
    )
}

/// Run the configured batch of runs, writing one record per run.
///
/// Returns the batch summary. Setup failures (missing binaries, a bad
/// `--old-ref`, an unwritable records file) are errors; individual run
/// failures are recorded and counted, not fatal.
pub async fn run(config: &Config) -> Result<Summary> {
    validate_config(config)?;
    if let Some(dir) = run_log_dir() {
        std::fs::create_dir_all(&dir)
            .with_context(|| format!("create log override directory {}", dir.display()))?;
    }
    let mut summary = Summary::new(config.runs);
    let mut sink = RecordSink::new(config.records.as_deref())?;

    match config.scenario {
        Scenario::SeedFetch => {
            let binaries = Binaries {
                seeder: provenance::binary_provenance(&config.seeder_bin)?,
                fetcher: provenance::binary_provenance(&config.fetcher_bin)?,
            };
            for run_index in 0..config.runs {
                let record = seed_fetch_run(config, run_index, &binaries).await?;
                summary.add(&record, &mut sink)?;
            }
        }
        Scenario::Upgrade => {
            // The old seeder binary is built once per batch and reused by
            // every run, like the upgrade script.
            let old_build = OldBuild::new(&config.old_ref)?;
            let binaries = Binaries {
                seeder: provenance::binary_provenance(&old_build.binary)?,
                fetcher: provenance::binary_provenance(&config.fetcher_bin)?,
            };
            let outcome = async {
                for run_index in 0..config.runs {
                    let record =
                        upgrade_run(config, run_index, &old_build.binary, &binaries).await?;
                    summary.add(&record, &mut sink)?;
                }
                Ok::<(), anyhow::Error>(())
            }
            .await;
            old_build.cleanup();
            outcome?;
        }
    }
    Ok(summary)
}

impl Summary {
    fn add(&mut self, record: &Record, sink: &mut RecordSink) -> Result<()> {
        sink.write(record)?;
        if record.outcome == Outcome::Pass {
            self.passed += 1;
        }
        Ok(())
    }
}

fn validate_config(config: &Config) -> Result<()> {
    if config.runs == 0 {
        bail!("--runs must be at least 1");
    }
    match config.scenario {
        Scenario::SeedFetch => {
            check_binary(&config.seeder_bin, "--seeder-bin")?;
            check_binary(&config.fetcher_bin, "--fetcher-bin")?;
        }
        Scenario::Upgrade => {
            check_binary(&config.fetcher_bin, "--fetcher-bin")?;
        }
    }
    Ok(())
}

fn check_binary(path: &Path, flag: &str) -> Result<()> {
    if !path.is_file() {
        bail!(
            "{} not found at {}; run cargo build from the workspace root or pass {flag}",
            path.display(),
            flag
        );
    }
    Ok(())
}

/// Where records are written: appended to a file, or stdout.
struct RecordSink {
    file: Option<std::fs::File>,
}

impl RecordSink {
    fn new(path: Option<&Path>) -> Result<Self> {
        match path {
            Some(path) => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)
                        .with_context(|| format!("create record directory {}", parent.display()))?;
                }
                let file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                    .with_context(|| format!("open records file {}", path.display()))?;
                Ok(Self { file: Some(file) })
            }
            None => Ok(Self { file: None }),
        }
    }

    fn write(&mut self, record: &Record) -> Result<()> {
        let line = record.to_json_line();
        match &mut self.file {
            Some(file) => {
                use std::io::Write;
                writeln!(file, "{line}")?;
                file.flush()?;
            }
            None => println!("{line}"),
        }
        Ok(())
    }
}

/// A spawned stigmerge process with its observed lifecycle state.
struct ProcessWatch {
    child: tokio::process::Child,
    exited: bool,
}

impl ProcessWatch {
    fn new(child: tokio::process::Child) -> Self {
        Self {
            child,
            exited: false,
        }
    }

    /// Poll the process, recording the exit once observed.
    fn poll(&mut self) -> Result<()> {
        if !self.exited
            && self
                .child
                .try_wait()
                .context("wait on stigmerge process")?
                .is_some()
        {
            self.exited = true;
        }
        Ok(())
    }

    fn state(&self) -> ProcessState {
        if self.exited {
            ProcessState::Exited
        } else {
            ProcessState::Alive
        }
    }

    fn exited(&self) -> bool {
        self.exited
    }

    /// Kill the process if it is still alive, then reap it. The scripts'
    /// EXIT trap kills the backgrounded processes the same way.
    async fn kill_wait(&mut self) {
        if !self.exited {
            let _ = self.child.kill().await;
            let _ = self.child.wait().await;
            self.exited = true;
        }
    }
}

/// The processes spawned by one run, tracked so that every exit path kills
/// and reaps them — the runner's equivalent of the e2e scripts' EXIT trap.
/// Without this, an error after a spawn (a failed fetcher spawn, a poll io
/// error) would orphan a live child that keeps running and perturbs the
/// live-network stall-rate measurement.
struct ChildPool {
    children: Vec<ProcessWatch>,
}

impl ChildPool {
    fn new() -> Self {
        Self {
            children: Vec::new(),
        }
    }

    /// Spawn a stigmerge process and track it for cleanup; returns the
    /// process's index in the pool.
    fn spawn(
        &mut self,
        bin: &Path,
        cwd: &Path,
        state_dir: &Path,
        subcommand: &[&str],
        log_path: &Path,
    ) -> Result<usize> {
        self.children
            .push(spawn_stigmerge(bin, cwd, state_dir, subcommand, log_path)?);
        Ok(self.children.len() - 1)
    }

    /// Mutable access to the spawned process at `index`, for polling, state
    /// reads, and the semantic kills the scenarios perform mid-run.
    fn watch(&mut self, index: usize) -> &mut ProcessWatch {
        &mut self.children[index]
    }

    /// Kill and reap every tracked child. Idempotent: children already
    /// reaped are skipped, so the success path's kills make this a no-op.
    async fn kill_all(&mut self) {
        for child in &mut self.children {
            child.kill_wait().await;
        }
    }
}

/// Spawn a stigmerge process the way the scripts do: `--no-ui`, an explicit
/// state dir, stdout captured to a log file, and stderr captured next to it.
/// Capturing stderr keeps the error path's final diagnostics — main prints the
/// failure there — in the per-run logs instead of only the harness console.
fn spawn_stigmerge(
    bin: &Path,
    cwd: &Path,
    state_dir: &Path,
    subcommand: &[&str],
    log_path: &Path,
) -> Result<ProcessWatch> {
    let log = std::fs::File::create(log_path)
        .with_context(|| format!("create log {}", log_path.display()))?;
    let stderr_path = log_path.with_extension("stderr.log");
    let stderr = std::fs::File::create(&stderr_path)
        .with_context(|| format!("create log {}", stderr_path.display()))?;
    // The child chdirs to `cwd` before exec, so a relative program path
    // would resolve against the child's directory; make it absolute first.
    let absolute_bin = std::path::absolute(bin)
        .with_context(|| format!("resolve binary path {}", bin.display()))?;
    let child = Command::new(absolute_bin)
        .arg("--no-ui")
        .arg("--state-dir")
        .arg(state_dir)
        .args(subcommand)
        .current_dir(cwd)
        .stdout(std::process::Stdio::from(log))
        .stderr(std::process::Stdio::from(stderr))
        .spawn()
        .with_context(|| format!("spawn {}", bin.display()))?;
    Ok(ProcessWatch::new(child))
}

/// Write the e2e test file: 2 MiB + 1 byte of random data, as the scripts do.
fn write_test_file(path: &Path) -> Result<()> {
    use std::io::Read;
    let mut urandom =
        std::fs::File::open("/dev/urandom").context("open /dev/urandom for the test file")?;
    let mut buf = vec![0u8; TEST_FILE_LEN];
    urandom
        .read_exact(&mut buf)
        .context("read the test file from /dev/urandom")?;
    std::fs::write(path, &buf).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

/// Poll for the seeder's share key with the scripts' increasing-delay
/// schedule. Returns the key, or `None` when the seeder never announced one
/// within the budget (including when the seeder process died first).
async fn wait_for_seed_key(
    state_dir: &Path,
    seeder: &mut ProcessWatch,
    tracker: &mut ProgressTracker,
    max_poll_delay: u64,
) -> Result<Option<String>> {
    for delay in 1..=max_poll_delay {
        seeder.poll()?;
        tracker.sample();
        if let Some(key) = observe::read_state_file(state_dir, "share_key") {
            return Ok(Some(key));
        }
        // A dead seeder cannot announce: stop waiting instead of burning the
        // rest of the budget, like a script that would fail fast under set -e.
        if seeder.exited() {
            return Ok(None);
        }
        sleep(Duration::from_secs(delay)).await;
    }
    Ok(None)
}

/// Poll for the fetched file's digest with the scripts' increasing-delay
/// schedule. Returns whether the digest matched the expected digest.
async fn wait_for_digest(
    fetch_dir: &Path,
    expected_digest: &str,
    fetcher: &mut ProcessWatch,
    tracker: &mut ProgressTracker,
    max_poll_delay: u64,
) -> Result<bool> {
    let fetched = fetch_dir.join("testfile");
    for delay in 1..=max_poll_delay {
        fetcher.poll()?;
        tracker.sample();
        if let Some(digest) = provenance::sha256_file_opt(&fetched)? {
            if digest == expected_digest {
                return Ok(true);
            }
        }
        // A dead fetcher cannot converge: stop waiting instead of burning the
        // rest of the budget.
        if fetcher.exited() {
            return Ok(false);
        }
        sleep(Duration::from_secs(delay)).await;
    }
    Ok(false)
}

/// The per-run inputs a record is assembled from.
struct RunFacts<'a> {
    config: &'a Config,
    run_index: usize,
    start: Instant,
    binaries: &'a Binaries,
    outcome: Outcome,
    subject: Subject,
    expected_digest: &'a str,
    fetch_digest: Option<String>,
    fetcher_alive: bool,
    seeder_alive: bool,
    subject_log: &'a Path,
}

impl RunFacts<'_> {
    fn record(self) -> Record {
        Record {
            scenario: self.config.scenario.as_str().to_owned(),
            run_index: self.run_index,
            seeder_provenance: self.binaries.seeder.clone(),
            fetcher_provenance: self.binaries.fetcher.clone(),
            outcome: self.outcome,
            duration_ms: self.start.elapsed().as_millis(),
            evidence: Evidence {
                digest_match: self.outcome == Outcome::Pass,
                expected_digest: self.expected_digest.to_owned(),
                fetch_digest: self.fetch_digest,
                fetcher_alive_at_exit: self.fetcher_alive,
                seeder_alive_at_exit: self.seeder_alive,
                subject: self.subject,
                last_log_line: observe::last_log_line(self.subject_log),
            },
        }
    }
}

/// One seed-fetch run: the seeder binary seeds a fresh file, the fetcher
/// binary fetches it, the run is classified by the fetcher's state.
///
/// Every spawned child is killed and reaped on every exit path, so an error
/// after a spawn never orphans a live child that would perturb the
/// live-network stall-rate measurement (see ChildPool).
async fn seed_fetch_run(config: &Config, run_index: usize, binaries: &Binaries) -> Result<Record> {
    let mut pool = ChildPool::new();
    let result = seed_fetch_run_body(config, run_index, binaries, &mut pool).await;
    // Kill and reap every spawned child on every exit path, like the old
    // scripts' EXIT trap. Idempotent on the success path, where the body
    // already reaped the children.
    pool.kill_all().await;
    result
}

/// The seed-fetch run body; every spawned child is tracked in `pool`, which
/// the wrapper kills and reaps on every exit path.
async fn seed_fetch_run_body(
    config: &Config,
    run_index: usize,
    binaries: &Binaries,
    pool: &mut ChildPool,
) -> Result<Record> {
    let start = Instant::now();
    let seed_dir = tempfile::TempDir::new().context("create seed temp dir")?;
    let fetch_dir = tempfile::TempDir::new().context("create fetch temp dir")?;
    let testfile = seed_dir.path().join("testfile");
    write_test_file(&testfile)?;
    let expected_digest = provenance::sha256_file(&testfile)?;

    let seed_state_dir = seed_dir.path().join("state");
    let seed_log = log_path_for(run_index, seed_dir.path(), "seed.log");
    let seeder_idx = pool.spawn(
        &config.seeder_bin,
        seed_dir.path(),
        &seed_state_dir,
        &["seed", "testfile"],
        &seed_log,
    )?;
    let mut seeder_tracker = ProgressTracker::new(&seed_log, &seed_state_dir);

    let seed_key = wait_for_seed_key(
        &seed_state_dir,
        pool.watch(seeder_idx),
        &mut seeder_tracker,
        config.max_poll_delay,
    )
    .await?;
    let Some(seed_key) = seed_key else {
        // Seed-stage failure: the seeder never produced a share key. The
        // seeder is the classification subject.
        let outcome = classify(&ClassificationInput {
            digest_match: false,
            fetcher: ProcessState::NotStarted,
            seeder: pool.watch(seeder_idx).state(),
            fetcher_progress: false,
            seeder_progress: seeder_tracker
                .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
        });
        let seeder_alive = !pool.watch(seeder_idx).exited();
        pool.watch(seeder_idx).kill_wait().await;
        return Ok(RunFacts {
            config,
            run_index,
            start,
            binaries,
            outcome,
            subject: Subject::Seeder,
            expected_digest: &expected_digest,
            fetch_digest: None,
            fetcher_alive: false,
            seeder_alive,
            subject_log: &seed_log,
        }
        .record());
    };

    let fetch_state_dir = fetch_dir.path().join("state");
    let fetch_log = log_path_for(run_index, fetch_dir.path(), "fetch.log");
    let fetcher_idx = pool.spawn(
        &config.fetcher_bin,
        fetch_dir.path(),
        &fetch_state_dir,
        &["fetch", &seed_key],
        &fetch_log,
    )?;
    let mut fetcher_tracker = ProgressTracker::new(&fetch_log, &fetch_state_dir);

    let digest_match = wait_for_digest(
        fetch_dir.path(),
        &expected_digest,
        pool.watch(fetcher_idx),
        &mut fetcher_tracker,
        config.max_poll_delay,
    )
    .await?;
    let outcome = classify(&ClassificationInput {
        digest_match,
        fetcher: pool.watch(fetcher_idx).state(),
        seeder: pool.watch(seeder_idx).state(),
        fetcher_progress: fetcher_tracker
            .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
        seeder_progress: seeder_tracker
            .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
    });

    // Process liveness at classification time is the "process liveness at
    // exit" evidence; capture it before killing.
    let fetcher_alive = !pool.watch(fetcher_idx).exited();
    let seeder_alive = !pool.watch(seeder_idx).exited();

    // The scripts' trap kills the backgrounded processes on exit; do the same
    // so a live fetch-mode process never outlives its run.
    pool.watch(seeder_idx).kill_wait().await;
    pool.watch(fetcher_idx).kill_wait().await;

    let fetch_digest = provenance::sha256_file_opt(&fetch_dir.path().join("testfile"))?;
    Ok(RunFacts {
        config,
        run_index,
        start,
        binaries,
        outcome,
        subject: Subject::Fetcher,
        expected_digest: &expected_digest,
        fetch_digest,
        fetcher_alive,
        seeder_alive,
        subject_log: &fetch_log,
    }
    .record())
}

/// One upgrade run: the old binary (built at `--old-ref`) seeds a fresh state
/// directory and is killed, then the fetcher binary opens that state directory
/// in place, seeds, and serves, and fetches.
///
/// The record's seeder liveness evidence is false by construction in this
/// scenario: the old seeder is killed by design before the fetch phase.
///
/// Every spawned child is killed and reaped on every exit path, so an error
/// after a spawn never orphans a live child that would perturb the
/// live-network stall-rate measurement (see ChildPool).
async fn upgrade_run(
    config: &Config,
    run_index: usize,
    old_binary: &Path,
    binaries: &Binaries,
) -> Result<Record> {
    let mut pool = ChildPool::new();
    let result = upgrade_run_body(config, run_index, old_binary, binaries, &mut pool).await;
    // Kill and reap every spawned child on every exit path, like the old
    // scripts' EXIT trap. Idempotent on the success path, where the body
    // already reaped the children.
    pool.kill_all().await;
    result
}

/// The upgrade run body; every spawned child is tracked in `pool`, which
/// the wrapper kills and reaps on every exit path.
async fn upgrade_run_body(
    config: &Config,
    run_index: usize,
    old_binary: &Path,
    binaries: &Binaries,
    pool: &mut ChildPool,
) -> Result<Record> {
    let start = Instant::now();
    let seed_dir = tempfile::TempDir::new().context("create seed temp dir")?;
    let fetch_dir = tempfile::TempDir::new().context("create fetch temp dir")?;
    let testfile = seed_dir.path().join("testfile");
    write_test_file(&testfile)?;
    let expected_digest = provenance::sha256_file(&testfile)?;

    let seed_state_dir = seed_dir.path().join("state");
    let old_seed_log = log_path_for(run_index, seed_dir.path(), "old_seed.log");
    let old_seeder_idx = pool.spawn(
        old_binary,
        seed_dir.path(),
        &seed_state_dir,
        &["seed", "testfile"],
        &old_seed_log,
    )?;
    let mut old_tracker = ProgressTracker::new(&old_seed_log, &seed_state_dir);

    let seed_key = wait_for_seed_key(
        &seed_state_dir,
        pool.watch(old_seeder_idx),
        &mut old_tracker,
        config.max_poll_delay,
    )
    .await?;
    let Some(seed_key) = seed_key else {
        // Seed-stage failure: the old seeder never produced a share key.
        let outcome = classify(&ClassificationInput {
            digest_match: false,
            fetcher: ProcessState::NotStarted,
            seeder: pool.watch(old_seeder_idx).state(),
            fetcher_progress: false,
            seeder_progress: old_tracker
                .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
        });
        let seeder_alive = !pool.watch(old_seeder_idx).exited();
        pool.watch(old_seeder_idx).kill_wait().await;
        return Ok(RunFacts {
            config,
            run_index,
            start,
            binaries,
            outcome,
            subject: Subject::Seeder,
            expected_digest: &expected_digest,
            fetch_digest: None,
            fetcher_alive: false,
            seeder_alive,
            subject_log: &old_seed_log,
        }
        .record());
    };

    // The old seeder wrote the state directory this run then opens in place:
    // table store migration and node identity load happen in the fetcher
    // binary. Kill the old seeder so the fetch has exactly one seeder.
    pool.watch(old_seeder_idx).kill_wait().await;

    // The fetcher binary re-seeds in place (it stays resident so the fetch
    // has a seeder) and fetches, like the upgrade script's new binary.
    let new_seed_log = log_path_for(run_index, seed_dir.path(), "new_seed.log");
    let new_seeder_idx = pool.spawn(
        &config.fetcher_bin,
        seed_dir.path(),
        &seed_state_dir,
        &["seed", "testfile"],
        &new_seed_log,
    )?;
    let fetch_state_dir = fetch_dir.path().join("state");
    let fetch_log = log_path_for(run_index, fetch_dir.path(), "fetch.log");
    let fetcher_idx = pool.spawn(
        &config.fetcher_bin,
        fetch_dir.path(),
        &fetch_state_dir,
        &["fetch", &seed_key],
        &fetch_log,
    )?;
    let mut fetcher_tracker = ProgressTracker::new(&fetch_log, &fetch_state_dir);

    let digest_match = wait_for_digest(
        fetch_dir.path(),
        &expected_digest,
        pool.watch(fetcher_idx),
        &mut fetcher_tracker,
        config.max_poll_delay,
    )
    .await?;
    let outcome = classify(&ClassificationInput {
        digest_match,
        fetcher: pool.watch(fetcher_idx).state(),
        seeder: ProcessState::Exited,
        fetcher_progress: fetcher_tracker
            .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
        seeder_progress: old_tracker
            .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
    });

    // The old seeder is dead by design (killed above), so the seeder liveness
    // evidence is false; the fetcher's liveness is captured before the kill.
    let fetcher_alive = !pool.watch(fetcher_idx).exited();

    pool.watch(new_seeder_idx).kill_wait().await;
    pool.watch(fetcher_idx).kill_wait().await;

    let fetch_digest = provenance::sha256_file_opt(&fetch_dir.path().join("testfile"))?;
    Ok(RunFacts {
        config,
        run_index,
        start,
        binaries,
        outcome,
        subject: Subject::Fetcher,
        expected_digest: &expected_digest,
        fetch_digest,
        fetcher_alive,
        seeder_alive: false,
        subject_log: &fetch_log,
    }
    .record())
}

/// The old seeder binary built from a git ref, for the upgrade scenario.
struct OldBuild {
    /// The worktree directory holding the old checkout; removed on cleanup.
    _worktree_parent: tempfile::TempDir,
    /// Path to the worktree's checkout, where the old binary was built.
    worktree: PathBuf,
    /// The built old binary.
    binary: PathBuf,
}

impl OldBuild {
    /// Build the binary at `old_ref` in a detached git worktree with its own
    /// lockfile, so the state directory starts out written by the previous
    /// release, exactly like `scripts/e2e_upgrade.sh`.
    fn new(old_ref: &str) -> Result<Self> {
        let worktree_parent = tempfile::TempDir::new().context("create worktree temp dir")?;
        let worktree = worktree_parent.path().join("repo");
        let status = std::process::Command::new("git")
            .args(["worktree", "add", "--detach"])
            .arg(&worktree)
            .arg(old_ref)
            .status()
            .context("run git worktree add")?;
        if !status.success() {
            bail!(
                "git worktree add --detach {} {} failed",
                worktree.display(),
                old_ref
            );
        }
        let binary = worktree.join("target/debug/stigmerge");
        let status = std::process::Command::new("cargo")
            .arg("build")
            .current_dir(&worktree)
            .status()
            .context("run cargo build for the old binary")?;
        if !status.success() {
            bail!("cargo build of the old binary at {} failed", old_ref);
        }
        if !binary.is_file() {
            bail!("old binary not found at {}", binary.display());
        }
        Ok(Self {
            _worktree_parent: worktree_parent,
            worktree,
            binary,
        })
    }

    /// Remove the worktree, best-effort: a stale worktree registration is
    /// pruned so the repo stays usable.
    fn cleanup(&self) {
        let status = std::process::Command::new("git")
            .args(["worktree", "remove", "--force"])
            .arg(&self.worktree)
            .status();
        match status {
            Ok(status) if status.success() => {}
            _ => {
                let _ = std::process::Command::new("git")
                    .arg("worktree")
                    .arg("prune")
                    .status();
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record(run_index: usize) -> Record {
        Record {
            scenario: "seed-fetch".to_owned(),
            run_index,
            seeder_provenance: Provenance {
                path: "bin".to_owned(),
                sha256: "aa".to_owned(),
            },
            fetcher_provenance: Provenance {
                path: "bin".to_owned(),
                sha256: "aa".to_owned(),
            },
            outcome: Outcome::Pass,
            duration_ms: 1,
            evidence: Evidence {
                digest_match: true,
                expected_digest: "dd".to_owned(),
                fetch_digest: Some("dd".to_owned()),
                fetcher_alive_at_exit: false,
                seeder_alive_at_exit: false,
                subject: Subject::Fetcher,
                last_log_line: Some("last".to_owned()),
            },
        }
    }

    #[test]
    fn record_sink_appends_one_line_per_record() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("records.jsonl");
        let mut sink = RecordSink::new(Some(&path)).unwrap();
        sink.write(&sample_record(0)).unwrap();
        sink.write(&sample_record(1)).unwrap();
        drop(sink);
        let contents = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = contents.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("\"run_index\":0"));
        assert!(lines[1].contains("\"run_index\":1"));
        // Appending preserves earlier records, like the measurement batches need.
        let mut sink = RecordSink::new(Some(&path)).unwrap();
        sink.write(&sample_record(2)).unwrap();
        drop(sink);
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents.lines().count(), 3);
    }
}
