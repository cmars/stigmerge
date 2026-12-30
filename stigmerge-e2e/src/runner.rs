//! Orchestration: spawn the stigmerge binary, poll, classify, record.
//!
//! A seeder process announces a share key, the fetcher process fetches it, and
//! the run is classified by the state of the process under test. One record is
//! written per run.

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime},
};

use anyhow::{bail, Context, Result};
use tokio::{process::Command, time::sleep};

use crate::{
    classify::{classify, ClassificationInput, Outcome, ProcessState},
    cpu,
    observe::{self, ProgressTracker},
    provenance::{self, Provenance},
    record::{Evidence, Record, Subject},
};

/// The e2e scenario to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Scenario {
    /// Both roles run the selected binaries: `--seeder-bin` seeds and
    /// `--fetcher-bin` fetches. The two selections are independent.
    SeedFetch,
    /// The seeder role starts from a binary built at `--old-ref` (the
    /// upgrade path: the old version writes the state directory), then the
    /// `--fetcher-bin` binary takes over in place and fetches.
    Upgrade,
    /// The seeder role runs alone for a fixed measurement window:
    /// `--seeder-bin` seeds a file and stays resident for `--idle-secs`,
    /// with no fetcher.
    Idle,
}

impl Scenario {
    /// The scenario name used in record lines.
    pub fn as_str(&self) -> &'static str {
        match self {
            Scenario::SeedFetch => "seed-fetch",
            Scenario::Upgrade => "upgrade",
            Scenario::Idle => "idle",
        }
    }
}

/// The polling schedule: delays of 1, 2, ..., max seconds, for an overall
/// budget of 1+2+...+max seconds (325s at the default of 25).
pub const DEFAULT_MAX_POLL_DELAY: u64 = 25;

/// The default size of the e2e test file: 2 MiB + 1 byte.
pub const DEFAULT_TEST_FILE_LEN: usize = 2_097_153;

/// The default length of the idle scenario's measurement window: 300 seconds.
pub const DEFAULT_IDLE_SECS: u64 = 300;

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
    /// The length of the e2e test file in bytes.
    pub file_len: usize,
    /// The length of the idle scenario's measurement window in seconds.
    pub idle_secs: u64,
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
            // every run.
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
        Scenario::Idle => {
            // The idle scenario spawns only the seeder. The record still
            // carries a fetcher provenance, so identify the configured
            // fetcher binary even though idle never spawns it.
            let binaries = Binaries {
                seeder: provenance::binary_provenance(&config.seeder_bin)?,
                fetcher: provenance::binary_provenance(&config.fetcher_bin)?,
            };
            for run_index in 0..config.runs {
                let record = idle_run(config, run_index, &binaries).await?;
                summary.add(&record, &mut sink)?;
            }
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
        Scenario::Idle => {
            // The idle scenario spawns only the seeder; the fetcher binary
            // never runs.
            check_binary(&config.seeder_bin, "--seeder-bin")?;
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

    /// Cumulative CPU seconds the process has used, read from
    /// /proc/<pid>/stat. Call this before kill_wait: reaping the child
    /// removes its proc entry and the pid from the child handle. `None`
    /// when the child is already reaped or the stat file cannot be read.
    fn cpu_seconds(&self) -> Option<f64> {
        let pid = self.child.id()?;
        cpu::process_cpu_seconds(pid).ok()
    }

    /// Kill the process if it is still alive, then reap it.
    async fn kill_wait(&mut self) {
        if !self.exited {
            let _ = self.child.kill().await;
            let _ = self.child.wait().await;
            self.exited = true;
        }
    }
}

/// The processes spawned by one run, tracked so that every exit path kills
/// and reaps them. Without this, an error after a spawn (a failed fetcher
/// spawn, a poll io error) would orphan a live child that keeps running.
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

/// Spawn a stigmerge process: `--no-ui`, an explicit state dir, stdout captured
/// to a log file, and stderr captured next to it. Capturing stderr keeps the
/// error path's final diagnostics (main prints the failure there) in the
/// per-run logs instead of only the harness console.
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

/// Write the e2e test file: `len` bytes of random data.
fn write_test_file(path: &Path, len: usize) -> Result<()> {
    use std::io::Read;
    let mut urandom =
        std::fs::File::open("/dev/urandom").context("open /dev/urandom for the test file")?;
    let mut buf = vec![0u8; len];
    urandom
        .read_exact(&mut buf)
        .context("read the test file from /dev/urandom")?;
    std::fs::write(path, &buf).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

/// Poll for the seeder's share key on an increasing-delay schedule. Returns
/// the key, or `None` when the seeder never announced one within the budget
/// (including when the seeder process died first).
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
        // rest of the budget.
        if seeder.exited() {
            return Ok(None);
        }
        sleep(Duration::from_secs(delay)).await;
    }
    Ok(None)
}

/// Poll for the fetched file's digest on an increasing-delay schedule. Returns
/// whether the digest matched the expected digest.
///
/// The file hashes only when its mtime is unchanged across two consecutive
/// polls: the writer has been quiescent for at least the poll interval. The
/// block fetcher writes blocks with seek plus write_all, so a high-offset
/// block can extend the file to its final length while lower blocks are
/// still in flight, and later in-place writes do not change the size; a
/// size-stable trigger would hash prematurely. The trigger re-evaluates
/// every tick: a digest mismatch does not disable it, so if writes resume,
/// the next quiescent tick hashes again.
async fn wait_for_digest(
    fetch_dir: &Path,
    expected_digest: &str,
    fetcher: &mut ProcessWatch,
    tracker: &mut ProgressTracker,
    max_poll_delay: u64,
) -> Result<bool> {
    let fetched = fetch_dir.join("testfile");
    // The mtime sampled at the previous poll. The digest hashes when the
    // current sample equals it; a mismatch clears the baseline, so the
    // trigger re-fires only after a fresh quiescent window.
    let mut last_mtime: Option<SystemTime> = None;
    for delay in 1..=max_poll_delay {
        fetcher.poll()?;
        tracker.sample();
        // A dead fetcher cannot converge: stop waiting instead of burning the
        // rest of the budget. One final unconditional hash first: the fetcher
        // could have completed the file just before it exited.
        if fetcher.exited() {
            if let Some(digest) = provenance::sha256_file_opt(&fetched)? {
                if digest == expected_digest {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        let mtime = std::fs::metadata(&fetched)
            .ok()
            .and_then(|meta| meta.modified().ok());
        if mtime.is_some() && mtime == last_mtime {
            if let Some(digest) = provenance::sha256_file_opt(&fetched)? {
                if digest == expected_digest {
                    return Ok(true);
                }
            }
            last_mtime = None;
        } else {
            last_mtime = mtime;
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
    /// Whether a fetched file's digest matched. The seed-fetch and upgrade
    /// scenarios set this from the fetch result; the idle scenario fetches
    /// nothing, so it sets false even when the outcome is Pass.
    digest_match: bool,
    subject: Subject,
    expected_digest: &'a str,
    fetch_digest: Option<String>,
    fetcher_alive: bool,
    seeder_alive: bool,
    seeder_cpu: Option<f64>,
    fetcher_cpu: Option<f64>,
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
                digest_match: self.digest_match,
                expected_digest: self.expected_digest.to_owned(),
                fetch_digest: self.fetch_digest,
                fetcher_alive_at_exit: self.fetcher_alive,
                seeder_alive_at_exit: self.seeder_alive,
                subject: self.subject,
                last_log_line: observe::last_log_line(self.subject_log),
                seeder_cpu_seconds: self.seeder_cpu,
                fetcher_cpu_seconds: self.fetcher_cpu,
            },
        }
    }
}

/// One seed-fetch run: the seeder binary seeds a fresh file, the fetcher
/// binary fetches it, the run is classified by the fetcher's state.
///
/// Every spawned child is killed and reaped on every exit path, so an error
/// after a spawn never orphans a live child (see ChildPool).
async fn seed_fetch_run(config: &Config, run_index: usize, binaries: &Binaries) -> Result<Record> {
    let mut pool = ChildPool::new();
    let result = seed_fetch_run_body(config, run_index, binaries, &mut pool).await;
    // Kill and reap every spawned child on every exit path. Idempotent on the
    // success path, where the body already reaped the children.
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
    write_test_file(&testfile, config.file_len)?;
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
        let seeder_cpu = pool.watch(seeder_idx).cpu_seconds();
        pool.watch(seeder_idx).kill_wait().await;
        return Ok(RunFacts {
            config,
            run_index,
            start,
            binaries,
            outcome,
            digest_match: false,
            subject: Subject::Seeder,
            expected_digest: &expected_digest,
            fetch_digest: None,
            fetcher_alive: false,
            seeder_alive,
            seeder_cpu,
            fetcher_cpu: None,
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
    // Sample CPU before the kills: reaping a child removes its proc entry.
    let seeder_cpu = pool.watch(seeder_idx).cpu_seconds();
    let fetcher_cpu = pool.watch(fetcher_idx).cpu_seconds();

    // Kill the backgrounded processes on exit so a live fetch-mode process
    // never outlives its run.
    pool.watch(seeder_idx).kill_wait().await;
    pool.watch(fetcher_idx).kill_wait().await;

    let fetch_digest = provenance::sha256_file_opt(&fetch_dir.path().join("testfile"))?;
    Ok(RunFacts {
        config,
        run_index,
        start,
        binaries,
        outcome,
        digest_match,
        subject: Subject::Fetcher,
        expected_digest: &expected_digest,
        fetch_digest,
        fetcher_alive,
        seeder_alive,
        seeder_cpu,
        fetcher_cpu,
        subject_log: &fetch_log,
    }
    .record())
}

/// One idle run: the seeder binary seeds a fresh file and stays resident for
/// a fixed measurement window, with no fetcher. The record's seeder CPU
/// seconds cover the whole seeder lifetime, including the seeding phase, so
/// the number is the seeding-plus-idle reference, not an idle-only figure.
///
/// Every spawned child is killed and reaped on every exit path, so an error
/// after a spawn never orphans a live child (see ChildPool).
async fn idle_run(config: &Config, run_index: usize, binaries: &Binaries) -> Result<Record> {
    let mut pool = ChildPool::new();
    let result = idle_run_body(config, run_index, binaries, &mut pool).await;
    // Kill and reap every spawned child on every exit path. Idempotent on the
    // success path, where the body already reaped the child.
    pool.kill_all().await;
    result
}

/// The idle run body; the spawned seeder is tracked in `pool`, which the
/// wrapper kills and reaps on every exit path.
async fn idle_run_body(
    config: &Config,
    run_index: usize,
    binaries: &Binaries,
    pool: &mut ChildPool,
) -> Result<Record> {
    let start = Instant::now();
    let seed_dir = tempfile::TempDir::new().context("create seed temp dir")?;
    let testfile = seed_dir.path().join("testfile");
    write_test_file(&testfile, config.file_len)?;
    // The seeder seeds a real file, so its digest is honest evidence the
    // file exists, even though the idle scenario fetches nothing.
    let expected_digest = provenance::sha256_file(&testfile)?;

    let state_dir = seed_dir.path().join("state");
    let log = log_path_for(run_index, seed_dir.path(), "seed.log");
    let seeder_idx = pool.spawn(
        &config.seeder_bin,
        seed_dir.path(),
        &state_dir,
        &["seed", "testfile"],
        &log,
    )?;
    let mut tracker = ProgressTracker::new(&log, &state_dir);

    // The window is the fixed measurement window: the seeder seeds the file,
    // then stays resident for the rest of idle_secs. Seeding a default-length
    // file converges well inside the window, so the CPU sample at the end
    // covers seeding plus idle steady state. The runner does not subtract
    // seeding CPU; the whole-lifetime number is the fixed reference.
    sleep(Duration::from_secs(config.idle_secs)).await;

    // Sample CPU before any reap: reaping the child removes its proc entry,
    // and tokio clears the child's pid once it has been polled to completion.
    let seeder_cpu = pool.watch(seeder_idx).cpu_seconds();
    pool.watch(seeder_idx).poll()?;
    let seeder_alive = !pool.watch(seeder_idx).exited();
    tracker.sample();
    // The share key at window end is the evidence the share stayed seeded
    // through the window.
    let share_seeded = observe::read_state_file(&state_dir, "share_key").is_some();

    // The idle run passes when the seeder stayed alive and the share stayed
    // seeded through the window. A dead seeder is DeadProcess; a live seeder
    // that never announced a share key never converged, which classify
    // reports by its progress.
    let outcome = if seeder_alive && share_seeded {
        Outcome::Pass
    } else {
        classify(&ClassificationInput {
            digest_match: false,
            fetcher: ProcessState::NotStarted,
            seeder: pool.watch(seeder_idx).state(),
            fetcher_progress: false,
            seeder_progress: tracker
                .progressing(Instant::now(), Duration::from_secs(config.max_poll_delay)),
        })
    };

    pool.watch(seeder_idx).kill_wait().await;

    Ok(RunFacts {
        config,
        run_index,
        start,
        binaries,
        outcome,
        // The idle scenario fetches nothing, so no fetched file matched a
        // digest, even when the outcome is Pass.
        digest_match: false,
        subject: Subject::Seeder,
        expected_digest: &expected_digest,
        fetch_digest: None,
        fetcher_alive: false,
        seeder_alive,
        seeder_cpu,
        fetcher_cpu: None,
        subject_log: &log,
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
/// after a spawn never orphans a live child (see ChildPool).
async fn upgrade_run(
    config: &Config,
    run_index: usize,
    old_binary: &Path,
    binaries: &Binaries,
) -> Result<Record> {
    let mut pool = ChildPool::new();
    let result = upgrade_run_body(config, run_index, old_binary, binaries, &mut pool).await;
    // Kill and reap every spawned child on every exit path. Idempotent on the
    // success path, where the body already reaped the children.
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
    write_test_file(&testfile, config.file_len)?;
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
        let seeder_cpu = pool.watch(old_seeder_idx).cpu_seconds();
        pool.watch(old_seeder_idx).kill_wait().await;
        return Ok(RunFacts {
            config,
            run_index,
            start,
            binaries,
            outcome,
            digest_match: false,
            subject: Subject::Seeder,
            expected_digest: &expected_digest,
            fetch_digest: None,
            fetcher_alive: false,
            seeder_alive,
            seeder_cpu,
            fetcher_cpu: None,
            subject_log: &old_seed_log,
        }
        .record());
    };

    // The old seeder wrote the state directory this run then opens in place:
    // table store migration and node identity load happen in the fetcher
    // binary. Kill the old seeder so the fetch has exactly one seeder. The
    // record's seeder evidence describes the old seeder (its provenance and
    // the seeder_alive_at_exit field), so sample its CPU before the kill and
    // attribute it to seeder_cpu_seconds; the new seeder's CPU is not
    // attributed.
    let seeder_cpu = pool.watch(old_seeder_idx).cpu_seconds();
    pool.watch(old_seeder_idx).kill_wait().await;

    // The fetcher binary re-seeds in place (it stays resident so the fetch
    // has a seeder) and fetches.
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
    // Sample CPU before the kills: reaping a child removes its proc entry.
    let fetcher_cpu = pool.watch(fetcher_idx).cpu_seconds();

    pool.watch(new_seeder_idx).kill_wait().await;
    pool.watch(fetcher_idx).kill_wait().await;

    let fetch_digest = provenance::sha256_file_opt(&fetch_dir.path().join("testfile"))?;
    Ok(RunFacts {
        config,
        run_index,
        start,
        binaries,
        outcome,
        digest_match,
        subject: Subject::Fetcher,
        expected_digest: &expected_digest,
        fetch_digest,
        fetcher_alive,
        seeder_alive: false,
        seeder_cpu,
        fetcher_cpu,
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
    /// release.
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
                seeder_cpu_seconds: Some(0.5),
                fetcher_cpu_seconds: Some(1.25),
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
        // Appending preserves earlier records.
        let mut sink = RecordSink::new(Some(&path)).unwrap();
        sink.write(&sample_record(2)).unwrap();
        drop(sink);
        let contents = std::fs::read_to_string(&path).unwrap();
        assert_eq!(contents.lines().count(), 3);
    }

    #[test]
    fn idle_record_keeps_digest_match_false_on_a_pass_outcome() {
        // The idle scenario passes when the seeder stays alive and seeded,
        // with no fetcher and no fetched file. Its record therefore carries
        // outcome Pass but digest_match false, and the record pipeline must
        // not derive digest_match from the outcome.
        let config = Config {
            scenario: Scenario::Idle,
            seeder_bin: PathBuf::from("bin"),
            fetcher_bin: PathBuf::from("bin"),
            old_ref: String::new(),
            runs: 1,
            max_poll_delay: DEFAULT_MAX_POLL_DELAY,
            file_len: DEFAULT_TEST_FILE_LEN,
            idle_secs: DEFAULT_IDLE_SECS,
            records: None,
        };
        let binaries = Binaries {
            seeder: Provenance {
                path: "bin".to_owned(),
                sha256: "aa".to_owned(),
            },
            fetcher: Provenance {
                path: "bin".to_owned(),
                sha256: "aa".to_owned(),
            },
        };
        let record = RunFacts {
            config: &config,
            run_index: 0,
            start: Instant::now(),
            binaries: &binaries,
            outcome: Outcome::Pass,
            digest_match: false,
            subject: Subject::Seeder,
            expected_digest: "dd",
            fetch_digest: None,
            fetcher_alive: false,
            seeder_alive: true,
            seeder_cpu: Some(1.25),
            fetcher_cpu: None,
            subject_log: Path::new("missing.log"),
        }
        .record();
        assert_eq!(record.scenario, "idle");
        assert_eq!(record.outcome, Outcome::Pass);
        assert!(!record.evidence.digest_match);
        assert!(record.evidence.seeder_alive_at_exit);
        assert!(!record.evidence.fetcher_alive_at_exit);
        assert_eq!(record.evidence.subject, Subject::Seeder);
        assert_eq!(record.evidence.seeder_cpu_seconds, Some(1.25));
        assert_eq!(record.evidence.fetcher_cpu_seconds, None);
        assert_eq!(record.evidence.fetch_digest, None);
    }
}
