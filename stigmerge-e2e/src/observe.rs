//! Observation of the stigmerge app's liveness signals.
//!
//! App liveness, per the sprint plan, is read from the state files the app
//! writes (`share_key`, `index_digest` in its state dir) and from log
//! advancement. A live fetch-mode process after completion is normal, not a
//! failure: these signals only feed the stall/hang classification, never the
//! pass verdict.

use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

/// The state files the app writes to expose share info to other processes.
const STATE_FILES: [&str; 2] = ["share_key", "index_digest"];

/// Read a state file from a stigmerge state dir, returning its trimmed
/// contents when the file exists and is non-empty.
///
/// The e2e scripts treat an empty `share_key` file as "not yet announced"
/// (`[ -n "${seed_key}" ]`), so an empty file reads as absent here too.
pub fn read_state_file(state_dir: &Path, name: &str) -> Option<String> {
    let contents = std::fs::read_to_string(state_dir.join(name)).ok()?;
    let trimmed = contents.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

/// The names of the app's state files that exist and are non-empty in
/// `state_dir`.
pub fn state_file_names(state_dir: &Path) -> Vec<String> {
    STATE_FILES
        .iter()
        .filter(|name| read_state_file(state_dir, name).is_some())
        .map(|name| (*name).to_owned())
        .collect()
}

/// The byte length of a log file, or 0 when it does not exist yet.
pub fn log_len(log_path: &Path) -> u64 {
    std::fs::metadata(log_path).map(|m| m.len()).unwrap_or(0)
}

/// The last non-empty line of a log file, or `None` when the file is missing
/// or empty.
///
/// Only the tail is read: debug logs from a full run can be large, and the
/// evidence record needs the last line, not the whole file.
pub fn last_log_line(log_path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(log_path).ok()?;
    use std::io::Seek;
    let len = file.metadata().ok()?.len();
    const TAIL: u64 = 16 * 1024;
    let start = len.saturating_sub(TAIL);
    use std::io::SeekFrom;
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    use std::io::Read;
    file.read_to_end(&mut buf).ok()?;
    // When the tail starts mid-line, drop the first (partial) line.
    let text = String::from_utf8_lossy(&buf);
    let mut lines = text.lines();
    if start > 0 {
        let _ = lines.next();
    }
    let mut last: Option<String> = None;
    for line in lines {
        if !line.trim().is_empty() {
            last = Some(line.to_owned());
        }
    }
    last
}

/// Whether app progress observed at `last_progress` still counts as recent at
/// `now`: progress within `threshold` means the app is working, silence longer
/// than `threshold` means it has stopped.
pub fn progress_is_recent(
    last_progress: Option<Instant>,
    now: Instant,
    threshold: Duration,
) -> bool {
    match last_progress {
        None => false,
        Some(last) => now.saturating_duration_since(last) < threshold,
    }
}

/// Tracks whether a spawned process's app is progressing, by sampling its log
/// file length and its state files once per poll iteration.
pub struct ProgressTracker {
    log_path: PathBuf,
    state_dir: PathBuf,
    last_log_len: u64,
    seen_state_files: HashSet<String>,
    last_progress: Option<Instant>,
}

impl ProgressTracker {
    pub fn new(log_path: impl Into<PathBuf>, state_dir: impl Into<PathBuf>) -> Self {
        let log_path = log_path.into();
        let state_dir = state_dir.into();
        Self {
            last_log_len: log_len(&log_path),
            seen_state_files: state_file_names(&state_dir).into_iter().collect(),
            log_path,
            state_dir,
            last_progress: None,
        }
    }

    /// Sample the log and state files; returns whether progress was observed
    /// at this sample.
    pub fn sample(&mut self) -> bool {
        let mut progressed = false;
        let len = log_len(&self.log_path);
        if len > self.last_log_len {
            self.last_log_len = len;
            progressed = true;
        }
        for name in state_file_names(&self.state_dir) {
            if self.seen_state_files.insert(name) {
                progressed = true;
            }
        }
        if progressed {
            self.last_progress = Some(Instant::now());
        }
        progressed
    }

    /// Whether the app has shown progress recently: progress observed within
    /// `threshold` of `now` counts as working, silence longer than that means
    /// the app has stopped.
    pub fn progressing(&self, now: Instant, threshold: Duration) -> bool {
        progress_is_recent(self.last_progress, now, threshold)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_state_file_returns_trimmed_contents() {
        let dir = tempfile::TempDir::new().unwrap();
        assert_eq!(read_state_file(dir.path(), "share_key"), None);
        std::fs::write(dir.path().join("share_key"), "key123\n").unwrap();
        assert_eq!(
            read_state_file(dir.path(), "share_key").as_deref(),
            Some("key123")
        );
        // An empty state file reads as absent, like the scripts' `[ -n ]` check.
        std::fs::write(dir.path().join("share_key"), "").unwrap();
        assert_eq!(read_state_file(dir.path(), "share_key"), None);
    }

    #[test]
    fn state_file_names_lists_nonempty_state_files() {
        let dir = tempfile::TempDir::new().unwrap();
        assert!(state_file_names(dir.path()).is_empty());
        std::fs::write(dir.path().join("share_key"), "key").unwrap();
        std::fs::write(dir.path().join("index_digest"), "").unwrap();
        assert_eq!(state_file_names(dir.path()), vec!["share_key".to_owned()]);
        std::fs::write(dir.path().join("index_digest"), "digest").unwrap();
        let mut names = state_file_names(dir.path());
        names.sort();
        assert_eq!(
            names,
            vec!["index_digest".to_owned(), "share_key".to_owned()]
        );
    }

    #[test]
    fn log_len_tracks_the_log_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let log = dir.path().join("run.log");
        assert_eq!(log_len(&log), 0);
        std::fs::write(&log, "hello").unwrap();
        assert_eq!(log_len(&log), 5);
        std::fs::write(&log, "hello world").unwrap();
        assert_eq!(log_len(&log), 11);
    }

    #[test]
    fn last_log_line_returns_the_last_nonempty_line() {
        let dir = tempfile::TempDir::new().unwrap();
        let log = dir.path().join("run.log");
        assert_eq!(last_log_line(&log), None);
        std::fs::write(&log, "").unwrap();
        assert_eq!(last_log_line(&log), None);
        std::fs::write(&log, "line one\nline two\n").unwrap();
        assert_eq!(last_log_line(&log).as_deref(), Some("line two"));
        // Trailing blank lines do not become the evidence line.
        std::fs::write(&log, "line one\n\n\n").unwrap();
        assert_eq!(last_log_line(&log).as_deref(), Some("line one"));
        // No trailing newline still yields the last line.
        std::fs::write(&log, "line one\nline two").unwrap();
        assert_eq!(last_log_line(&log).as_deref(), Some("line two"));
    }

    #[test]
    fn last_log_line_reads_only_the_tail_of_large_logs() {
        let dir = tempfile::TempDir::new().unwrap();
        let log = dir.path().join("run.log");
        // A line larger than the tail window: the partial first line is
        // dropped, and the last complete line is returned.
        let big = "x".repeat(32 * 1024);
        std::fs::write(&log, format!("{big}\nlast line\n")).unwrap();
        assert_eq!(last_log_line(&log).as_deref(), Some("last line"));
    }

    #[test]
    fn progress_is_recent_uses_the_threshold() {
        let now = Instant::now();
        assert!(!progress_is_recent(None, now, Duration::from_secs(30)));
        assert!(progress_is_recent(Some(now), now, Duration::from_secs(30)));
        let recent = now.checked_sub(Duration::from_secs(10)).unwrap();
        assert!(progress_is_recent(
            Some(recent),
            now,
            Duration::from_secs(30)
        ));
        let stale = now.checked_sub(Duration::from_secs(60)).unwrap();
        assert!(!progress_is_recent(
            Some(stale),
            now,
            Duration::from_secs(30)
        ));
    }

    #[test]
    fn tracker_detects_log_growth_and_state_file_appearance() {
        let dir = tempfile::TempDir::new().unwrap();
        let log = dir.path().join("run.log");
        let state = dir.path().join("state");
        std::fs::create_dir(&state).unwrap();
        let mut tracker = ProgressTracker::new(&log, &state);

        // Nothing observed yet: no progress, not progressing.
        assert!(!tracker.sample());
        assert!(!tracker.progressing(Instant::now(), Duration::from_secs(30)));

        // The log grows: progress observed.
        std::fs::write(&log, "first line\n").unwrap();
        assert!(tracker.sample());
        // A static log across samples reports no new progress.
        assert!(!tracker.sample());
        std::fs::write(&log, "first line\nsecond line\n").unwrap();
        assert!(tracker.sample());

        // A state file appearing is progress even with a static log.
        std::fs::write(state.join("share_key"), "key").unwrap();
        assert!(tracker.sample());
        assert!(!tracker.sample());
    }
}
