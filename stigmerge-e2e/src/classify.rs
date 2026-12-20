//! Failure classification for e2e runs.
//!
//! The classification rules are the sprint's measurement instrument: a run is
//! classified by the state of the process that was supposed to produce
//! convergence and by whether the app showed progress while it ran. A
//! misclassification here would corrupt the before/after comparison the sprint
//! exists to make, so the rules live in one pure function with table tests.

use std::fmt;

/// The outcome class of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The fetched file's digest matched the expected digest.
    Pass,
    /// The process under test stayed alive and the app was progressing
    /// (logs advancing, state files appearing), but the digest never
    /// converged within the run budget.
    FetchStall,
    /// The process stayed alive but the app stopped functioning: no log
    /// advancement and no state-file advancement (the functional zombie).
    HungProcess,
    /// The process under test exited before the run converged.
    DeadProcess,
}

impl Outcome {
    /// The stable machine-readable name used in record lines.
    pub fn as_str(&self) -> &'static str {
        match self {
            Outcome::Pass => "pass",
            Outcome::FetchStall => "fetch-stall",
            Outcome::HungProcess => "hung-process",
            Outcome::DeadProcess => "dead-process",
        }
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The lifecycle state of a spawned stigmerge process, as observed by the
/// runner. `NotStarted` means the process was never spawned because the run
/// failed before that point (a seed-stage failure).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessState {
    NotStarted,
    Alive,
    Exited,
}

/// The observable facts a run leaves behind, collected by the runner and fed
/// to [`classify`].
///
/// `fetcher_progress` and `seeder_progress` answer "did the app show progress
/// while this process ran": the process's log advanced or its state files
/// (`share_key`, `index_digest`) appeared or changed during the run.
#[derive(Debug, Clone, Copy)]
pub struct ClassificationInput {
    /// The fetched file's sha256 matched the expected digest.
    pub digest_match: bool,
    /// State of the fetcher process.
    pub fetcher: ProcessState,
    /// State of the seeder process.
    pub seeder: ProcessState,
    /// Whether the fetcher's app showed progress during the run.
    pub fetcher_progress: bool,
    /// Whether the seeder's app showed progress during the run.
    pub seeder_progress: bool,
}

/// Classify a run.
///
/// Rules, in order:
/// 1. `digest_match` is [`Outcome::Pass`], whatever the process states are.
/// 2. The fetcher exited before convergence is [`Outcome::DeadProcess`].
/// 3. The fetcher is alive: progress means [`Outcome::FetchStall`] (the app
///    is working but the digest never converges), no progress means
///    [`Outcome::HungProcess`] (the functional zombie: alive, app stopped).
/// 4. The fetcher never started because the seeder never produced a share
///    key. The same process-state rules apply to the seeder as the subject:
///    exited is [`Outcome::DeadProcess`], alive without progress is
///    [`Outcome::HungProcess`], alive with progress is [`Outcome::FetchStall`]
///    (the app is working but convergence never happens).
pub fn classify(input: &ClassificationInput) -> Outcome {
    if input.digest_match {
        return Outcome::Pass;
    }
    match input.fetcher {
        ProcessState::Exited => Outcome::DeadProcess,
        ProcessState::Alive => {
            if input.fetcher_progress {
                Outcome::FetchStall
            } else {
                Outcome::HungProcess
            }
        }
        // Seed-stage failure: the fetcher never started because the seeder
        // never produced a share key. Classify the seeder as the subject.
        ProcessState::NotStarted => match input.seeder {
            ProcessState::Alive => {
                if input.seeder_progress {
                    Outcome::FetchStall
                } else {
                    Outcome::HungProcess
                }
            }
            // Exited, or never started at all: the run ended without
            // convergence and nothing is alive to wait on.
            ProcessState::Exited | ProcessState::NotStarted => Outcome::DeadProcess,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(
        digest_match: bool,
        fetcher: ProcessState,
        seeder: ProcessState,
        fetcher_progress: bool,
        seeder_progress: bool,
    ) -> ClassificationInput {
        ClassificationInput {
            digest_match,
            fetcher,
            seeder,
            fetcher_progress,
            seeder_progress,
        }
    }

    #[test]
    fn digest_match_is_pass_regardless_of_process_states() {
        for fetcher in [
            ProcessState::Alive,
            ProcessState::Exited,
            ProcessState::NotStarted,
        ] {
            for seeder in [
                ProcessState::Alive,
                ProcessState::Exited,
                ProcessState::NotStarted,
            ] {
                let outcome = classify(&input(true, fetcher, seeder, false, false));
                assert_eq!(
                    outcome,
                    Outcome::Pass,
                    "fetcher={fetcher:?} seeder={seeder:?}"
                );
            }
        }
    }

    #[test]
    fn fetcher_exited_before_convergence_is_dead_process() {
        let outcome = classify(&input(
            false,
            ProcessState::Exited,
            ProcessState::Alive,
            false,
            false,
        ));
        assert_eq!(outcome, Outcome::DeadProcess);
    }

    #[test]
    fn alive_fetcher_with_progress_is_fetch_stall() {
        let outcome = classify(&input(
            false,
            ProcessState::Alive,
            ProcessState::Alive,
            true,
            false,
        ));
        assert_eq!(outcome, Outcome::FetchStall);
    }

    #[test]
    fn alive_fetcher_without_progress_is_hung_process() {
        let outcome = classify(&input(
            false,
            ProcessState::Alive,
            ProcessState::Alive,
            false,
            false,
        ));
        assert_eq!(outcome, Outcome::HungProcess);
    }

    #[test]
    fn seed_stage_failure_with_dead_seeder_is_dead_process() {
        let outcome = classify(&input(
            false,
            ProcessState::NotStarted,
            ProcessState::Exited,
            false,
            false,
        ));
        assert_eq!(outcome, Outcome::DeadProcess);
    }

    #[test]
    fn seed_stage_failure_with_silent_seeder_is_hung_process() {
        let outcome = classify(&input(
            false,
            ProcessState::NotStarted,
            ProcessState::Alive,
            false,
            false,
        ));
        assert_eq!(outcome, Outcome::HungProcess);
    }

    #[test]
    fn seed_stage_failure_with_working_seeder_is_fetch_stall() {
        // The seeder's app is progressing but never produces a share key:
        // convergence never happens even though something is alive and busy.
        let outcome = classify(&input(
            false,
            ProcessState::NotStarted,
            ProcessState::Alive,
            false,
            true,
        ));
        assert_eq!(outcome, Outcome::FetchStall);
    }

    #[test]
    fn outcome_names_are_stable() {
        assert_eq!(Outcome::Pass.as_str(), "pass");
        assert_eq!(Outcome::FetchStall.as_str(), "fetch-stall");
        assert_eq!(Outcome::HungProcess.as_str(), "hung-process");
        assert_eq!(Outcome::DeadProcess.as_str(), "dead-process");
        assert_eq!(Outcome::FetchStall.to_string(), "fetch-stall");
    }
}
