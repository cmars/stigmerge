//! The e2e runner CLI: runs the stigmerge e2e scenarios with failure
//! classification and writes one record per run.

mod classify;
mod cpu;
mod observe;
mod provenance;
mod record;
mod runner;

use std::path::PathBuf;

use anyhow::{bail, Result};
use clap::Parser;

use crate::runner::{
    Config, Scenario, DEFAULT_IDLE_SECS, DEFAULT_MAX_POLL_DELAY, DEFAULT_TEST_FILE_LEN,
};

#[derive(Parser)]
#[command(
    name = "stigmerge-e2e",
    about = "Run the stigmerge e2e scenarios with failure classification",
    version
)]
struct Args {
    /// The e2e scenario to run.
    #[arg(long, value_enum)]
    scenario: Scenario,

    /// The seeder binary for the seed-fetch scenario. The upgrade scenario
    /// selects its seeder build with --old-ref instead.
    #[arg(long)]
    seeder_bin: Option<PathBuf>,

    /// The fetcher binary.
    #[arg(long)]
    fetcher_bin: Option<PathBuf>,

    /// The git ref the upgrade scenario builds its old seeder binary from.
    #[arg(long, default_value = "stigmerge-v0.6.3")]
    old_ref: String,

    /// How many runs to perform; one record per run.
    #[arg(long, default_value_t = 1)]
    runs: usize,

    /// The largest poll delay in seconds; delays ramp 1..=this value, for
    /// an overall budget of 1+2+...+this value (325s at the default of 25).
    #[arg(long, default_value_t = DEFAULT_MAX_POLL_DELAY)]
    max_poll_delay: u64,

    /// The length of the e2e test file in bytes.
    #[arg(long, default_value_t = DEFAULT_TEST_FILE_LEN)]
    file_len: usize,

    /// The length of the idle scenario's measurement window in seconds; the
    /// seeder seeds a file and stays resident for this long with no fetcher.
    #[arg(long, default_value_t = DEFAULT_IDLE_SECS)]
    idle_secs: u64,

    /// Append one record per run to this file (default: stdout).
    #[arg(long)]
    records: Option<PathBuf>,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let code = match run(args).await {
        Ok(summary) => {
            eprintln!(
                "{} run(s), {} passed, {} failed",
                summary.runs,
                summary.passed,
                summary.failed()
            );
            if summary.failed() > 0 {
                1
            } else {
                0
            }
        }
        Err(err) => {
            eprintln!("error: {err:#}");
            1
        }
    };
    std::process::exit(code);
}

/// The default stigmerge binary: the workspace's debug build, relative to the
/// repo root.
fn default_stigmerge_bin() -> PathBuf {
    PathBuf::from("target/debug/stigmerge")
}

async fn run(args: Args) -> Result<runner::Summary> {
    if args.runs == 0 {
        bail!("--runs must be at least 1");
    }
    if args.scenario == Scenario::Upgrade && args.seeder_bin.is_some() {
        bail!("--seeder-bin is not used by the upgrade scenario; select the seeder build with --old-ref");
    }
    let config = Config {
        scenario: args.scenario,
        seeder_bin: args.seeder_bin.unwrap_or_else(default_stigmerge_bin),
        fetcher_bin: args.fetcher_bin.unwrap_or_else(default_stigmerge_bin),
        old_ref: args.old_ref,
        runs: args.runs,
        max_poll_delay: args.max_poll_delay,
        file_len: args.file_len,
        idle_secs: args.idle_secs,
        records: args.records,
    };
    runner::run(&config).await
}
