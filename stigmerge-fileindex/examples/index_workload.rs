//! Example: index one file and print the payload digest plus wall time,
//! process CPU seconds, and peak RSS as name=value lines.
//!
//! One run per invocation. The caller runs the harness N times and keeps
//! all measurement orchestration outside the example.

use std::env;
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{bail, Context, Result};
use stigmerge_fileindex::Indexer;

/// Process CPU seconds from utime plus stime in /proc/self/stat.
/// Linux reports both values in USER_HZ ticks, which run 100 per second.
fn process_cpu_seconds() -> Result<f64> {
    let stat = fs::read_to_string("/proc/self/stat").context("read /proc/self/stat")?;
    // The comm field can hold spaces and parentheses, so split after the
    // last ')' to line up the remaining fields.
    let after_comm = stat.rfind(')').context("malformed /proc/self/stat")?;
    let fields: Vec<&str> = stat[after_comm + 1..].split_whitespace().collect();
    // fields[0] is the state field, stat field 3. utime is field 14 and
    // stime is field 15.
    let utime: u64 = fields[11].parse().context("parse utime from /proc/self/stat")?;
    let stime: u64 = fields[12].parse().context("parse stime from /proc/self/stat")?;
    Ok((utime + stime) as f64 / 100.0)
}

/// Peak resident set size in kibibytes, from VmHWM in /proc/self/status.
fn peak_rss_kb() -> Result<u64> {
    let status = fs::read_to_string("/proc/self/status")
        .context("read /proc/self/status")?;
    for line in status.lines() {
        if let Some(value) = line.strip_prefix("VmHWM:") {
            let kb = value
                .trim()
                .strip_suffix(" kB")
                .context("malformed VmHWM value")?;
            return kb.trim().parse().context("parse VmHWM from /proc/self/status");
        }
    }
    bail!("no VmHWM line in /proc/self/status")
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.len() != 1 {
        bail!("usage: index_workload <file>");
    }
    let path = PathBuf::from(&args[0]);

    let start = Instant::now();
    let indexer = Indexer::from_file(&path).await?;
    let index = indexer.index().await?;
    let wall_seconds = start.elapsed().as_secs_f64();

    let digest = index
        .payload()
        .digest()
        .iter()
        .map(|byte| format!("{:02x}", byte))
        .collect::<String>();

    println!("digest={}", digest);
    println!("wall_seconds={:.6}", wall_seconds);
    println!("cpu_seconds={:.6}", process_cpu_seconds()?);
    println!("peak_rss_kb={}", peak_rss_kb()?);
    Ok(())
}
