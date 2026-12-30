//! Per-process CPU time from the Linux procfs stat file.
//!
//! The kernel accounts CPU time in ticks at a fixed Linux USER_HZ of 100
//! ticks per second. The runner samples a process's cumulative utime plus
//! stime before it reaps the process, so each record reports the CPU
//! seconds the seeder and fetcher roles consumed.

use anyhow::{Context, Result};

/// The Linux USER_HZ tick rate: CPU time is accounted in fixed ticks of
/// 1/100 of a second.
const USER_HZ: f64 = 100.0;

/// Cumulative CPU seconds a process has used: utime plus stime from
/// /proc/<pid>/stat, converted at the fixed USER_HZ rate.
pub fn process_cpu_seconds(pid: u32) -> Result<f64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        .with_context(|| format!("read /proc/{pid}/stat"))?;
    let ticks = parse_ticks(&stat).with_context(|| format!("parse /proc/{pid}/stat"))?;
    Ok(ticks as f64 / USER_HZ)
}

/// utime plus stime in ticks from the contents of a /proc stat line.
///
/// The comm field can contain whitespace and parentheses, so the parse
/// splits after the last ')' in the line. Field positions are 1-indexed
/// with pid as field 1 and comm as field 2: utime is field 14 and stime is
/// field 15. The first field after the closing ')' is state (field 3), so
/// utime and stime sit at indices 11 and 12 of the fields after it.
fn parse_ticks(stat: &str) -> Result<u64> {
    let after_comm = stat
        .rfind(')')
        .context("no closing parenthesis in the comm field")?;
    let fields: Vec<&str> = stat[after_comm + 1..].split_whitespace().collect();
    let utime: u64 = fields
        .get(11)
        .and_then(|field| field.parse().ok())
        .context("utime field missing or not a number")?;
    let stime: u64 = fields
        .get(12)
        .and_then(|field| field.parse().ok())
        .context("stime field missing or not a number")?;
    Ok(utime + stime)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ticks_reads_utime_and_stime_from_a_stat_line() {
        // A synthetic line whose comm contains a space and a parenthesis:
        // the parse must split after the last ')'. The fields put utime at
        // 300 and stime at 200, for a total of 500 ticks.
        let stat = "1234 (my proc (1)) R 1 1 1 0 0 0 100 0 0 0 300 200 0 0 20 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0";
        assert_eq!(parse_ticks(stat).unwrap(), 500);
    }

    #[test]
    fn parse_ticks_rejects_a_line_without_the_fields() {
        assert!(parse_ticks("1234 (proc) R 1").is_err());
        assert!(parse_ticks("no parenthesis here 1 2 3").is_err());
    }

    #[test]
    fn process_cpu_seconds_advances_while_the_process_burns_cycles() {
        let pid = std::process::id();
        let before = process_cpu_seconds(pid).unwrap();
        assert!(before >= 0.0 && before.is_finite());
        // Burn wall-clock time so the process accumulates at least a few
        // USER_HZ ticks.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let mut x = 0u64;
        while std::time::Instant::now() < deadline {
            x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        }
        std::hint::black_box(x);
        let after = process_cpu_seconds(pid).unwrap();
        assert!(
            after > before,
            "cpu seconds must advance while burning cycles: {before} -> {after}"
        );
    }
}
