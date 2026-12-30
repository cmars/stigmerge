//! The measurement record: one per run, serialized as a JSON line.
//!
//! Fields: scenario, run index, seeder binary provenance, fetcher binary
//! provenance, outcome class, duration, and the evidence (digest match,
//! process liveness at exit, last log line, per-process CPU seconds).

use crate::classify::Outcome;
use crate::provenance::Provenance;

/// Which process's state determined the run's classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subject {
    /// The seeder never produced a share key; the seeder is the subject.
    Seeder,
    /// The fetcher ran; the fetcher is the subject.
    Fetcher,
}

impl Subject {
    pub fn as_str(&self) -> &'static str {
        match self {
            Subject::Seeder => "seeder",
            Subject::Fetcher => "fetcher",
        }
    }
}

/// The evidence behind a run's classification.
#[derive(Debug, Clone)]
pub struct Evidence {
    /// The fetched file's sha256 matched the expected digest.
    pub digest_match: bool,
    /// The sha256 the fetched file was expected to have.
    pub expected_digest: String,
    /// The sha256 of the fetched file, when it existed at classification.
    pub fetch_digest: Option<String>,
    /// Whether the fetcher process was alive at classification.
    pub fetcher_alive_at_exit: bool,
    /// Whether the seeder process was alive at classification.
    pub seeder_alive_at_exit: bool,
    /// Which process's state determined the classification.
    pub subject: Subject,
    /// The last log line of the subject process, when its log existed.
    pub last_log_line: Option<String>,
    /// Cumulative CPU seconds the seeder process used, sampled from
    /// /proc/<pid>/stat before the runner reaps it; `None` when the sample
    /// is unavailable.
    pub seeder_cpu_seconds: Option<f64>,
    /// Cumulative CPU seconds the fetcher process used, sampled from
    /// /proc/<pid>/stat before the runner reaps it; `None` when the sample
    /// is unavailable.
    pub fetcher_cpu_seconds: Option<f64>,
}

/// One record per run.
#[derive(Debug, Clone)]
pub struct Record {
    /// The scenario name: "seed-fetch" or "upgrade".
    pub scenario: String,
    /// The zero-based index of the run within the batch.
    pub run_index: usize,
    /// Provenance of the binary that played the seeder role.
    pub seeder_provenance: Provenance,
    /// Provenance of the binary that played the fetcher role.
    pub fetcher_provenance: Provenance,
    /// The outcome class.
    pub outcome: Outcome,
    /// Wall-clock duration of the run in milliseconds.
    pub duration_ms: u128,
    /// The evidence behind the classification.
    pub evidence: Evidence,
}

impl Record {
    /// Serialize to a single JSON line.
    ///
    /// The escaping is hand-rolled so the runner adds no serialization
    /// dependency: only the characters that need escaping in a JSON string
    /// are transformed, and the result is always exactly one line.
    pub fn to_json_line(&self) -> String {
        let mut out = String::new();
        let mut first = true;
        out.push('{');
        push_key(&mut out, &mut first, "scenario");
        push_json_string(&self.scenario, &mut out);
        push_key(&mut out, &mut first, "run_index");
        out.push_str(&self.run_index.to_string());
        push_key(&mut out, &mut first, "seeder_provenance");
        push_provenance(&self.seeder_provenance, &mut out);
        push_key(&mut out, &mut first, "fetcher_provenance");
        push_provenance(&self.fetcher_provenance, &mut out);
        push_key(&mut out, &mut first, "outcome");
        push_json_string(self.outcome.as_str(), &mut out);
        push_key(&mut out, &mut first, "duration_ms");
        out.push_str(&self.duration_ms.to_string());
        push_key(&mut out, &mut first, "evidence");
        push_evidence(&self.evidence, &mut out);
        out.push('}');
        out
    }
}

fn push_key(out: &mut String, first: &mut bool, key: &str) {
    if *first {
        *first = false;
    } else {
        out.push(',');
    }
    push_json_string(key, out);
    out.push(':');
}

fn push_json_string(value: &str, out: &mut String) {
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_provenance(prov: &Provenance, out: &mut String) {
    let mut first = true;
    out.push('{');
    push_key(out, &mut first, "path");
    push_json_string(&prov.path, out);
    push_key(out, &mut first, "sha256");
    push_json_string(&prov.sha256, out);
    out.push('}');
}

fn push_evidence(evidence: &Evidence, out: &mut String) {
    let mut first = true;
    out.push('{');
    push_key(out, &mut first, "digest_match");
    out.push_str(if evidence.digest_match {
        "true"
    } else {
        "false"
    });
    push_key(out, &mut first, "expected_digest");
    push_json_string(&evidence.expected_digest, out);
    push_key(out, &mut first, "fetch_digest");
    match &evidence.fetch_digest {
        Some(digest) => push_json_string(digest, out),
        None => out.push_str("null"),
    }
    push_key(out, &mut first, "fetcher_alive_at_exit");
    out.push_str(if evidence.fetcher_alive_at_exit {
        "true"
    } else {
        "false"
    });
    push_key(out, &mut first, "seeder_alive_at_exit");
    out.push_str(if evidence.seeder_alive_at_exit {
        "true"
    } else {
        "false"
    });
    push_key(out, &mut first, "subject");
    push_json_string(evidence.subject.as_str(), out);
    push_key(out, &mut first, "last_log_line");
    match &evidence.last_log_line {
        Some(line) => push_json_string(line, out),
        None => out.push_str("null"),
    }
    push_key(out, &mut first, "seeder_cpu_seconds");
    push_cpu_seconds(evidence.seeder_cpu_seconds, out);
    push_key(out, &mut first, "fetcher_cpu_seconds");
    push_cpu_seconds(evidence.fetcher_cpu_seconds, out);
    out.push('}');
}

fn push_cpu_seconds(value: Option<f64>, out: &mut String) {
    match value {
        Some(value) => out.push_str(&format!("{value}")),
        None => out.push_str("null"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provenance::Provenance;

    fn sample_record() -> Record {
        Record {
            scenario: "seed-fetch".to_owned(),
            run_index: 0,
            seeder_provenance: Provenance {
                path: "/tmp/stigmerge".to_owned(),
                sha256: "ab12".to_owned(),
            },
            fetcher_provenance: Provenance {
                path: "/tmp/stigmerge".to_owned(),
                sha256: "ab12".to_owned(),
            },
            outcome: Outcome::FetchStall,
            duration_ms: 1234,
            evidence: Evidence {
                digest_match: false,
                expected_digest: "deadbeef".to_owned(),
                fetch_digest: None,
                fetcher_alive_at_exit: true,
                seeder_alive_at_exit: true,
                subject: Subject::Fetcher,
                last_log_line: None,
                seeder_cpu_seconds: Some(1.5),
                fetcher_cpu_seconds: None,
            },
        }
    }

    #[test]
    fn record_serializes_to_one_json_line() {
        let line = sample_record().to_json_line();
        assert!(!line.contains('\n'), "record must be a single line: {line}");
        assert!(line.starts_with('{') && line.ends_with('}'));
        assert!(line.contains("\"scenario\":\"seed-fetch\""));
        assert!(line.contains("\"run_index\":0"));
        assert!(line.contains("\"outcome\":\"fetch-stall\""));
        assert!(line.contains("\"duration_ms\":1234"));
        assert!(line
            .contains("\"seeder_provenance\":{\"path\":\"/tmp/stigmerge\",\"sha256\":\"ab12\"}"));
        assert!(line
            .contains("\"fetcher_provenance\":{\"path\":\"/tmp/stigmerge\",\"sha256\":\"ab12\"}"));
        assert!(line.contains("\"digest_match\":false"));
        assert!(line.contains("\"expected_digest\":\"deadbeef\""));
        assert!(line.contains("\"fetch_digest\":null"));
        assert!(line.contains("\"fetcher_alive_at_exit\":true"));
        assert!(line.contains("\"seeder_alive_at_exit\":true"));
        assert!(line.contains("\"subject\":\"fetcher\""));
        assert!(line.contains("\"last_log_line\":null"));
        assert!(line.contains("\"seeder_cpu_seconds\":1.5"));
        assert!(line.contains("\"fetcher_cpu_seconds\":null"));
    }

    #[test]
    fn record_escapes_nasty_strings_and_stays_one_line() {
        let mut record = sample_record();
        record.evidence.last_log_line = Some("line \"one\"\nline \\two\\\u{1}line".to_owned());
        record.evidence.fetch_digest = Some("cafe".to_owned());
        record.scenario = "up\ngrade".to_owned();
        let line = record.to_json_line();
        // Still exactly one line: raw newlines and control chars are escaped.
        assert_eq!(
            line.matches('\n').count(),
            0,
            "record must be a single line: {line}"
        );
        assert!(
            line.contains("\"last_log_line\":\"line \\\"one\\\"\\nline \\\\two\\\\\\u0001line\"")
        );
        assert!(line.contains("\"fetch_digest\":\"cafe\""));
        assert!(line.contains("\"scenario\":\"up\\ngrade\""));
    }

    #[test]
    fn record_pass_outcome_serializes() {
        let mut record = sample_record();
        record.outcome = Outcome::Pass;
        record.evidence.digest_match = true;
        record.evidence.fetch_digest = Some("deadbeef".to_owned());
        record.evidence.fetcher_alive_at_exit = false;
        let line = record.to_json_line();
        assert!(line.contains("\"outcome\":\"pass\""));
        assert!(line.contains("\"digest_match\":true"));
        assert!(line.contains("\"fetcher_alive_at_exit\":false"));
    }
}
