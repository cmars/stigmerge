//! Provenance of the binaries under test and of the test file.
//!
//! A run record identifies each binary by the sha256 of its contents, so the
//! before/after comparison and the controlled experiment can match runs to
//! builds mechanically.

use std::path::Path;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};

/// Identifies a stigmerge binary build by its contents.
#[derive(Debug, Clone)]
pub struct Provenance {
    /// The path the binary was loaded from.
    pub path: String,
    /// sha256 of the binary's contents: the mechanical identity of the build.
    pub sha256: String,
}

/// sha256 hex digest of a file's contents.
pub fn sha256_file(path: &Path) -> Result<String> {
    let contents = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    Ok(hex::encode(Sha256::digest(&contents)))
}

/// sha256 hex digest of a file's contents, or `None` when the file does not
/// exist.
pub fn sha256_file_opt(path: &Path) -> Result<Option<String>> {
    match std::fs::metadata(path) {
        Ok(_) => Ok(Some(sha256_file(path)?)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("read {}", path.display())),
    }
}

/// Provenance of a binary: where it came from and which build it is.
pub fn binary_provenance(path: &Path) -> Result<Provenance> {
    let sha256 = sha256_file(path).with_context(|| format!("hash binary {}", path.display()))?;
    Ok(Provenance {
        path: path.display().to_string(),
        sha256,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_file_matches_known_digests() {
        let dir = tempfile::TempDir::new().unwrap();
        let empty = dir.path().join("empty");
        std::fs::write(&empty, "").unwrap();
        assert_eq!(
            sha256_file(&empty).unwrap(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let abc = dir.path().join("abc");
        std::fs::write(&abc, "abc").unwrap();
        assert_eq!(
            sha256_file(&abc).unwrap(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn sha256_file_opt_handles_missing_files() {
        let dir = tempfile::TempDir::new().unwrap();
        assert_eq!(sha256_file_opt(&dir.path().join("missing")).unwrap(), None);
        let present = dir.path().join("present");
        std::fs::write(&present, "abc").unwrap();
        assert_eq!(
            sha256_file_opt(&present).unwrap().as_deref(),
            Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        );
    }

    #[test]
    fn binary_provenance_hashes_the_binary() {
        let dir = tempfile::TempDir::new().unwrap();
        let bin = dir.path().join("fake-binary");
        std::fs::write(&bin, "abc").unwrap();
        let prov = binary_provenance(&bin).unwrap();
        assert_eq!(
            prov.sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(prov.path, bin.display().to_string());
        assert!(binary_provenance(&dir.path().join("missing")).is_err());
    }
}
