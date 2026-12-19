use std::io::Write;

use tempfile::NamedTempFile;

pub fn temp_file(pattern: u8, count: usize) -> NamedTempFile {
    let mut tempf = NamedTempFile::new().expect("temp file");
    let contents = vec![pattern; count];
    tempf
        .write_all(contents.as_slice())
        .expect("write temp file");
    tempf
}
