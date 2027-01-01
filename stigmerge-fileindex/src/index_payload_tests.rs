use std::{
    cmp::min,
    io,
    io::Write,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;
use tokio::{
    fs::File,
    io::{AsyncRead, ReadBuf},
    time::timeout,
};

use super::*;

const TEST_FILE_LEN: usize = 16 * 1024 * 1024; // 16 pieces

// Buffers align to the piece size so each chunk maps onto whole pieces.
const TEST_BUFFER_SIZE: usize = PIECE_SIZE_BYTES;
const TEST_POOL_FILL: usize = 2;
const TEST_TIMEOUT: Duration = Duration::from_secs(30);

fn test_contents() -> Vec<u8> {
    (0..TEST_FILE_LEN).map(|i| (i % 251) as u8).collect()
}

#[tokio::test]
async fn index_recycles_pool_buffers() {
    let contents = test_contents();
    let mut tempf = NamedTempFile::new().expect("temp file");
    tempf.write_all(&contents).expect("write temp file");

    let reader = File::open(tempf.path()).await.expect("open temp file");
    let indexer = Indexer::default();
    let result = timeout(
        TEST_TIMEOUT,
        indexer.index_payload(
            reader,
            contents.len() as u64,
            TEST_BUFFER_SIZE,
            TEST_POOL_FILL,
        ),
    )
    .await;
    let payload = result
        .expect("indexing completed within the timeout")
        .expect("index_payload");

    // Expected payload digest and piece layout, computed from the file
    // contents. A dropped, duplicated, or corrupted chunk changes one of
    // these digests and fails the assertion below.
    let mut expected_digest = Sha256::new();
    expected_digest.update(&contents);
    let expected_digest: [u8; 32] = expected_digest.finalize().into();
    assert_eq!(payload.digest(), &expected_digest[..]);
    assert_eq!(payload.length(), contents.len());

    let mut expected_pieces: Vec<([u8; 32], usize)> = vec![];
    let mut pos = 0;
    while pos < contents.len() {
        let len = min(PIECE_SIZE_BYTES, contents.len() - pos);
        let mut piece_digest = Sha256::new();
        piece_digest.update(&contents[pos..pos + len]);
        expected_pieces.push((piece_digest.finalize().into(), len));
        pos += len;
    }
    assert_eq!(payload.pieces().len(), expected_pieces.len());
    for (i, (digest, len)) in expected_pieces.iter().enumerate() {
        assert_eq!(payload.pieces()[i].digest(), &digest[..]);
        assert_eq!(payload.pieces()[i].length(), *len);
    }
}

/// In-memory read source that fails after a fixed number of successful reads.
struct FailingReadSource {
    data: Vec<u8>,
    position: usize,
    reads_before_failure: usize,
}

impl AsyncRead for FailingReadSource {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.reads_before_failure == 0 {
            return Poll::Ready(Err(io::Error::other("injected read failure")));
        }
        self.reads_before_failure -= 1;
        let start = self.position;
        let end = min(start + buf.remaining(), self.data.len());
        buf.put_slice(&self.data[start..end]);
        self.position = end;
        Poll::Ready(Ok(()))
    }
}

#[tokio::test]
async fn mid_index_read_failure_returns_error() {
    const FAIL_FILE_LEN: usize = 2 * 1024 * 1024;
    // A small buffer so five reads stay partway through the file.
    const FAIL_BUFFER_SIZE: usize = 64 * 1024;
    let reader = FailingReadSource {
        data: vec![0xAA; FAIL_FILE_LEN],
        position: 0,
        // Fail after five chunks are read and forwarded, partway through
        // the file.
        reads_before_failure: 5,
    };
    let indexer = Indexer::default();
    let result = timeout(
        TEST_TIMEOUT,
        indexer.index_payload(
            reader,
            FAIL_FILE_LEN as u64,
            FAIL_BUFFER_SIZE,
            TEST_POOL_FILL,
        ),
    )
    .await;
    // The terminator on the error path lets the scanners drain and exit, so
    // index_payload returns the read error instead of hanging.
    let err = result
        .expect("indexing completed within the timeout")
        .expect_err("the injected read failure reaches the caller");
    assert!(err.to_string().contains("injected read failure"));
}
