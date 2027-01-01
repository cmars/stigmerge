use std::{
    cmp::min,
    collections::HashMap,
    convert::TryInto,
    io,
    path::{Path, PathBuf},
};

use flume::{unbounded, Receiver, Sender};
use sha2::{Digest, Sha256};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncRead, AsyncReadExt},
    select, spawn,
    sync::watch,
    task::JoinSet,
};

pub use anyhow::{Error, Result};

/// Block size in bytes. Blocks are the smallest unit of file transfer in stigmerge.
pub const BLOCK_SIZE_BYTES: usize = 32768;

/// Piece size in blocks. A piece is a verified unit of transferred content in stigmerge.
pub const PIECE_SIZE_BLOCKS: usize = 32; // 32 * 32KB blocks = 1MB

/// One piece is 32 blocks long, or 1MiB.
pub const PIECE_SIZE_BYTES: usize = PIECE_SIZE_BLOCKS * BLOCK_SIZE_BYTES;

/// Internal buffer size used when concurrently indexing a file.
const INDEX_BUFFER_SIZE: usize = 67108864; // 64MB

/// An Index represents a map of filesystem contents in a given layout, with
/// content digests on each piece of each file, as well as a digest of the
/// overall content.
#[derive(Debug, PartialEq, Clone)]
pub struct Index {
    root: PathBuf,
    payload: PayloadSpec,
    files: Vec<FileSpec>,
}

impl Index {
    /// Create a new Index for the given root path, content and file layout.
    pub fn new(root: PathBuf, payload: PayloadSpec, files: Vec<FileSpec>) -> Index {
        Index {
            root,
            payload,
            files,
        }
    }

    /// Get the root path that the index represents.
    pub fn root(&self) -> &Path {
        self.root.as_ref()
    }

    /// Get the content layout that the index represents.
    pub fn payload(&self) -> &PayloadSpec {
        &self.payload
    }

    /// Get the file layout that the index represents.
    pub fn files(&self) -> &Vec<FileSpec> {
        &self.files
    }

    /// Create a new empty index with the same root path.
    pub fn empty(&self) -> Index {
        Index::empty_root(&self.root)
    }

    pub fn file_index_for_piece(&self, piece_index: usize) -> usize {
        let mut file_index = 0;
        for (i, file) in self.files().iter().enumerate() {
            if file.contents.starting_piece > piece_index {
                break;
            }
            file_index = i;
        }
        file_index
    }

    /// Create a new empty index at a given root path.
    pub fn empty_root(root: &Path) -> Index {
        Index {
            root: root.into(),
            payload: PayloadSpec {
                digest: [0u8; 32],
                length: 0,
                pieces: vec![],
            },
            files: vec![],
        }
    }

    /// Canonicalize the index, by sorting items into a deterministic and
    /// reproducible order.
    pub fn canonicalize(&mut self) {
        self.files.sort_by(|a, b| a.path.cmp(&b.path));
    }

    /// Reconcile an index calculated over actual filesystem state with desired
    /// filesystem state, returning the file blocks that are missing or
    /// incomplete.
    pub fn diff(&self, have: &Index) -> IndexDiff {
        let mut want_file_blocks = vec![];
        let mut have_file_blocks = vec![];
        let have_files_map: HashMap<&Path, &FileSpec> =
            have.files.iter().map(|f| (f.path(), f)).collect();

        for (want_file_index, want_file) in self.files.iter().enumerate() {
            if have_files_map.contains_key(want_file.path()) {
                // Compare pieces considering the PayloadSlice
                let want_pieces = self.payload.pieces();
                let have_pieces = have.payload.pieces();
                let want_slice = want_file.contents();

                for piece_index in want_slice.starting_piece
                    ..(want_slice.starting_piece
                        + (want_slice.length / PIECE_SIZE_BYTES)
                        + if want_slice.length % PIECE_SIZE_BYTES > 0 {
                            1
                        } else {
                            0
                        })
                {
                    // TODO: Deal with payload slices that have a non-zero piece
                    // offset. This becomes a concern with multi-file indexes,
                    // where payload slices might not be aligned to piece
                    // boundaries.
                    if let Some(want_piece) = want_pieces.get(piece_index) {
                        if let Some(have_piece) = have_pieces.get(piece_index) {
                            if want_piece.digest() != have_piece.digest() {
                                let mut piece_position = 0;
                                for block_index in 0..want_piece.block_count() {
                                    let block_length =
                                        min(want_piece.length() - piece_position, BLOCK_SIZE_BYTES);
                                    want_file_blocks.push(FileBlockRef {
                                        file_index: want_file_index,
                                        piece_index,
                                        piece_offset: 0,
                                        block_index,
                                        block_length,
                                    });
                                    piece_position += block_length;
                                }
                            } else {
                                let mut piece_position = 0;
                                for block_index in 0..want_piece.block_count() {
                                    let block_length =
                                        min(want_piece.length() - piece_position, BLOCK_SIZE_BYTES);
                                    have_file_blocks.push(FileBlockRef {
                                        file_index: want_file_index,
                                        piece_index,
                                        piece_offset: 0,
                                        block_index,
                                        block_length,
                                    });
                                    piece_position += block_length;
                                }
                            }
                        } else {
                            let mut piece_position = 0;
                            for block_index in 0..want_piece.block_count() {
                                let block_length =
                                    min(want_piece.length() - piece_position, BLOCK_SIZE_BYTES);
                                want_file_blocks.push(FileBlockRef {
                                    file_index: want_file_index,
                                    piece_index,
                                    piece_offset: 0,
                                    block_index,
                                    block_length,
                                });
                                piece_position += block_length;
                            }
                        }
                    }
                }
            } else {
                // File is missing, add all blocks
                for (piece_index, piece) in self.payload.pieces().iter().enumerate() {
                    let mut piece_position = 0;
                    let piece_length = piece.length();
                    for block_index in 0..piece.block_count() {
                        let block_length = min(piece_length - piece_position, BLOCK_SIZE_BYTES);
                        want_file_blocks.push(FileBlockRef {
                            file_index: want_file_index,
                            piece_index,
                            piece_offset: 0,
                            block_index,
                            block_length,
                        });
                        piece_position += block_length;
                    }
                }
            }
        }
        IndexDiff {
            want: want_file_blocks,
            have: have_file_blocks,
        }
    }
}

/// Represent the difference between two indexes.
pub struct IndexDiff {
    pub want: Vec<FileBlockRef>,
    pub have: Vec<FileBlockRef>,
}

/// Reference a block in a piece in a file.
pub struct FileBlockRef {
    pub file_index: usize,
    pub piece_index: usize,
    pub piece_offset: usize,
    pub block_index: usize,
    pub block_length: usize,
}

/// Progress of an indexing process.
#[derive(Clone, Copy, Debug, Default)]
pub struct Progress {
    pub length: u64,
    pub position: u64,
}

/// Indexer represents a process which indexes filesystem contents.
pub struct Indexer {
    root_dir: PathBuf,
    files: Vec<PathBuf>,

    digest_progress_tx: watch::Sender<Progress>,
    index_progress_tx: watch::Sender<Progress>,
}

impl Default for Indexer {
    fn default() -> Self {
        let (digest_progress_tx, _) = watch::channel(Progress::default());
        let (index_progress_tx, _) = watch::channel(Progress::default());
        Self {
            root_dir: Default::default(),
            files: Default::default(),
            digest_progress_tx,
            index_progress_tx,
        }
    }
}

impl Indexer {
    /// Index a complete local file on disk.
    pub async fn from_file(file: &Path) -> Result<Indexer> {
        match file.try_exists() {
            Ok(true) => {}
            Ok(false) => return Err(io::Error::from(io::ErrorKind::NotFound).into()),
            Err(e) => return Err(e.into()),
        }

        // root is directory containing file
        let resolved_file = file.canonicalize()?;
        let root_dir = &resolved_file
            .parent()
            .ok_or(io::Error::from(io::ErrorKind::NotFound))?;

        let (digest_progress_tx, _) = watch::channel(Progress::default());
        let (index_progress_tx, _) = watch::channel(Progress::default());

        Ok(Indexer {
            root_dir: root_dir.to_path_buf(),
            files: vec![resolved_file],
            digest_progress_tx,
            index_progress_tx,
        })
    }

    /// Index a wanted local file on disk.
    ///
    /// The wanted file may be incomplete, corrupt, or may not exist yet.
    pub async fn from_wanted(want: &Index) -> Result<Indexer> {
        if want.files.is_empty() {
            return Ok(Indexer::default());
        }
        if want.files.len() != 1 {
            unimplemented!("number of files > 1");
        }

        let file_path = want.root.join(want.files[0].path());
        let file_len = TryInto::<u64>::try_into(want.files[0].contents().length()).unwrap();
        if async {
            // Truncate an existing file to the wanted file length
            let fh = OpenOptions::new()
                .write(true)
                .append(true)
                .open(&file_path)
                .await?;
            if fh.metadata().await?.len() > file_len {
                fh.set_len(file_len).await?;
            }
            Ok::<(), Error>(())
        }
        .await
        .is_ok()
        {
            Indexer::from_file(&file_path).await
        } else {
            Ok(Indexer::default())
        }
    }

    /// Subscribe to progress updates on calculating digests of pieces and the
    /// overall content.
    pub fn subscribe_digest_progress(&self) -> watch::Receiver<Progress> {
        self.digest_progress_tx.subscribe()
    }

    /// Subscribe to progress updates on indexing the filesystem content.
    pub fn subscribe_index_progress(&self) -> watch::Receiver<Progress> {
        self.index_progress_tx.subscribe()
    }

    /// Index the configured content.
    pub async fn index(&self) -> Result<Index> {
        if self.files.is_empty() {
            self.index_progress_tx.send_modify(|p| {
                p.length = 0;
                p.position = 0;
            });
            self.digest_progress_tx.send_modify(|p| {
                p.length = 0;
                p.position = 0;
            });
            return Ok(Index::empty_root(&self.root_dir));
        }
        if self.files.len() != 1 {
            unimplemented!("number of files > 1");
        }
        let resolved_file = self.files[0].to_owned();
        let payload = self.index_spec(&resolved_file).await?;
        let length = payload.length;

        // files is the file given
        Ok(Index {
            root: self.root_dir.to_owned(),
            payload,
            files: vec![FileSpec {
                path: resolved_file.strip_prefix(&self.root_dir)?.to_owned(),
                contents: PayloadSlice {
                    starting_piece: 0,
                    piece_offset: 0,
                    length,
                },
            }],
        })
    }

    /// Calculate the payload layout for a file's contents.
    async fn index_spec(&self, file: impl AsRef<Path>) -> Result<PayloadSpec> {
        let fh = File::open(file.as_ref()).await?;
        let file_len = fh.metadata().await?.len();
        self.index_payload(fh, file_len, INDEX_BUFFER_SIZE, num_cpus::get())
            .await
    }

    /// Calculate the payload layout by reading `reader` to completion. The
    /// reader takes buffers from a pool and forwards them to scanners, which
    /// hash pieces and return buffers for reuse. Production passes
    /// INDEX_BUFFER_SIZE and one buffer per CPU.
    async fn index_payload<R>(
        &self,
        mut reader: R,
        file_len: u64,
        buffer_size: usize,
        pool_fill: usize,
    ) -> Result<PayloadSpec>
    where
        R: AsyncRead + Unpin + Send + 'static,
    {
        let mut payload = PayloadSpec::default();

        let (chunk_tx, chunk_rx) = unbounded::<Option<ScanTask>>();
        let (result_tx, result_rx) = unbounded::<ScanResult>();
        let (pool_tx, pool_rx) = unbounded::<Vec<u8>>();
        let mut scanners = JoinSet::new();

        // Fill the pool with one buffer per scanner. The reader takes a
        // buffer from the pool before each read, which bounds in-flight
        // memory to the pool size times the buffer size.
        for _ in 0..pool_fill {
            pool_tx.send_async(vec![0u8; buffer_size]).await?;
        }

        for _ in 0..pool_fill {
            scanners.spawn(Self::scan(
                chunk_tx.clone(),
                chunk_rx.clone(),
                pool_tx.clone(),
                result_tx.clone(),
            ));
        }

        let digest_progress_tx = self.digest_progress_tx.clone();
        // The reader task reads the file in file order, updates the payload
        // digest sequentially, and forwards each chunk buffer to a scanner.
        let reader_task = spawn(async move {
            let mut payload_digest = Sha256::new();
            let mut offset = 0usize;
            let read_result: Result<()> = async {
                loop {
                    let mut buf = pool_rx.recv_async().await?;
                    let mut total_rd = 0;
                    while total_rd < buffer_size {
                        let rd = reader.read(&mut buf[total_rd..]).await?;
                        if rd == 0 {
                            break;
                        }
                        total_rd += rd;

                        digest_progress_tx.send_modify(|p| {
                            p.length = file_len;
                            p.position += TryInto::<u64>::try_into(rd).unwrap();
                        });
                    }
                    if total_rd == 0 {
                        break;
                    }
                    payload_digest.update(&buf[..total_rd]);
                    let scan_task = ScanTask {
                        offset,
                        buf,
                        len: total_rd,
                    };
                    offset += total_rd;
                    chunk_tx.send_async(Some(scan_task)).await?;
                }
                Ok(())
            }
            .await;
            // Send the terminator on every exit path. Tombstone forwarding
            // passes it to every scanner, so a failed read cannot strand
            // the scanners waiting for chunks.
            let _ = chunk_tx.send_async(None).await;
            read_result?;
            Ok::<[u8; 32], Error>(payload_digest.finalize().into())
        });

        let mut scan_results: Vec<ScanResult> = vec![];
        loop {
            select! {
                recv_result = result_rx.recv_async() => {
                    let scan_result = recv_result?;
                    self.index_progress_tx.send_modify(|p| {
                        p.length = TryInto::<u64>::try_into(file_len).unwrap();
                        p.position += TryInto::<u64>::try_into(scan_result.piece.length).unwrap();
                    });
                    scan_results.push(scan_result);
                }
                joined = scanners.join_next() => {
                    match joined {
                        None => {
                            if result_rx.is_empty() {
                                break;
                            }
                        }
                        Some(Err(e)) => return Err(e.into()),
                        Some(Ok(Err(e))) => return Err(e),
                        _ => continue,
                    }
                }
            }
        }

        // Pool and result channels should be empty. Dropping them defensively
        // to force any unexpected receive still running to error noisily.
        drop(pool_tx);
        drop(result_tx);

        scan_results.sort_by_key(|r| r.piece_index);
        payload.pieces = scan_results.drain(..).map(|r| r.piece).collect();
        if !payload.pieces.is_empty() {
            payload.length = (payload.pieces.len() - 1) * PIECE_SIZE_BYTES;
            payload.length += payload.pieces[payload.pieces.len() - 1].length;
        }

        let payload_digest = reader_task.await??;
        payload.digest = payload_digest;
        Ok(payload)
    }

    /// Process scan tasks from a channel. Each task holds a pool buffer;
    /// the scanner hashes the pieces in the buffer, then returns the buffer
    /// to the pool for the reader to reuse.
    async fn scan(
        chunk_tx: Sender<Option<ScanTask>>,
        chunk_rx: Receiver<Option<ScanTask>>,
        pool_tx: Sender<Vec<u8>>,
        result_tx: Sender<ScanResult>,
    ) -> Result<()> {
        loop {
            match chunk_rx.recv_async().await {
                Ok(None) => {
                    // Create tombstones on channels to wake the next receiver.
                    chunk_tx.send_async(None).await?;
                    return Ok(());
                }
                Ok(Some(ScanTask { offset, buf, len })) => {
                    let mut piece_offset = 0;
                    while piece_offset < len {
                        let piece_index = (offset + piece_offset) / PIECE_SIZE_BYTES;
                        let piece_length = min(PIECE_SIZE_BYTES, len - piece_offset);
                        let mut piece_digest = Sha256::new();
                        piece_digest.update(&buf[piece_offset..piece_offset + piece_length]);
                        let mut piece = PayloadPiece {
                            digest: [0u8; 32],
                            length: piece_length,
                        };
                        piece.digest = piece_digest.finalize().into();
                        let scan_result = ScanResult { piece_index, piece };
                        result_tx.send_async(scan_result).await?;
                        piece_offset += PIECE_SIZE_BYTES;
                    }
                    // Return the buffer to the pool for the reader to reuse.
                    // The reader exits after the final chunk, so the pool may
                    // be closed when this runs; dropping the buffer is then
                    // harmless.
                    let _ = pool_tx.send_async(buf).await;
                }
                Err(e) => return Err(e.into()),
            };
        }
    }
}

/// Map file paths in the indexed content onto the payload layout.
#[derive(Debug, PartialEq, Clone)]
pub struct FileSpec {
    /// File name.
    path: PathBuf,

    /// File contents in payload.
    contents: PayloadSlice,
}

impl FileSpec {
    pub fn new(path: PathBuf, contents: PayloadSlice) -> FileSpec {
        FileSpec { path, contents }
    }

    pub fn path(&self) -> &Path {
        self.path.as_ref()
    }

    pub fn contents(&self) -> PayloadSlice {
        self.contents
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct PayloadSlice {
    /// Starting piece where the slice begins.
    starting_piece: usize,

    /// Offset from the beginning of the starting piece where the slice starts.
    piece_offset: usize,

    /// Length of the slice. This can span multiple slices.
    length: usize,
}

impl PayloadSlice {
    pub fn new(starting_piece: usize, piece_offset: usize, length: usize) -> PayloadSlice {
        PayloadSlice {
            starting_piece,
            piece_offset,
            length,
        }
    }

    pub fn starting_piece(&self) -> usize {
        self.starting_piece
    }

    pub fn piece_offset(&self) -> usize {
        self.piece_offset
    }

    pub fn length(&self) -> usize {
        self.length
    }
}

/// Repreent the layout of the indexed content payload.
#[derive(Debug, PartialEq, Clone, Default)]
pub struct PayloadSpec {
    /// SHA256 digest of the complete payload.
    digest: [u8; 32],

    /// Length of the complete payload.
    length: usize,

    /// Pieces in the file.
    pieces: Vec<PayloadPiece>,
}

impl PayloadSpec {
    pub fn new(digest: [u8; 32], length: usize, pieces: Vec<PayloadPiece>) -> PayloadSpec {
        PayloadSpec {
            digest,
            length,
            pieces,
        }
    }

    pub fn digest(&self) -> &[u8] {
        &self.digest[..]
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn pieces(&self) -> &Vec<PayloadPiece> {
        &self.pieces
    }
}

/// A chunk the reader sends to a scanner. The buffer comes from the pool and
/// is always `buffer_size` long; len counts the valid bytes in it.
#[derive(Debug)]
struct ScanTask {
    offset: usize,
    buf: Vec<u8>,
    len: usize,
}

#[derive(Debug)]
struct ScanResult {
    piece_index: usize,
    piece: PayloadPiece,
}

/// A piece of the content payload which is verifiable with a content digest.
#[derive(Debug, PartialEq, Clone)]
pub struct PayloadPiece {
    /// SHA256 digest of the complete piece.
    digest: [u8; 32],

    /// Length of the piece.
    /// May be < BLOCK_SIZE_BYTES * PIECE_SIZE_BLOCKS if the last piece.
    length: usize,
}

impl PayloadPiece {
    pub fn new(digest: [u8; 32], length: usize) -> PayloadPiece {
        PayloadPiece { digest, length }
    }

    pub fn digest(&self) -> &[u8] {
        &self.digest[..]
    }

    pub fn length(&self) -> usize {
        self.length
    }

    pub fn block_count(&self) -> usize {
        self.length / BLOCK_SIZE_BYTES
            + if !self.length.is_multiple_of(BLOCK_SIZE_BYTES) {
                1
            } else {
                0
            }
    }
}

#[cfg(test)]
mod from_file_tests;

#[cfg(test)]
mod index_payload_tests;

#[cfg(test)]
mod want_have_tests;

#[cfg(test)]
mod tests;
