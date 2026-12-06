//! The per-seat DeepOUCH journal (ADR 0012 §6.4).
//!
//! The gateway writes every outbound wire frame here before the socket sees
//! it, indexed by the service's `seat_seq`. A resync rotates to a new
//! generation file (`gen-<n>.journal`); old generations are never truncated in
//! place. A record is `seat_seq: u64 LE | length: u32 LE | frame bytes`; a
//! torn tail is truncated on open, so a crash cannot make the journal
//! unreadable.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const RECORD_HEADER: usize = 12;
/// Records between checkpoint entries in the sidecar index.
///
/// A login used to read and parse the whole generation twice: once in
/// `latest()` and again in `SeatJournal::open`. A 1.4 GiB journal is ~28.6M
/// records, which measured 0.7-1.5 s of login I/O. The sidecar index bounds
/// the reopen to the records appended since its last entry.
const CHECKPOINT_RECORDS: u64 = 4096;
/// One index entry: the journal offset and the next sequence there.
const INDEX_ENTRY: usize = 16;
/// A journal scan's read size. Bounds the memory a login uses; the old scan
/// read the whole file into one `Vec`.
const SCAN_CHUNK: usize = 1 << 20;

/// A journal failure.
#[derive(Debug)]
pub enum SeatJournalError {
    /// A filesystem operation failed.
    Io {
        /// The path.
        path: PathBuf,
        /// The cause.
        source: io::Error,
    },
    /// The file is not a sequence of contiguous records.
    Corrupt(String),
    /// An append skipped or repeated a sequence.
    OutOfOrder {
        /// The sequence offered.
        seq: u64,
        /// The sequence the journal expected.
        expected: u64,
    },
    /// A replay asked for a sequence the generation does not hold.
    OutOfRange {
        /// The sequence asked for.
        from: u64,
        /// The generation's oldest sequence, when it has one.
        oldest: Option<u64>,
        /// The generation's next sequence.
        next: u64,
    },
}

impl fmt::Display for SeatJournalError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { path, source } => write!(formatter, "{}: {source}", path.display()),
            Self::Corrupt(detail) => write!(formatter, "seat journal is corrupt: {detail}"),
            Self::OutOfOrder { seq, expected } => {
                write!(
                    formatter,
                    "seat journal append seq {seq}, expected {expected}"
                )
            }
            Self::OutOfRange { from, oldest, next } => write!(
                formatter,
                "seat journal replay from {from}, oldest {oldest:?}, next {next}"
            ),
        }
    }
}

impl std::error::Error for SeatJournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

/// One generation of a seat's outbound journal.
#[derive(Debug)]
pub struct SeatJournal {
    path: PathBuf,
    file: File,
    /// The sidecar checkpoint index (`gen-<n>.idx`).
    index: File,
    /// The index's path, for the error messages.
    index_path: PathBuf,
    /// Records appended since the last flush, as `seat_seq | length | frame`.
    ///
    /// The archive writes one block per `pwrite`; the journal's records are
    /// small and frequent (240k/s at 120k orders/s), so writing each one with
    /// its 12-byte header was three syscalls per record. The buffer turns a
    /// `sync_every` batch into one `write_all`.
    write_buf: Vec<u8>,
    oldest: Option<u64>,
    next: u64,
    sync_every: u32,
    unsynced: u32,
    synced: u64,
    /// The journal's length after the last written record.
    end_offset: u64,
    /// The next sequence at the sidecar's last checkpoint.
    checkpointed: u64,
}

impl SeatJournal {
    /// Open (or create) `gen-<generation>.journal` under `directory`.
    ///
    /// # Errors
    ///
    /// [`SeatJournalError`] for an I/O failure or a corrupt record sequence.
    pub fn open(directory: impl AsRef<Path>, generation: u64) -> Result<Self, SeatJournalError> {
        Self::open_with_sync(directory, generation, 1)
    }

    /// The same, syncing every `sync_every` appends; the tail is flushed by
    /// [`Self::sync`] (an acknowledgement forces it).
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_with_sync(
        directory: impl AsRef<Path>,
        generation: u64,
        sync_every: u32,
    ) -> Result<Self, SeatJournalError> {
        let directory = directory.as_ref();
        fs::create_dir_all(directory).map_err(|source| SeatJournalError::Io {
            path: directory.to_path_buf(),
            source,
        })?;
        let path = directory.join(format!("gen-{generation}.journal"));
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| SeatJournalError::Io {
                path: path.clone(),
                source,
            })?;
        let index_path = index_path(&path);
        let mut index = OpenOptions::new()
            .read(true)
            .create(true)
            .append(true)
            .open(&index_path)
            .map_err(|source| SeatJournalError::Io {
                path: index_path.clone(),
                source,
            })?;
        let length = file
            .metadata()
            .map_err(|source| SeatJournalError::Io {
                path: path.clone(),
                source,
            })?
            .len();
        // A matching checkpoint bounds the reopen to the records appended
        // since it. A missing, torn or stale one costs a full scan and is
        // replaced, so the next open is fast again.
        let checkpoint = read_checkpoint(&index, &index_path, length)?;
        let (next, valid) = match checkpoint {
            Some((offset, seq)) => match scan_from(&mut file, &path, offset, Some(seq))? {
                Some(scan) => {
                    if length != scan.1 {
                        file.set_len(scan.1)
                            .map_err(|source| SeatJournalError::Io {
                                path: path.clone(),
                                source,
                            })?;
                    }
                    scan
                }
                None => full_scan(&mut file, &path, &mut index, &index_path, length)?,
            },
            None => full_scan(&mut file, &path, &mut index, &index_path, length)?,
        };
        let oldest = first_seq(&mut file, &path, valid)?;
        file.seek(SeekFrom::End(0))
            .map_err(|source| SeatJournalError::Io {
                path: path.clone(),
                source,
            })?;
        let checkpointed = checkpoint.map_or(next, |(_, seq)| seq);
        Ok(Self {
            path,
            file,
            index,
            index_path,
            write_buf: Vec::new(),
            oldest,
            next,
            sync_every: sync_every.max(1),
            unsynced: 0,
            synced: next.saturating_sub(1),
            end_offset: valid,
            checkpointed,
        })
    }

    /// Open a fresh journal for `generation`, removing any file an earlier
    /// cluster instance left under the same name.
    ///
    /// Generations are assigned by the seat outbox and start again at one with
    /// a fresh engine, while the journal directory outlives the gateway. A
    /// same-generation journal can therefore hold a previous instance's
    /// frames; both seat sessions detect that case and discard it here.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn reset(
        directory: impl AsRef<Path>,
        generation: u64,
        sync_every: u32,
    ) -> Result<Self, SeatJournalError> {
        let directory = directory.as_ref();
        let path = directory.join(format!("gen-{generation}.journal"));
        for stale in [path.clone(), index_path(&path)] {
            match fs::remove_file(&stale) {
                Ok(()) => {}
                Err(source) if source.kind() == io::ErrorKind::NotFound => {}
                Err(source) => {
                    return Err(SeatJournalError::Io {
                        path: stale,
                        source,
                    });
                }
            }
        }
        Self::open_with_sync(directory, generation, sync_every)
    }

    /// The file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The oldest sequence still held, if any frame was written.
    #[must_use]
    pub const fn oldest_seq(&self) -> Option<u64> {
        self.oldest
    }

    /// The next sequence this generation will accept.
    #[must_use]
    pub const fn next_seq(&self) -> u64 {
        self.next
    }

    /// Append one frame and make it durable.
    ///
    /// # Errors
    ///
    /// [`SeatJournalError`] for an out-of-order sequence or an I/O failure.
    pub fn append(&mut self, seat_seq: u64, frame: &[u8]) -> Result<(), SeatJournalError> {
        if seat_seq == 0 {
            return Err(SeatJournalError::OutOfOrder {
                seq: seat_seq,
                expected: self.next,
            });
        }
        if self.oldest.is_none() {
            self.oldest = Some(seat_seq);
            self.next = seat_seq;
        }
        if seat_seq != self.next {
            return Err(SeatJournalError::OutOfOrder {
                seq: seat_seq,
                expected: self.next,
            });
        }
        let length = u32::try_from(frame.len())
            .map_err(|_| SeatJournalError::Corrupt("frame is larger than u32".to_owned()))?;
        self.write_buf.extend_from_slice(&seat_seq.to_le_bytes());
        self.write_buf.extend_from_slice(&length.to_le_bytes());
        self.write_buf.extend_from_slice(frame);
        self.next = seat_seq.saturating_add(1);
        self.unsynced = self.unsynced.saturating_add(1);
        if self.sync_every <= 1 || self.unsynced >= self.sync_every {
            self.sync()?;
        }
        Ok(())
    }

    /// The last sequence known durable.
    #[must_use]
    pub const fn synced_seq(&self) -> u64 {
        self.synced
    }

    /// Flush the unsynced tail.
    ///
    /// # Errors
    ///
    /// [`SeatJournalError`] for an I/O failure.
    pub fn sync(&mut self) -> Result<(), SeatJournalError> {
        if !self.write_buf.is_empty() {
            let written = u64::try_from(self.write_buf.len()).unwrap_or(u64::MAX);
            self.file
                .write_all(&self.write_buf)
                .map_err(|source| SeatJournalError::Io {
                    path: self.path.clone(),
                    source,
                })?;
            self.write_buf.clear();
            self.end_offset = self.end_offset.saturating_add(written);
        }
        if self.unsynced == 0 {
            self.synced = self.synced.max(self.next.saturating_sub(1));
        } else {
            self.file
                .sync_data()
                .map_err(|source| SeatJournalError::Io {
                    path: self.path.clone(),
                    source,
                })?;
            self.unsynced = 0;
            self.synced = self.next.saturating_sub(1);
        }
        // The checkpoint is written after the data is durable, so a crash
        // can only lose the newest entry (a longer scan), never point past
        // durable records. The index itself is not fsynced: that is the same
        // trade.
        if self.next.saturating_sub(self.checkpointed) >= CHECKPOINT_RECORDS {
            self.write_checkpoint()?;
        }
        Ok(())
    }

    /// Append one `(offset, next_seq)` entry to the sidecar index.
    fn write_checkpoint(&mut self) -> Result<(), SeatJournalError> {
        let mut entry = [0_u8; INDEX_ENTRY];
        entry[..8].copy_from_slice(&self.end_offset.to_le_bytes());
        entry[8..].copy_from_slice(&self.next.to_le_bytes());
        self.index
            .write_all(&entry)
            .map_err(|source| SeatJournalError::Io {
                path: self.index_path.clone(),
                source,
            })?;
        self.checkpointed = self.next;
        Ok(())
    }

    /// The raw frames from `from` to the end of this generation.
    ///
    /// # Errors
    ///
    /// [`SeatJournalError::OutOfRange`] when `from` is before the oldest
    /// retained frame or beyond the next sequence.
    pub fn replay(&self, from: u64) -> Result<Vec<u8>, SeatJournalError> {
        if from == self.next {
            return Ok(Vec::new());
        }
        if self.oldest.is_none() || from < self.oldest.unwrap_or(self.next) || from >= self.next {
            return Err(SeatJournalError::OutOfRange {
                from,
                oldest: self.oldest,
                next: self.next,
            });
        }
        let (start, expected) = self.replay_start(from);
        let mut file = File::open(&self.path).map_err(|source| SeatJournalError::Io {
            path: self.path.clone(),
            source,
        })?;
        match read_frames(&mut file, &self.path, start, expected, from)? {
            Some(frames) => Ok(frames),
            // A stale checkpoint: replay from the beginning.
            None => read_frames(&mut file, &self.path, 0, self.oldest, from)?.ok_or_else(|| {
                SeatJournalError::Corrupt("the journal start does not match its index".to_owned())
            }),
        }
    }

    /// The newest checkpoint at or before `from`, or the start when there is
    /// no usable one.
    fn replay_start(&self, from: u64) -> (u64, Option<u64>) {
        let Ok(entries) = fs::read(&self.index_path) else {
            return (0, self.oldest);
        };
        let usable = entries.len() - entries.len() % INDEX_ENTRY;
        let mut chosen = None;
        let mut offset = 0_usize;
        while offset + INDEX_ENTRY <= usable {
            let position =
                u64::from_le_bytes(entries[offset..offset + 8].try_into().expect("eight bytes"));
            let seq = u64::from_le_bytes(
                entries[offset + 8..offset + INDEX_ENTRY]
                    .try_into()
                    .expect("eight bytes"),
            );
            if seq > from {
                break;
            }
            chosen = Some((position, seq));
            offset += INDEX_ENTRY;
        }
        chosen.map_or((0, self.oldest), |(position, seq)| (position, Some(seq)))
    }
}

impl Drop for SeatJournal {
    /// Put the unsynced tail in the file before the process buffer goes.
    ///
    /// The file content is what a later `open`/`latest` scans; a graceful
    /// session close must not leave appended records only in this buffer. The
    /// durability is still the acknowledgement's business (`sync`), so this is
    /// a write, not a `sync_data`.
    fn drop(&mut self) {
        if !self.write_buf.is_empty() {
            let _ = self.file.write_all(&self.write_buf);
            self.write_buf.clear();
        }
    }
}

/// The newest generation under `directory` and its last journaled sequence.
///
/// `None` means the seat has no journal yet (a fresh gateway). A torn tail is
/// repaired by [`SeatJournal::open`] on the way.
///
/// # Errors
///
/// [`SeatJournalError`] for a directory that cannot be read or a latest file
/// that cannot be opened.
pub fn latest(directory: impl AsRef<Path>) -> Result<Option<(u64, u64)>, SeatJournalError> {
    let directory = directory.as_ref();
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(SeatJournalError::Io {
                path: directory.to_path_buf(),
                source,
            });
        }
    };
    let mut newest: Option<u64> = None;
    for entry in entries {
        let entry = entry.map_err(|source| SeatJournalError::Io {
            path: directory.to_path_buf(),
            source,
        })?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(generation) = name
            .strip_prefix("gen-")
            .and_then(|rest| rest.strip_suffix(".journal"))
            .and_then(|digits| digits.parse::<u64>().ok())
        else {
            continue;
        };
        newest = Some(newest.map_or(generation, |current| current.max(generation)));
    }
    let Some(generation) = newest else {
        return Ok(None);
    };
    let journal = SeatJournal::open(directory, generation)?;
    let last = journal
        .oldest_seq()
        .map_or(0, |_| journal.next_seq().saturating_sub(1));
    Ok(Some((generation, last)))
}

/// The sidecar index next to a journal file.
fn index_path(journal: &Path) -> PathBuf {
    journal.with_extension("idx")
}

/// The newest usable checkpoint: `(journal offset, next sequence there)`.
fn read_checkpoint(
    index: &File,
    index_path: &Path,
    journal_len: u64,
) -> Result<Option<(u64, u64)>, SeatJournalError> {
    let len = index
        .metadata()
        .map_err(|source| SeatJournalError::Io {
            path: index_path.to_path_buf(),
            source,
        })?
        .len();
    // A torn last entry is ignored; the last complete one is used.
    let usable = len - len % INDEX_ENTRY as u64;
    if usable < INDEX_ENTRY as u64 {
        return Ok(None);
    }
    let mut buffer = [0_u8; INDEX_ENTRY];
    let mut reader = index;
    reader
        .seek(SeekFrom::Start(usable - INDEX_ENTRY as u64))
        .map_err(|source| SeatJournalError::Io {
            path: index_path.to_path_buf(),
            source,
        })?;
    reader
        .read_exact(&mut buffer)
        .map_err(|source| SeatJournalError::Io {
            path: index_path.to_path_buf(),
            source,
        })?;
    let offset = u64::from_le_bytes(buffer[..8].try_into().expect("eight bytes"));
    let seq = u64::from_le_bytes(buffer[8..].try_into().expect("eight bytes"));
    if seq == 0 || offset > journal_len {
        return Ok(None);
    }
    Ok(Some((offset, seq)))
}

/// Replace the index with one checkpoint at `(offset, seq)`.
fn rewrite_checkpoint(
    index: &mut File,
    index_path: &Path,
    offset: u64,
    seq: u64,
) -> Result<(), SeatJournalError> {
    index.set_len(0).map_err(|source| SeatJournalError::Io {
        path: index_path.to_path_buf(),
        source,
    })?;
    let mut entry = [0_u8; INDEX_ENTRY];
    entry[..8].copy_from_slice(&offset.to_le_bytes());
    entry[8..].copy_from_slice(&seq.to_le_bytes());
    index
        .write_all(&entry)
        .map_err(|source| SeatJournalError::Io {
            path: index_path.to_path_buf(),
            source,
        })
}

/// Scan the whole journal, truncate a torn tail and leave a fresh checkpoint.
fn full_scan(
    file: &mut File,
    path: &Path,
    index: &mut File,
    index_path: &Path,
    length: u64,
) -> Result<(u64, u64), SeatJournalError> {
    let (next, valid) =
        scan_from(file, path, 0, None)?.expect("a full scan always returns a result");
    if length != valid {
        file.set_len(valid).map_err(|source| SeatJournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    }
    rewrite_checkpoint(index, index_path, valid, next)?;
    Ok((next, valid))
}

/// Scan records from `start`, optionally expecting the first sequence.
///
/// `Ok(None)` means the checkpoint's sequence did not match the record at its
/// offset; the caller falls back to [`full_scan`]. `Ok(Some((next, valid)))`
/// is the next sequence to append and the offset after the last complete
/// record (a torn tail is left beyond `valid`).
fn scan_from(
    file: &mut File,
    path: &Path,
    start: u64,
    expected: Option<u64>,
) -> Result<Option<(u64, u64)>, SeatJournalError> {
    file.seek(SeekFrom::Start(start))
        .map_err(|source| SeatJournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    let mut next = expected.unwrap_or(1);
    let mut valid = start;
    let mut expecting = expected;
    let mut saw_record = false;
    // A record is an OUCH frame (well under a kilobyte); a chunk this size
    // always holds many of them. A larger record than the chunk is treated
    // as a torn tail, which the truncation below repairs.
    let mut buffer = vec![0_u8; SCAN_CHUNK];
    let mut filled = 0_usize;
    let mut consumed = 0_usize;
    loop {
        while consumed + RECORD_HEADER <= filled {
            let seq = u64::from_le_bytes(
                buffer[consumed..consumed + 8]
                    .try_into()
                    .expect("eight bytes"),
            );
            let length = u32::from_le_bytes(
                buffer[consumed + 8..consumed + RECORD_HEADER]
                    .try_into()
                    .expect("four bytes"),
            ) as usize;
            let end = consumed
                .saturating_add(RECORD_HEADER)
                .saturating_add(length);
            if end > filled {
                break;
            }
            if let Some(want) = expecting {
                if seq != want {
                    return Ok(None);
                }
                expecting = None;
            }
            let first = !saw_record;
            saw_record = true;
            if first {
                next = seq;
            }
            if seq != next {
                return Err(SeatJournalError::Corrupt(format!(
                    "sequence {seq}, expected {next}"
                )));
            }
            next = seq.saturating_add(1);
            valid = valid.saturating_add((RECORD_HEADER + length) as u64);
            consumed = end;
        }
        if consumed > 0 {
            buffer.copy_within(consumed..filled, 0);
            filled -= consumed;
            consumed = 0;
        }
        let read = file
            .read(&mut buffer[filled..])
            .map_err(|source| SeatJournalError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    Ok(Some((next, valid)))
}

/// The first record's sequence, read from the head in O(1).
fn first_seq(file: &mut File, path: &Path, valid: u64) -> Result<Option<u64>, SeatJournalError> {
    if valid < RECORD_HEADER as u64 {
        return Ok(None);
    }
    let mut header = [0_u8; RECORD_HEADER];
    file.seek(SeekFrom::Start(0))
        .map_err(|source| SeatJournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    file.read_exact(&mut header)
        .map_err(|source| SeatJournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    Ok(Some(u64::from_le_bytes(
        header[..8].try_into().expect("eight bytes"),
    )))
}

/// Read the frames from `from` onward, starting at `start`.
///
/// `Ok(None)` means the checkpoint did not match; the caller replays from the
/// beginning. The output is only the frames the caller asked for, so a replay
/// from a middle sequence does not read (or hold) the whole generation.
fn read_frames(
    file: &mut File,
    path: &Path,
    start: u64,
    expected: Option<u64>,
    from: u64,
) -> Result<Option<Vec<u8>>, SeatJournalError> {
    file.seek(SeekFrom::Start(start))
        .map_err(|source| SeatJournalError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    let mut expecting = expected;
    let mut saw_record = false;
    let mut out = Vec::new();
    let mut buffer = vec![0_u8; SCAN_CHUNK];
    let mut filled = 0_usize;
    let mut consumed = 0_usize;
    loop {
        while consumed + RECORD_HEADER <= filled {
            let seq = u64::from_le_bytes(
                buffer[consumed..consumed + 8]
                    .try_into()
                    .expect("eight bytes"),
            );
            let length = u32::from_le_bytes(
                buffer[consumed + 8..consumed + RECORD_HEADER]
                    .try_into()
                    .expect("four bytes"),
            ) as usize;
            let end = consumed
                .saturating_add(RECORD_HEADER)
                .saturating_add(length);
            if end > filled {
                break;
            }
            if let Some(want) = expecting {
                if seq != want {
                    return Ok(None);
                }
                expecting = None;
            }
            saw_record = true;
            if seq >= from {
                out.extend_from_slice(&buffer[consumed + RECORD_HEADER..end]);
            }
            consumed = end;
        }
        if consumed > 0 {
            buffer.copy_within(consumed..filled, 0);
            filled -= consumed;
            consumed = 0;
        }
        let read = file
            .read(&mut buffer[filled..])
            .map_err(|source| SeatJournalError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    if expecting.is_some() && !saw_record {
        // A checkpoint at the end of the file cannot answer a replay that
        // still expects records.
        return Ok(None);
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT: AtomicU64 = AtomicU64::new(0);

    fn directory() -> PathBuf {
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("deepbook-seat-journal-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        path
    }

    #[test]
    fn append_replay_and_reopen() {
        let directory = directory();
        {
            let mut journal = SeatJournal::open(&directory, 1).expect("open");
            assert_eq!(journal.oldest_seq(), None);
            assert_eq!(journal.next_seq(), 1);
            journal.append(5, b"aaaa").expect("append");
            journal.append(6, b"bb").expect("append");
            assert_eq!(journal.oldest_seq(), Some(5));
            assert_eq!(journal.next_seq(), 7);
            assert_eq!(journal.replay(5).expect("replay"), b"aaaabb");
            assert_eq!(journal.replay(6).expect("replay"), b"bb");
            assert_eq!(journal.replay(7).expect("replay"), b"");
            assert!(matches!(
                journal.replay(4),
                Err(SeatJournalError::OutOfRange { .. })
            ));
            assert!(matches!(
                journal.replay(8),
                Err(SeatJournalError::OutOfRange { .. })
            ));
        }
        let journal = SeatJournal::open(&directory, 1).expect("reopen");
        assert_eq!(journal.oldest_seq(), Some(5));
        assert_eq!(journal.next_seq(), 7);
        assert_eq!(journal.replay(5).expect("replay"), b"aaaabb");
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn a_torn_tail_is_truncated_on_open() {
        let directory = directory();
        {
            let mut journal = SeatJournal::open(&directory, 1).expect("open");
            journal.append(1, b"good").expect("append");
        }
        let path = directory.join("gen-1.journal");
        let mut file = OpenOptions::new().append(true).open(&path).expect("append");
        file.write_all(&2_u64.to_le_bytes()).expect("seq");
        file.write_all(&9_u32.to_le_bytes()).expect("length");
        file.write_all(b"bad").expect("short frame");
        drop(file);

        let mut journal = SeatJournal::open(&directory, 1).expect("reopen");
        assert_eq!(journal.next_seq(), 2);
        journal.append(2, b"ok").expect("append after repair");
        assert_eq!(journal.replay(1).expect("replay"), b"goodok");
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn out_of_order_appends_are_refused() {
        let directory = directory();
        let mut journal = SeatJournal::open(&directory, 1).expect("open");
        journal.append(1, b"a").expect("append");
        assert!(matches!(
            journal.append(3, b"b"),
            Err(SeatJournalError::OutOfOrder { .. })
        ));
        assert!(matches!(
            journal.append(0, b"b"),
            Err(SeatJournalError::OutOfOrder { .. })
        ));
        let _ = fs::remove_dir_all(&directory);
    }

    fn write_records(directory: &Path, count: u64) -> String {
        let mut expected = String::new();
        let mut journal = SeatJournal::open_with_sync(directory, 1, 64).expect("open with sync");
        for seq in 1..=count {
            let frame = format!("f{seq}");
            journal.append(seq, frame.as_bytes()).expect("append");
            expected.push_str(&frame);
        }
        expected
    }

    #[test]
    fn a_checkpoint_round_trips_a_reopen() {
        let directory = directory();
        let expected = write_records(&directory, 10_000);
        let journal = SeatJournal::open(&directory, 1).expect("reopen");
        assert_eq!(journal.oldest_seq(), Some(1));
        assert_eq!(journal.next_seq(), 10_001);
        assert_eq!(journal.replay(1).expect("replay"), expected.as_bytes());
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn latest_reports_the_generation_and_last_sequence() {
        let directory = directory();
        write_records(&directory, 5_000);
        assert_eq!(latest(&directory).expect("latest"), Some((1, 5_000)));
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn a_stale_checkpoint_falls_back_to_the_whole_journal() {
        let directory = directory();
        let expected = write_records(&directory, 10_000);
        let index_path = index_path(&directory.join("gen-1.journal"));
        let mut index = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&index_path)
            .expect("index");
        let len = index.metadata().expect("metadata").len();
        // Point the last checkpoint at the head with a sequence the head
        // does not hold.
        index
            .seek(SeekFrom::Start(len - INDEX_ENTRY as u64))
            .expect("seek");
        let mut bogus = [0_u8; INDEX_ENTRY];
        bogus[8..].copy_from_slice(&999_999_u64.to_le_bytes());
        index.write_all(&bogus).expect("bogus checkpoint");
        drop(index);

        let journal = SeatJournal::open(&directory, 1).expect("reopen");
        assert_eq!(journal.oldest_seq(), Some(1));
        assert_eq!(journal.next_seq(), 10_001);
        assert_eq!(journal.replay(1).expect("replay"), expected.as_bytes());
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn a_torn_index_is_ignored() {
        let directory = directory();
        let expected = write_records(&directory, 10_000);
        let index_path = index_path(&directory.join("gen-1.journal"));
        let mut index = OpenOptions::new()
            .append(true)
            .open(&index_path)
            .expect("index");
        index.write_all(b"torn!").expect("torn entry");
        drop(index);

        let journal = SeatJournal::open(&directory, 1).expect("reopen");
        assert_eq!(journal.next_seq(), 10_001);
        assert_eq!(journal.replay(1).expect("replay"), expected.as_bytes());
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn replay_from_a_checkpoint_matches_the_frames_asked_for() {
        let directory = directory();
        let _ = write_records(&directory, 10_000);
        let journal = SeatJournal::open(&directory, 1).expect("reopen");
        let expected: String = (9_000..=10_000).map(|seq| format!("f{seq}")).collect();
        assert_eq!(journal.replay(9_000).expect("replay"), expected.as_bytes());
        let _ = fs::remove_dir_all(&directory);
    }

    #[test]
    fn reset_removes_the_journal_and_its_index() {
        let directory = directory();
        let _ = write_records(&directory, 5_000);
        let index_path = index_path(&directory.join("gen-1.journal"));
        assert!(index_path.exists());
        let journal = SeatJournal::reset(&directory, 1, 64).expect("reset");
        let entries = fs::read(&index_path).expect("index");
        assert_eq!(
            entries.len(),
            INDEX_ENTRY,
            "the reset kept the old checkpoints"
        );
        assert_eq!(
            u64::from_le_bytes(entries[..8].try_into().expect("eight bytes")),
            0
        );
        assert_eq!(
            u64::from_le_bytes(entries[8..].try_into().expect("eight bytes")),
            1
        );
        assert_eq!(journal.oldest_seq(), None);
        assert_eq!(journal.next_seq(), 1);
        let _ = fs::remove_dir_all(&directory);
    }
}
