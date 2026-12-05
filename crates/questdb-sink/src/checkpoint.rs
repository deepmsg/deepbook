//! The projection checkpoint: where the last acknowledged batch ended.
//!
//! Two 64-byte slots, written alternately, so a write torn by a crash leaves
//! the previous slot readable. The last four bytes are a CRC-32C over the rest
//! of the slot; a reader takes the highest sequence number whose magic and CRC
//! both check out.
//!
//! The checkpoint is an efficiency marker, not a correctness one: the replay
//! is deterministic, so re-projecting a window that was already flushed
//! produces the same rows and QuestDB's `DEDUP UPSERT` keeps one of each. A
//! lost or stale slot costs a little extra work, never a wrong row.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

/// The slot size; the file is exactly two of these.
pub const SLOT_LENGTH: usize = 64;
const MAGIC: u32 = 0x4B51_384D; // "M8QK" little-endian
const VERSION: u16 = 1;
const CRC_OFFSET: usize = 56;

/// The high-water marks a batch leaves behind.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Marks {
    /// The highest command position in the flushed order rows, or -1.
    pub log_pos: i64,
    /// The highest event index at `log_pos`.
    pub event_seq: u32,
    /// The highest market-data sequence in the flushed market rows.
    pub md_seq: u64,
}

impl Marks {
    /// No rows flushed yet.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            log_pos: -1,
            event_seq: 0,
            md_seq: 0,
        }
    }

    /// Whether a fill / order row at `(log_pos, event_seq)` is already flushed.
    #[must_use]
    pub const fn covers_order(&self, log_pos: i64, event_seq: u32) -> bool {
        log_pos < self.log_pos || (log_pos == self.log_pos && event_seq <= self.event_seq)
    }

    /// Whether a market row at `md_seq` is already flushed.
    #[must_use]
    pub const fn covers_market(&self, md_seq: u64) -> bool {
        md_seq <= self.md_seq
    }

    /// Take the maximum of each mark.
    pub fn observe_order(&mut self, log_pos: i64, event_seq: u32) {
        if log_pos > self.log_pos || (log_pos == self.log_pos && event_seq > self.event_seq) {
            self.log_pos = log_pos;
            self.event_seq = event_seq;
        }
    }

    /// Take the maximum market mark.
    pub fn observe_market(&mut self, md_seq: u64) {
        self.md_seq = self.md_seq.max(md_seq);
    }
}

/// The checkpoint file, and the slot the next write goes to.
pub struct Checkpoint {
    file: File,
    next_slot: usize,
    sequence: u64,
    marks: Marks,
}

impl Checkpoint {
    /// Open the checkpoint, creating it when absent, and read its marks.
    ///
    /// # Errors
    ///
    /// The file cannot be opened, read or created.
    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let (next_slot, sequence, marks) = read_slots(&file)?;
        Ok(Self {
            file,
            next_slot,
            sequence,
            marks,
        })
    }

    /// The marks of the last acknowledged batch.
    #[must_use]
    pub const fn marks(&self) -> Marks {
        self.marks
    }

    /// Publish new marks in the slot the last write did not use.
    ///
    /// The marks are always taken as the maximum of the old and the new, so a
    /// caller that replays a window cannot move the checkpoint backwards.
    ///
    /// # Errors
    ///
    /// The slot cannot be written.
    pub fn advance(&mut self, update: Marks) -> io::Result<()> {
        let mut merged = update;
        merged.observe_order(self.marks.log_pos, self.marks.event_seq);
        merged.observe_market(self.marks.md_seq);
        let sequence = self.sequence.saturating_add(1);
        let slot = encode(sequence, merged);
        self.file
            .seek(SeekFrom::Start((self.next_slot * SLOT_LENGTH) as u64))?;
        self.file.write_all(&slot)?;
        self.file.flush()?;
        self.sequence = sequence;
        self.marks = merged;
        self.next_slot ^= 1;
        Ok(())
    }
}

/// Read both slots and answer which one to write next, and its marks.
fn read_slots(file: &File) -> io::Result<(usize, u64, Marks)> {
    let mut slots = [0_u8; SLOT_LENGTH * 2];
    let mut read = 0;
    let mut reader = file;
    // A short file is fine: a slot that was never written reads as zeros and
    // fails the magic check.
    loop {
        let count = reader.read(&mut slots[read..])?;
        if count == 0 || read + count == slots.len() {
            break;
        }
        read += count;
    }

    let mut best: Option<(u64, Marks, usize)> = None;
    for (index, slot) in slots.chunks_exact(SLOT_LENGTH).enumerate() {
        if let Some((sequence, marks)) = decode(slot)
            && best.is_none_or(|(best_sequence, _, _)| best_sequence < sequence)
        {
            best = Some((sequence, marks, index));
        }
    }
    match best {
        Some((sequence, marks, index)) => Ok((index ^ 1, sequence, marks)),
        None => Ok((0, 0, Marks::empty())),
    }
}

/// Encode one slot.
fn encode(sequence: u64, marks: Marks) -> [u8; SLOT_LENGTH] {
    let mut slot = [0_u8; SLOT_LENGTH];
    slot[0..4].copy_from_slice(&MAGIC.to_le_bytes());
    slot[4..6].copy_from_slice(&VERSION.to_le_bytes());
    slot[8..16].copy_from_slice(&sequence.to_le_bytes());
    slot[16..24].copy_from_slice(&marks.log_pos.to_le_bytes());
    slot[24..28].copy_from_slice(&marks.event_seq.to_le_bytes());
    let md_seq = marks.md_seq;
    slot[32..40].copy_from_slice(&md_seq.to_le_bytes());
    let crc = crc32c::crc32c(&slot[..CRC_OFFSET]);
    slot[CRC_OFFSET..CRC_OFFSET + 4].copy_from_slice(&crc.to_le_bytes());
    slot
}

/// Decode one slot, or `None` for a blank, foreign or torn one.
fn decode(slot: &[u8]) -> Option<(u64, Marks)> {
    let magic = u32::from_le_bytes(slot[0..4].try_into().ok()?);
    if magic != MAGIC {
        return None;
    }
    let version = u16::from_le_bytes(slot[4..6].try_into().ok()?);
    if version != VERSION {
        return None;
    }
    let expected = u32::from_le_bytes(slot[CRC_OFFSET..CRC_OFFSET + 4].try_into().ok()?);
    if crc32c::crc32c(&slot[..CRC_OFFSET]) != expected {
        return None;
    }
    Some((
        u64::from_le_bytes(slot[8..16].try_into().ok()?),
        Marks {
            log_pos: i64::from_le_bytes(slot[16..24].try_into().ok()?),
            event_seq: u32::from_le_bytes(slot[24..28].try_into().ok()?),
            md_seq: u64::from_le_bytes(slot[32..40].try_into().ok()?),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "deepbook-m8-checkpoint-{}-{name}",
            std::process::id()
        ))
    }

    #[test]
    fn a_fresh_file_is_empty() {
        let path = temp_path("fresh");
        let _ = std::fs::remove_file(&path);
        let checkpoint = Checkpoint::open(&path).expect("open");
        assert_eq!(checkpoint.marks(), Marks::empty());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn the_latest_valid_slot_wins() {
        let path = temp_path("latest");
        let _ = std::fs::remove_file(&path);
        {
            let mut checkpoint = Checkpoint::open(&path).expect("open");
            checkpoint
                .advance(Marks {
                    log_pos: 10,
                    event_seq: 1,
                    md_seq: 4,
                })
                .expect("advance");
            checkpoint
                .advance(Marks {
                    log_pos: 20,
                    event_seq: 2,
                    md_seq: 9,
                })
                .expect("advance");
        }
        let reopened = Checkpoint::open(&path).expect("reopen");
        assert_eq!(
            reopened.marks(),
            Marks {
                log_pos: 20,
                event_seq: 2,
                md_seq: 9
            }
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_torn_slot_does_not_lose_the_previous_one() {
        let path = temp_path("torn");
        let _ = std::fs::remove_file(&path);
        {
            let mut checkpoint = Checkpoint::open(&path).expect("open");
            checkpoint
                .advance(Marks {
                    log_pos: 10,
                    event_seq: 1,
                    md_seq: 4,
                })
                .expect("advance");
        }
        // Damage the second slot's CRC.
        {
            let file = OpenOptions::new().write(true).open(&path).expect("open");
            file.set_len(SLOT_LENGTH as u64).expect("truncate");
        }
        let reopened = Checkpoint::open(&path).expect("reopen");
        assert_eq!(reopened.marks().log_pos, 10);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn marks_never_move_backwards() {
        let mut marks = Marks {
            log_pos: 10,
            event_seq: 3,
            md_seq: 4,
        };
        marks.observe_order(9, 99);
        assert_eq!((marks.log_pos, marks.event_seq), (10, 3));
        marks.observe_order(10, 2);
        assert_eq!((marks.log_pos, marks.event_seq), (10, 3));
        marks.observe_order(10, 4);
        assert_eq!((marks.log_pos, marks.event_seq), (10, 4));
        marks.observe_market(3);
        assert_eq!(marks.md_seq, 4);
    }
}
