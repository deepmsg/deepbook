//! The consensus module's `recording.log`, read without touching it.
//!
//! The file maps each leadership term and snapshot to an archive recording.
//! Its format is the reference's (`RecordingLog.java`): an append-only run of
//! 64-byte-aligned entries with no header, magic or version. The fixed part is
//! 48 bytes; a standby snapshot appends a 4-byte length and an endpoint.
//!
//! ```text
//! +0   recordingId            i64
//! +8   leadershipTermId       i64
//! +16  termBaseLogPosition    i64
//! +24  logPosition            i64   (-1 while uncommitted)
//! +32  timestamp              i64
//! +40  serviceId              i32   (-1 for the consensus module)
//! +44  entryType              i32   0 TERM, 1 SNAPSHOT, 2 STANDBY_SNAPSHOT,
//!                                   bit 31 = INVALID
//! +48  endpointLength         i32   (STANDBY_SNAPSHOT only)
//! +52  archiveEndpoint        ascii (STANDBY_SNAPSHOT only)
//! ```
//!
//! deepmsg's own reader opens the file read-write and creates it when absent.
//! A sink must never create or rewrite a consensus file, so this parser is
//! deliberately read-only and opens only for reading.

use std::fs;
use std::io;
use std::path::Path;

/// `ConsensusModuleAgent.CONSENSUS_MODULE_SERVICE_ID`.
pub const CONSENSUS_MODULE_SERVICE_ID: i32 = -1;
/// `Aeron.NULL_POSITION`.
pub const NULL_POSITION: i64 = -1;
/// `RecordingLog.ENTRY_TYPE_TERM`.
pub const ENTRY_TYPE_TERM: i32 = 0;
/// `RecordingLog.ENTRY_TYPE_SNAPSHOT`.
pub const ENTRY_TYPE_SNAPSHOT: i32 = 1;
/// `RecordingLog.ENTRY_TYPE_STANDBY_SNAPSHOT`.
pub const ENTRY_TYPE_STANDBY_SNAPSHOT: i32 = 2;

const INVALID_FLAG: i32 = 1 << 31;
const RECORD_ALIGNMENT: usize = 64;
const ENDPOINT_OFFSET: usize = 48;
const MAX_ENTRY_LENGTH: usize = 4096;
/// `RecordingLog.FILENAME`.
pub const FILENAME: &str = "recording.log";

/// One entry, as it appears on disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    /// The recording that holds this term or snapshot.
    pub recording_id: i64,
    /// The leadership term.
    pub leadership_term_id: i64,
    /// The log position the term starts at.
    pub term_base_log_position: i64,
    /// The log position at commit, or -1 while uncommitted.
    pub log_position: i64,
    /// Epoch milliseconds.
    pub timestamp: i64,
    /// The service, or [`CONSENSUS_MODULE_SERVICE_ID`] for the module itself.
    pub service_id: i32,
    /// One of the three `ENTRY_TYPE_*` values, without the invalid flag.
    pub entry_type: i32,
    /// Whether the entry is still trusted.
    pub valid: bool,
}

impl Entry {
    /// Whether this is a valid TERM entry.
    #[must_use]
    pub const fn is_term(&self) -> bool {
        self.valid && self.entry_type == ENTRY_TYPE_TERM
    }

    /// Whether this is a valid snapshot of either kind.
    #[must_use]
    pub const fn is_snapshot(&self) -> bool {
        self.valid
            && (self.entry_type == ENTRY_TYPE_SNAPSHOT
                || self.entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT)
    }
}

/// Read every whole entry in file order.
///
/// A file that ends mid-entry is read up to its last whole entry, which is what
/// the reference's `while (read == ENTRY_LENGTH)` does.
///
/// # Errors
///
/// The file cannot be read.
pub fn read(path: &Path) -> io::Result<Vec<Entry>> {
    let bytes = fs::read(path)?;
    Ok(parse(&bytes))
}

/// Parse the entries out of a `recording.log` image.
#[must_use]
pub fn parse(bytes: &[u8]) -> Vec<Entry> {
    let mut entries = Vec::new();
    let mut position = 0_usize;
    while position + ENDPOINT_OFFSET <= bytes.len() {
        let fixed = &bytes[position..position + ENDPOINT_OFFSET];
        let entry_type_raw = i32::from_le_bytes(fixed[44..48].try_into().expect("four bytes"));
        let valid = entry_type_raw & INVALID_FLAG == 0;
        let entry_type = entry_type_raw & !INVALID_FLAG;
        let length = if valid && entry_type == ENTRY_TYPE_STANDBY_SNAPSHOT {
            if position + ENDPOINT_OFFSET + 4 > bytes.len() {
                break;
            }
            let endpoint_length = i32::from_le_bytes(
                bytes[position + ENDPOINT_OFFSET..position + ENDPOINT_OFFSET + 4]
                    .try_into()
                    .expect("four bytes"),
            );
            if endpoint_length < 0 {
                break;
            }
            ENDPOINT_OFFSET
                .saturating_add(4)
                .saturating_add(endpoint_length as usize)
        } else {
            ENDPOINT_OFFSET
        };
        if length > MAX_ENTRY_LENGTH {
            break;
        }
        let step = length.next_multiple_of(RECORD_ALIGNMENT);
        if step == 0 || position + step > bytes.len() {
            break;
        }
        let entry = Entry {
            recording_id: i64::from_le_bytes(fixed[0..8].try_into().expect("eight bytes")),
            leadership_term_id: i64::from_le_bytes(fixed[8..16].try_into().expect("eight bytes")),
            term_base_log_position: i64::from_le_bytes(
                fixed[16..24].try_into().expect("eight bytes"),
            ),
            log_position: i64::from_le_bytes(fixed[24..32].try_into().expect("eight bytes")),
            timestamp: i64::from_le_bytes(fixed[32..40].try_into().expect("eight bytes")),
            service_id: i32::from_le_bytes(fixed[40..44].try_into().expect("four bytes")),
            entry_type,
            valid,
        };
        entries.push(entry);
        position += step;
    }
    entries
}

/// The valid TERM entries, oldest first.
///
/// The on-disk order is not logical order: an append can back-fill a term, so
/// the caller gets the sorted view.
#[must_use]
pub fn terms(entries: &[Entry]) -> Vec<Entry> {
    let mut terms: Vec<Entry> = entries
        .iter()
        .filter(|entry| entry.is_term())
        .cloned()
        .collect();
    terms.sort_by_key(|entry| (entry.leadership_term_id, entry.term_base_log_position));
    terms
}

/// The newest valid snapshot of `service_id`, by log position and then term.
///
/// `service_id` is the service's own id; the consensus module's snapshots are
/// written with [`CONSENSUS_MODULE_SERVICE_ID`] and must not be picked.
#[must_use]
pub fn latest_snapshot(entries: &[Entry], service_id: i32) -> Option<Entry> {
    entries
        .iter()
        .filter(|entry| entry.is_snapshot() && entry.service_id == service_id)
        .max_by_key(|entry| (entry.log_position, entry.leadership_term_id))
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(
        recording_id: i64,
        term: i64,
        base: i64,
        committed: i64,
        service_id: i32,
        entry_type: i32,
        valid: bool,
    ) -> Vec<u8> {
        let mut bytes = vec![0_u8; RECORD_ALIGNMENT];
        bytes[0..8].copy_from_slice(&recording_id.to_le_bytes());
        bytes[8..16].copy_from_slice(&term.to_le_bytes());
        bytes[16..24].copy_from_slice(&base.to_le_bytes());
        bytes[24..32].copy_from_slice(&committed.to_le_bytes());
        bytes[32..40].copy_from_slice(&0_i64.to_le_bytes());
        bytes[40..44].copy_from_slice(&service_id.to_le_bytes());
        let raw = if valid {
            entry_type
        } else {
            entry_type | INVALID_FLAG
        };
        bytes[44..48].copy_from_slice(&raw.to_le_bytes());
        bytes
    }

    #[test]
    fn entries_are_read_in_order() {
        let mut bytes = entry(
            7,
            1,
            0,
            100,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
            true,
        );
        bytes.extend(entry(8, 1, 0, 100, 0, ENTRY_TYPE_SNAPSHOT, true));
        bytes.extend(entry(
            9,
            2,
            100,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
            true,
        ));
        let entries = parse(&bytes);
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].recording_id, 7);
        assert_eq!(entries[1].service_id, 0);
        assert_eq!(entries[2].leadership_term_id, 2);
        assert_eq!(entries[2].log_position, NULL_POSITION);
    }

    #[test]
    fn invalid_entries_are_not_terms_or_snapshots() {
        let bytes = entry(7, 1, 0, 100, 0, ENTRY_TYPE_TERM, false);
        let entries = parse(&bytes);
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].valid);
        assert!(!entries[0].is_term());
    }

    #[test]
    fn the_newest_snapshot_of_the_service_wins() {
        let mut bytes = entry(8, 1, 0, 100, 0, ENTRY_TYPE_SNAPSHOT, true);
        bytes.extend(entry(
            9,
            1,
            0,
            100,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_SNAPSHOT,
            true,
        ));
        bytes.extend(entry(10, 2, 100, 200, 0, ENTRY_TYPE_SNAPSHOT, true));
        let entries = parse(&bytes);
        let latest = latest_snapshot(&entries, 0).expect("a snapshot");
        assert_eq!(latest.recording_id, 10);
        assert_eq!(latest.log_position, 200);
    }

    #[test]
    fn terms_are_sorted_by_term() {
        let mut bytes = entry(
            10,
            2,
            100,
            200,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
            true,
        );
        bytes.extend(entry(
            7,
            1,
            0,
            100,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
            true,
        ));
        let entries = parse(&bytes);
        let terms = terms(&entries);
        assert_eq!(terms[0].leadership_term_id, 1);
        assert_eq!(terms[1].leadership_term_id, 2);
    }

    #[test]
    fn a_file_that_ends_mid_entry_keeps_whole_entries() {
        let mut bytes = entry(7, 1, 0, 100, 0, ENTRY_TYPE_TERM, true);
        bytes.truncate(40);
        assert!(parse(&bytes).is_empty());
    }
}
