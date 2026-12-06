//! Driving the recorded log into the engine and out to QuestDB.
//!
//! One `LogEvent` at a time: session open/close maintain the gating set, a
//! session message is applied by the engine, and each event it produced is
//! advanced through the market-data mirror and projected. Control frames only
//! move the position; the adapter has already done that before handing the
//! event over.

use deepbook_engine_cluster::EngineService;
use deepbook_engine_core::Event;
use deepbook_types::Seq;
use deepmsg_cluster_service::log_adapter::{LogEvent, LogHandler, LogMessage};
use deepmsg_cluster_service::{ContainerError, SessionId};
use deepmsg_codec_cluster::cluster_time_unit::ClusterTimeUnit;

use crate::batcher::Batcher;
use crate::mapper::Mapper;
use crate::recording_log::{self, Entry};

/// The handler the replay drives.
pub struct ReplayHandler<'a> {
    service: &'a mut EngineService,
    mapper: &'a mut Mapper,
    batcher: &'a mut Batcher,
    events: Vec<Event>,
    time_unit: ClusterTimeUnit,
    last_ts_ns: i64,
    messages: u64,
    events_projected: u64,
}

impl<'a> ReplayHandler<'a> {
    /// Build a handler over an engine, a mapper and a batcher.
    #[must_use]
    pub fn new(
        service: &'a mut EngineService,
        mapper: &'a mut Mapper,
        batcher: &'a mut Batcher,
    ) -> Self {
        Self {
            service,
            mapper,
            batcher,
            events: Vec::with_capacity(64),
            time_unit: ClusterTimeUnit::NANOS,
            last_ts_ns: 0,
            messages: 0,
            events_projected: 0,
        }
    }

    /// How many session messages were applied.
    #[must_use]
    pub const fn messages(&self) -> u64 {
        self.messages
    }

    /// How many engine events were projected.
    #[must_use]
    pub const fn events_projected(&self) -> u64 {
        self.events_projected
    }

    /// Flush the last partial batch.
    ///
    /// # Errors
    ///
    /// The server rejected the batch and the retry budget ran out.
    pub fn finish(&mut self) -> Result<(), String> {
        self.batcher.flush()
    }

    /// Flush only if the row count or the interval calls for it.
    ///
    /// # Errors
    ///
    /// The server rejected the batch and the retry budget ran out.
    pub fn flush_if_needed(&mut self) -> Result<(), String> {
        self.batcher.flush_if_needed()
    }

    /// The engine's book hash at the current position.
    #[must_use]
    pub fn book_hash(&self) -> u64 {
        self.service.book_hash()
    }

    /// The market-data sequence the mirror reached.
    #[must_use]
    pub fn market_sequence(&self) -> Option<Seq> {
        self.service.market_sequence()
    }

    /// Rows a flush has acknowledged.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.batcher.total_rows()
    }

    /// Fills the engine produced.
    #[must_use]
    pub fn fills(&self) -> u64 {
        self.mapper.fills()
    }

    /// A cluster timestamp in nanoseconds.
    fn to_ns(&self, timestamp: i64) -> i64 {
        match self.time_unit {
            ClusterTimeUnit::MILLIS => timestamp.saturating_mul(1_000_000),
            ClusterTimeUnit::MICROS => timestamp.saturating_mul(1_000),
            ClusterTimeUnit::NANOS | ClusterTimeUnit::NullVal => timestamp,
        }
    }
}

impl LogHandler for ReplayHandler<'_> {
    fn on_log_event(&mut self, event: LogEvent<'_>) -> Result<(), ContainerError> {
        match event.message {
            LogMessage::SessionOpen {
                cluster_session_id, ..
            } => {
                self.service
                    .replay_session_open(SessionId(cluster_session_id));
            }
            LogMessage::SessionClose {
                cluster_session_id, ..
            } => {
                self.service
                    .replay_session_close(SessionId(cluster_session_id));
            }
            LogMessage::NewLeadershipTerm { time_unit, .. } => {
                self.time_unit = time_unit;
            }
            LogMessage::SessionMessage {
                cluster_session_id,
                timestamp,
            } => {
                let ts_ns = self.to_ns(timestamp);
                if ts_ns > 0 {
                    self.last_ts_ns = ts_ns;
                }
                let ts_ns = if ts_ns > 0 { ts_ns } else { self.last_ts_ns };
                self.events.clear();
                self.service
                    .replay_message(
                        cluster_session_id,
                        event.position,
                        event.payload,
                        &mut self.events,
                    )
                    .map_err(|error| {
                        ContainerError::Cluster(format!(
                            "replaying position {}: {error}",
                            event.position
                        ))
                    })?;
                for produced in &self.events {
                    self.service
                        .advance_market_data(std::slice::from_ref(produced));
                    self.mapper
                        .on_event(self.batcher, self.service, ts_ns, produced)
                        .map_err(|error| {
                            ContainerError::Cluster(format!(
                                "projecting position {}: {error}",
                                event.position
                            ))
                        })?;
                    self.events_projected = self.events_projected.saturating_add(1);
                }
                self.messages = self.messages.saturating_add(1);
            }
            LogMessage::TimerEvent { .. } | LogMessage::ClusterAction { .. } => {}
        }
        Ok(())
    }
}

/// One recording and the log-position range to take from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    /// The archive recording.
    pub recording_id: i64,
    /// The first log position, inclusive.
    pub from: i64,
    /// The last log position, exclusive; never beyond what was committed.
    pub to: i64,
}

/// Plan the committed segments of the log.
///
/// Each term's upper bound is the next term's base. The newest term has no
/// successor, so its bound is the TERM entry's committed position — which is
/// `-1` until the term ends — or, failing that, the newest snapshot's log
/// position. If neither exists the log is not provably committed and the plan
/// is refused: the sink must not project a speculative tail.
///
/// `from` and `to` are optional global bounds in log positions.
///
/// # Errors
///
/// No TERM entry, or a newest term with no committed bound.
/// Where a follow loop has read to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cursor {
    /// The recording the cursor is in.
    pub recording_id: i64,
    /// The next log position to read.
    pub position: i64,
    /// The leadership term of that recording.
    pub leadership_term_id: i64,
}

/// One range a follow loop should read next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Work {
    /// The recording to read.
    pub recording_id: i64,
    /// Where the term starts.
    pub term_base: i64,
    /// The first position to read.
    pub from: i64,
    /// The last position to read (exclusive).
    pub to: i64,
    /// The term the range belongs to.
    pub leadership_term_id: i64,
}

/// The next range for a live sink.
///
/// `commit` is the local CnC commit position; `limit` is the operator's
/// `--to`. The bound is always the smallest of the next term's base, the
/// commit position, the closed term's recorded position and the limit.
///
/// # Errors
///
/// A log with no term, a cursor before the first term, or a cursor that does
/// not sit at a term boundary when the recording changed. A gap is refused
/// rather than guessed.
pub fn next_work(
    entries: &[Entry],
    commit: Option<i64>,
    limit: Option<i64>,
    cursor: Cursor,
) -> Result<Option<Work>, String> {
    let terms = recording_log::terms(entries);
    if terms.is_empty() {
        return Err("recording.log has no TERM entry".to_owned());
    }
    let mut current = None;
    for (index, term) in terms.iter().enumerate() {
        if term.term_base_log_position <= cursor.position {
            current = Some(index);
        }
    }
    let Some(index) = current else {
        return Err(format!(
            "the cursor is at {} but the first term starts at {}",
            cursor.position, terms[0].term_base_log_position
        ));
    };
    let term = &terms[index];
    if cursor.position < term.term_base_log_position {
        return Err(format!(
            "the cursor at {} is before term {}'s base {}",
            cursor.position, term.leadership_term_id, term.term_base_log_position
        ));
    }
    if cursor.recording_id != term.recording_id && cursor.position != term.term_base_log_position {
        return Err(format!(
            "the recording changed at {} (cursor {}, term base {}); a gap is not guessed",
            cursor.position, cursor.recording_id, term.term_base_log_position
        ));
    }
    let mut to = match terms.get(index + 1) {
        Some(next) => next.term_base_log_position,
        None => {
            // A closed term's recorded position is the stop of its
            // recording. An open term has `-1` there and is bounded by the
            // local commit counter. The commit never raises a closed term's
            // bound: it can include later frames the recording does not hold.
            match (term.log_position != recording_log::NULL_POSITION, commit) {
                (true, Some(commit)) => term.log_position.min(commit),
                (true, None) => term.log_position,
                (false, Some(commit)) => commit,
                (false, None) => return Ok(None),
            }
        }
    };
    if let Some(limit) = limit {
        to = to.min(limit);
    }
    if to <= cursor.position {
        return Ok(None);
    }
    Ok(Some(Work {
        recording_id: term.recording_id,
        term_base: term.term_base_log_position,
        from: cursor.position,
        to,
        leadership_term_id: term.leadership_term_id,
    }))
}

/// Refuse a log whose first term does not start at zero, or whose first
/// recording starts after that term's base.
///
/// The sink replays the engine from genesis; a recording that joins a term
/// late cannot supply the commands the engine needs.
///
/// # Errors
///
/// The first term is not at zero, or the recording's start is not zero.
pub fn check_replayable(entries: &[Entry], first_recording_start: i64) -> Result<(), String> {
    let terms = recording_log::terms(entries);
    let Some(first) = terms.first() else {
        return Err("recording.log has no TERM entry".to_owned());
    };
    if first.term_base_log_position != 0 {
        return Err(format!(
            "the earliest recorded term starts at {}; the sink replays from genesis",
            first.term_base_log_position
        ));
    }
    if first_recording_start != 0 {
        return Err(format!(
            "the first recording starts at {first_recording_start}; the sink replays from genesis"
        ));
    }
    Ok(())
}

pub fn plan(
    entries: &[Entry],
    service_id: i32,
    _from: Option<i64>,
    to: Option<i64>,
    commit: Option<i64>,
) -> Result<Vec<Segment>, String> {
    let terms = recording_log::terms(entries);
    if terms.is_empty() {
        return Err("recording.log has no TERM entry".to_owned());
    }
    // The engine is replayed from genesis, so the earliest term must be the
    // first one. A log whose history was truncated cannot supply the state
    // base; starting mid-history would apply commands to an empty engine.
    if terms[0].term_base_log_position > 0 {
        return Err(format!(
            "the earliest recorded term starts at log position {}; the sink replays \
             the engine from genesis (a snapshot bootstrap is not implemented), so \
             this log cannot be replayed",
            terms[0].term_base_log_position
        ));
    }
    let snapshot = recording_log::latest_snapshot(entries, service_id);
    let mut segments = Vec::new();
    for (index, term) in terms.iter().enumerate() {
        // A term that begins at or after the requested end contributes
        // nothing; it must not be asked for a committed bound it never needed.
        if to.is_some_and(|to| to <= term.term_base_log_position) {
            continue;
        }
        let committed = if let Some(next) = terms.get(index + 1) {
            Some(next.term_base_log_position)
        } else {
            // The newest term has no successor. Every one of these is a known
            // committed position; the greatest gives the most history without
            // crossing the commit line.
            [
                (term.log_position != recording_log::NULL_POSITION).then_some(term.log_position),
                commit,
                snapshot.as_ref().map(|snapshot| snapshot.log_position),
                // An operator who passes `--to` is asserting the bound; it is
                // the only way to replay a tail whose commit record the
                // archive cannot see (a single-member cluster, a crashed
                // driver). Without one, an unbounded newest term is refused.
                to,
            ]
            .into_iter()
            .flatten()
            .filter(|position| *position > term.term_base_log_position)
            .max()
        };
        let Some(committed) = committed else {
            return Err(format!(
                "term {} (recording {}) has no committed position; stop the cluster \
                 cleanly, take a snapshot, or pass --to",
                term.leadership_term_id, term.recording_id
            ));
        };
        // `from` is a *projection* bound, applied by the mapper; the replay
        // itself must start at the term base so the engine sees every command.
        let start = term.term_base_log_position;
        let mut end = committed;
        if let Some(to) = to {
            end = end.min(to);
        }
        if end > start {
            segments.push(Segment {
                recording_id: term.recording_id,
                from: start,
                to: end,
            });
        }
    }
    Ok(segments)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recording_log::{CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_SNAPSHOT, ENTRY_TYPE_TERM};

    fn entry(
        recording_id: i64,
        term: i64,
        base: i64,
        committed: i64,
        service_id: i32,
        entry_type: i32,
    ) -> Entry {
        Entry {
            recording_id,
            leadership_term_id: term,
            term_base_log_position: base,
            log_position: committed,
            timestamp: 0,
            service_id,
            entry_type,
            valid: true,
        }
    }

    #[test]
    fn a_closed_term_is_bounded_by_the_next_term() {
        let entries = vec![
            entry(7, 1, 0, -1, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
            entry(9, 2, 500, 900, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
        ];
        let segments = plan(&entries, 0, None, None, None).expect("plan");
        assert_eq!(
            segments,
            vec![
                Segment {
                    recording_id: 7,
                    from: 0,
                    to: 500
                },
                Segment {
                    recording_id: 9,
                    from: 500,
                    to: 900
                }
            ]
        );
    }

    #[test]
    fn follow_uses_the_commit_counter_for_the_open_term() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        let cursor = Cursor {
            recording_id: 7,
            position: 0,
            leadership_term_id: 1,
        };
        let work = next_work(&entries, Some(420), None, cursor)
            .expect("work")
            .expect("a range");
        assert_eq!(
            work,
            Work {
                recording_id: 7,
                term_base: 0,
                from: 0,
                to: 420,
                leadership_term_id: 1
            }
        );
    }

    #[test]
    fn follow_stops_at_the_next_terms_base() {
        let entries = vec![
            entry(7, 1, 0, -1, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
            entry(9, 2, 500, 900, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
        ];
        let cursor = Cursor {
            recording_id: 7,
            position: 0,
            leadership_term_id: 1,
        };
        let work = next_work(&entries, Some(1_000), None, cursor)
            .expect("work")
            .expect("a range");
        assert_eq!(500, work.to);
        let next = Cursor {
            recording_id: 7,
            position: 500,
            leadership_term_id: 1,
        };
        let work = next_work(&entries, Some(1_000), None, next)
            .expect("work")
            .expect("a range");
        assert_eq!(9, work.recording_id);
        assert_eq!(500, work.from);
        assert_eq!(900, work.to);
        assert_eq!(2, work.leadership_term_id);
    }

    #[test]
    fn follow_waits_without_a_commit() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        let cursor = Cursor {
            recording_id: 7,
            position: 0,
            leadership_term_id: 1,
        };
        assert!(
            next_work(&entries, None, None, cursor)
                .expect("work")
                .is_none()
        );
    }

    #[test]
    fn follow_refuses_a_gap_when_the_recording_changes() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        let cursor = Cursor {
            recording_id: 8,
            position: 10,
            leadership_term_id: 1,
        };
        assert!(next_work(&entries, Some(100), None, cursor).is_err());
    }

    #[test]
    fn a_replayable_log_starts_at_zero() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        assert!(check_replayable(&entries, 0).is_ok());
        assert!(check_replayable(&entries, 10).is_err());
        let truncated = vec![entry(
            7,
            1,
            10,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        assert!(check_replayable(&truncated, 10).is_err());
    }

    #[test]
    fn an_open_newest_term_falls_back_to_the_snapshot() {
        let entries = vec![
            entry(7, 1, 0, -1, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
            entry(8, 1, 0, 700, 0, ENTRY_TYPE_SNAPSHOT),
        ];
        let segments = plan(&entries, 0, None, None, None).expect("plan");
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].to, 700);
    }

    #[test]
    fn an_open_term_without_a_snapshot_is_refused() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        assert!(plan(&entries, 0, None, None, None).is_err());
    }

    #[test]
    fn the_commit_counter_bounds_a_live_term() {
        let entries = vec![entry(
            7,
            1,
            0,
            -1,
            CONSENSUS_MODULE_SERVICE_ID,
            ENTRY_TYPE_TERM,
        )];
        let segments = plan(&entries, 0, None, None, Some(420)).expect("plan");
        assert_eq!(
            segments,
            vec![Segment {
                recording_id: 7,
                from: 0,
                to: 420
            }]
        );
    }

    #[test]
    fn the_global_end_clips_the_segments() {
        let entries = vec![
            entry(7, 1, 0, -1, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
            entry(9, 2, 500, 900, CONSENSUS_MODULE_SERVICE_ID, ENTRY_TYPE_TERM),
        ];
        let segments = plan(&entries, 0, Some(100), Some(600), None).expect("plan");
        assert_eq!(
            segments,
            vec![
                Segment {
                    recording_id: 7,
                    from: 0,
                    to: 500
                },
                Segment {
                    recording_id: 9,
                    from: 500,
                    to: 600
                }
            ]
        );
    }
}
