//! Driving the recorded log into the engine and out to QuestDB.
//!
//! One `LogEvent` at a time: session open/close maintain the gating set, a
//! session message is applied by the engine, and each event it produced is
//! advanced through the market-data mirror and projected. Control frames only
//! move the position; the adapter has already done that before handing the
//! event over.

use deepbook_engine_cluster::EngineService;
use deepbook_engine_core::Event;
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
