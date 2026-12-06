//! One run: plan the log, replay it, project it.

use std::time::Instant;

use deepbook_engine_cluster::EngineService;
use deepbook_types::Seq;

use crate::archive;
use crate::batcher::{Batcher, Destination};
use crate::checkpoint::{Checkpoint, Marks};
use crate::cnc;
use crate::config::SinkConfig;
use crate::mapper::Mapper;
use crate::recording_log::{self, FILENAME};
use crate::replay::{self, ReplayHandler, Segment};

/// What one run did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    /// Session messages applied.
    pub messages: u64,
    /// Engine events projected.
    pub events: u64,
    /// Rows a flush acknowledged (dry runs count encoded rows too).
    pub rows: u64,
    /// Flushes made.
    pub flushes: u64,
    /// Where the rows went.
    pub destination: Destination,
    /// The last acknowledged order-row position.
    pub log_pos: i64,
    /// The last acknowledged market-data sequence.
    pub md_seq: u64,
    /// The engine's book hash after the replay.
    pub book_hash: u64,
    /// The market-data sequence the mirror reached.
    pub market_sequence: Option<Seq>,
    /// Fills the engine produced.
    pub fills: u64,
    /// Where the follow loop's replay (not the projection) reached.
    pub replay_position: i64,
}

/// Run the sink: once, or as a live follower.
///
/// # Errors
///
/// The recording log cannot be read or planned, a recording cannot be
/// replayed, QuestDB rejects a batch, or the checkpoint cannot be written.
pub fn run(config: SinkConfig) -> Result<Stats, String> {
    if config.follow {
        if config.recording_id.is_some() {
            return Err("--follow and --recording-id are mutually exclusive".to_owned());
        }
        return run_follow(config);
    }
    run_once(config)
}

fn run_once(config: SinkConfig) -> Result<Stats, String> {
    let path = config.cluster_dir.join(FILENAME);
    let entries =
        recording_log::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;

    let segments = match config.recording_id {
        Some(recording_id) => {
            let to = config
                .to
                .ok_or_else(|| "--recording-id needs --to (the committed position)".to_owned())?;
            vec![Segment {
                recording_id,
                // The recording's start; the engine must see every command.
                from: -1,
                to,
            }]
        }
        None => replay::plan(
            &entries,
            0,
            config.from,
            config.to,
            cnc::commit_position(&config.archive.aeron_dir, config.cluster_id),
        )?,
    };
    if segments.is_empty() {
        return Err("nothing to replay: no committed position in range".to_owned());
    }

    let checkpoint = config
        .checkpoint
        .as_ref()
        .map(|path| Checkpoint::open(path))
        .transpose()
        .map_err(|error| format!("checkpoint: {error}"))?;
    let writable = checkpoint
        .as_ref()
        .map_or_else(Marks::empty, Checkpoint::marks);
    let mut batcher = Batcher::new(&config.batch, checkpoint)?;

    let from = config.from;
    let mut service = EngineService::with_market_tracking(config.engine, config.recent_capacity);
    if let Some(registry) = config.seats.clone() {
        service = service
            .with_seats(registry)
            .map_err(|error| error.to_string())?;
    }
    let seats = config.seats.unwrap_or_default();
    let mut mapper = Mapper::new(config.mapper, &seats);
    mapper.set_writable(writable);
    if let Some(from) = from {
        mapper.set_from_log_pos(from);
    }

    let mut handler = ReplayHandler::new(&mut service, &mut mapper, &mut batcher);
    for segment in &segments {
        archive::replay_recording(
            &config.archive,
            segment.recording_id,
            segment.from,
            segment.to,
            &mut handler,
        )
        .map_err(|error| error.to_string())?;
    }
    let messages = handler.messages();
    let events = handler.events_projected();
    handler.finish()?;
    drop(handler);

    let book_hash = service.book_hash();
    let market_sequence = service.market_sequence();
    let fills = mapper.fills();
    let marks = batcher.flushed();
    Ok(Stats {
        messages,
        events,
        rows: batcher.total_rows(),
        flushes: batcher.flushes(),
        destination: batcher.destination(),
        log_pos: marks.log_pos,
        md_seq: marks.md_seq,
        book_hash,
        market_sequence,
        fills,
        replay_position: marks.log_pos,
    })
}

/// Tail the log: one engine, one replay, one projection, for the life of the
/// process. The engine replays from genesis; the checkpoint suppresses rows it
/// has already projected, not engine work.
fn run_follow(config: SinkConfig) -> Result<Stats, String> {
    let path = config.cluster_dir.join(FILENAME);
    let entries =
        recording_log::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let terms = recording_log::terms(&entries);
    let Some(first) = terms.first().cloned() else {
        return Err("recording.log has no TERM entry".to_owned());
    };

    let mut live = Some(
        archive::LiveReplay::open(&config.archive, first.recording_id, 0, None)
            .map_err(|error| error.to_string())?,
    );
    let first_start = live.as_ref().expect("opened").start_position();
    replay::check_replayable(&entries, first_start)?;
    let mut cursor = replay::Cursor {
        recording_id: first.recording_id,
        position: live.as_ref().expect("opened").from_position(),
        leadership_term_id: first.leadership_term_id,
    };

    let checkpoint = config
        .checkpoint
        .as_ref()
        .map(|path| Checkpoint::open(path))
        .transpose()
        .map_err(|error| format!("checkpoint: {error}"))?;
    let writable = checkpoint
        .as_ref()
        .map_or_else(Marks::empty, Checkpoint::marks);
    let mut batcher = Batcher::new(&config.batch, checkpoint)?;

    let from = config.from;
    let mut service = EngineService::with_market_tracking(config.engine, config.recent_capacity);
    if let Some(registry) = config.seats.clone() {
        service = service
            .with_seats(registry)
            .map_err(|error| error.to_string())?;
    }
    let seats = config.seats.unwrap_or_default();
    let mut mapper = Mapper::new(config.mapper, &seats);
    mapper.set_writable(writable);
    if let Some(from) = from {
        mapper.set_from_log_pos(from);
    }

    let mut handler = ReplayHandler::new(&mut service, &mut mapper, &mut batcher);
    let mut last_progress = Instant::now();
    loop {
        let entries =
            recording_log::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
        let commit = cnc::commit_position(&config.archive.aeron_dir, config.cluster_id);
        let work = replay::next_work(&entries, commit, config.to, cursor)?;
        let mut idle = true;
        let state;
        match work {
            Some(work) => {
                state = "following";
                let reopen = live
                    .as_ref()
                    .is_none_or(|replay| replay.recording_id() != work.recording_id);
                if reopen {
                    if let Some(old) = live.take() {
                        old.close();
                    }
                    let opened = archive::LiveReplay::open(
                        &config.archive,
                        work.recording_id,
                        work.from,
                        None,
                    )
                    .map_err(|error| error.to_string())?;
                    if opened.start_position() > work.term_base {
                        return Err(format!(
                            "recording {} starts at {} but term {} begins at {}; the log was truncated",
                            work.recording_id,
                            opened.start_position(),
                            work.leadership_term_id,
                            work.term_base
                        ));
                    }
                    live = Some(opened);
                }
                let replay = live.as_mut().expect("opened above");
                let poll = replay
                    .poll(work.to, &mut handler)
                    .map_err(|error| error.to_string())?;
                if poll.position > cursor.position {
                    cursor.position = poll.position;
                    cursor.recording_id = work.recording_id;
                    cursor.leadership_term_id = work.leadership_term_id;
                    idle = false;
                }
                if (poll.end_of_stream || poll.image_closed)
                    && let Some(replay) = live.take()
                {
                    replay.close();
                }
            }
            None => {
                handler.flush_if_needed()?;
                state = if live.is_some() {
                    "caught_up"
                } else {
                    "waiting_term"
                };
            }
        }

        let now = Instant::now();
        if now.saturating_duration_since(last_progress) >= config.progress_interval {
            let commit_text = commit.map_or_else(|| "null".to_owned(), |value| value.to_string());
            let lag = commit.map_or(-1, |value| value.saturating_sub(cursor.position));
            let market = handler
                .market_sequence()
                .map_or_else(|| "null".to_owned(), |seq| seq.to_string());
            eprintln!(
                "questdb-sink progress {{\"event\":\"progress\",\"replay_position\":{},\"commit_position\":{},\"lag\":{},\"rows\":{},\"fills\":{},\"book_hash\":\"0x{:016x}\",\"md_seq\":{},\"recording_id\":{},\"term\":{},\"state\":\"{}\"}}",
                cursor.position,
                commit_text,
                lag,
                handler.rows(),
                handler.fills(),
                handler.book_hash(),
                market,
                cursor.recording_id,
                cursor.leadership_term_id,
                state
            );
            last_progress = now;
        }

        if let Some(to) = config.to
            && cursor.position >= to
            && work.is_none()
        {
            break;
        }
        if idle {
            std::thread::sleep(config.follow_idle);
        }
    }

    if let Some(replay) = live.take() {
        replay.close();
    }
    let messages = handler.messages();
    let events = handler.events_projected();
    handler.finish()?;
    drop(handler);

    let book_hash = service.book_hash();
    let market_sequence = service.market_sequence();
    let fills = mapper.fills();
    let marks = batcher.flushed();
    Ok(Stats {
        messages,
        events,
        rows: batcher.total_rows(),
        flushes: batcher.flushes(),
        destination: batcher.destination(),
        log_pos: marks.log_pos,
        md_seq: marks.md_seq,
        book_hash,
        market_sequence,
        fills,
        replay_position: cursor.position,
    })
}

/// The newest service snapshot, and the log position it was taken at.
///
/// The snapshot recording holds the `DBS3` record as a stream of chunks; this
/// concatenates them. `None` when `recording.log` has no snapshot for the
/// service.
///
/// # Errors
///
/// The recording log cannot be read, or the recording cannot be replayed.
pub fn load_snapshot(config: &SinkConfig) -> Result<Option<(Vec<u8>, i64)>, String> {
    const SERVICE_ID: i32 = 0;
    let path = config.cluster_dir.join(FILENAME);
    let entries =
        recording_log::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let Some(snapshot) = recording_log::latest_snapshot(&entries, SERVICE_ID) else {
        return Ok(None);
    };
    let bytes = archive::read_recording(&config.archive, snapshot.recording_id)
        .map_err(|error| error.to_string())?;
    Ok(Some((bytes, snapshot.log_position)))
}
