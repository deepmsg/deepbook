//! One run: plan the log, replay it, project it.

use deepbook_engine_cluster::EngineService;

use crate::archive;
use crate::batcher::{Batcher, Destination};
use crate::checkpoint::{Checkpoint, Marks};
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
}

/// Run the sink.
///
/// # Errors
///
/// The recording log cannot be read or planned, a recording cannot be
/// replayed, QuestDB rejects a batch, or the checkpoint cannot be written.
pub fn run(config: SinkConfig) -> Result<Stats, String> {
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
                from: config.from.unwrap_or(-1),
                to,
            }]
        }
        None => replay::plan(&entries, 0, config.from, config.to)?,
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

    let mut service = EngineService::with_market_tracking(config.engine, config.recent_capacity);
    if let Some(registry) = config.seats.clone() {
        service = service
            .with_seats(registry)
            .map_err(|error| error.to_string())?;
    }
    let seats = config.seats.unwrap_or_default();
    let mut mapper = Mapper::new(config.mapper, &seats);
    mapper.set_writable(writable);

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

    let marks = batcher.flushed();
    Ok(Stats {
        messages,
        events,
        rows: batcher.total_rows(),
        flushes: batcher.flushes(),
        destination: batcher.destination(),
        log_pos: marks.log_pos,
        md_seq: marks.md_seq,
    })
}
