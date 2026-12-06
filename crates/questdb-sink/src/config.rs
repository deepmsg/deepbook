//! The sink's configuration.
//!
//! Engine and risk settings are read with the container's own parser
//! ([`deepbook_engine_cluster::config`]), from the same `-Ddeepbook.*` pairs and
//! property files. A sink that ran a different risk configuration would apply
//! a different command sequence, so this is the one place where duplication
//! must not be allowed to drift.

use std::path::PathBuf;
use std::time::Duration;

use deepbook_engine_cluster::SeatRegistry;
use deepbook_engine_cluster::config::{engine_config, seat_registry};
use deepbook_engine_core::EngineConfig;
use deepmsg_cluster_common::config::Properties;

use crate::archive::ArchiveConfig;
use crate::batcher::BatchConfig;
use crate::mapper::MapperConfig;

/// What the binary was asked to do.
#[derive(Debug)]
pub struct SinkConfig {
    /// The directory holding `recording.log`.
    pub cluster_dir: PathBuf,
    /// The archive and the replay subscription.
    pub archive: ArchiveConfig,
    /// The engine settings, shared with the container.
    pub engine: EngineConfig,
    /// The seat registry, when the deployment is multi-seat.
    pub seats: Option<SeatRegistry>,
    /// How rows are named and scaled.
    pub mapper: MapperConfig,
    /// How rows are batched and where they go.
    pub batch: BatchConfig,
    /// The projection checkpoint.
    pub checkpoint: Option<PathBuf>,
    /// Replay only this recording instead of planning the terms.
    pub recording_id: Option<i64>,
    /// The first log position, when limiting the replay.
    pub from: Option<i64>,
    /// The last log position, when limiting the replay.
    pub to: Option<i64>,
    /// Incrementals the market-data mirror keeps.
    pub recent_capacity: usize,
    /// The cluster id the CnC commit-position counter is labelled with.
    pub cluster_id: u32,
    /// Tail the log instead of replaying once and exiting.
    pub follow: bool,
    /// How long to sleep when the follow loop has no work.
    pub follow_idle: Duration,
    /// How often the follow loop writes a progress line.
    pub progress_interval: Duration,
}

/// The usage text.
pub const USAGE: &str = "\
Usage: questdb-sink [options] [-Dname=value ...] [properties file ...]

  --cluster-dir DIR                 directory holding recording.log (required)
  --aeron-dir DIR                   media driver directory
  --archive-request-channel CHAN    default aeron:ipc?term-length=64k
  --archive-request-stream-id N     default 10
  --archive-response-channel CHAN   default aeron:ipc?control-mode=response
  --archive-response-stream-id N    default 20
  --replay-channel CHAN             default aeron:ipc?alias=questdb-sink-replay
  --replay-stream-id N              default 5001
  --recording-id ID                 replay one recording (with --to)
  --from POS                        do not project events before this position
                                    (the engine still replays from the start)
  --to POS                          last log position
  --questdb CONF                    QuestDB ingestion configuration; omit for a
                                    dry run that encodes rows and sends nothing
  --checkpoint PATH                 projection checkpoint file
  --batch-rows N                    default 4096
  --flush-ms N                      default 5
  --symbol NAME                     value of the symbol column
  --follow                          tail the log instead of replaying once
  --follow-idle-ms N                sleep when caught up (default 1)
  --progress-ms N                   progress line interval (default 1000)
  --help                            print this message

Engine and risk settings are the container's: deepbook.engine.*, deepbook.risk.*
and deepbook.seats.";

/// Parse the command line and properties.
///
/// # Errors
///
/// A malformed option, a missing required setting, or an invalid engine or
/// risk configuration.
pub fn parse<I: IntoIterator<Item = String>>(args: I) -> Result<SinkConfig, String> {
    let args: Vec<String> = args.into_iter().collect();
    let mut properties = Properties::new();
    properties
        .apply_args(args.iter().filter(|arg| arg.starts_with("-D")).cloned())
        .map_err(|error| error.to_string())?;

    // The non-property flags are lifted into properties of their own, so one
    // reader handles both spellings.
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        index += 1;
        if arg.starts_with("-D") {
            continue;
        }
        if arg == "--help" {
            println!("{USAGE}");
            return Err("help".to_owned());
        }
        if arg == "--follow" {
            properties.put("deepbook.m8.follow", "true".to_owned());
            continue;
        }
        if !arg.starts_with("--") {
            properties
                .load_file(std::path::Path::new(arg))
                .map_err(|error| error.to_string())?;
            continue;
        }
        let (name, value) = match arg.split_once('=') {
            Some((name, value)) => (name, value.to_owned()),
            None => {
                let Some(value) = args.get(index) else {
                    return Err(format!("option '{arg}' needs a value: {arg} VALUE"));
                };
                index += 1;
                (arg.as_str(), value.clone())
            }
        };
        let key = match name {
            "--cluster-dir" => "deepbook.m8.cluster-dir",
            "--aeron-dir" => "deepbook.m8.aeron-dir",
            "--archive-request-channel" => "deepbook.m8.archive.request-channel",
            "--archive-request-stream-id" => "deepbook.m8.archive.request-stream-id",
            "--archive-response-channel" => "deepbook.m8.archive.response-channel",
            "--archive-response-stream-id" => "deepbook.m8.archive.response-stream-id",
            "--replay-channel" => "deepbook.m8.replay-channel",
            "--replay-stream-id" => "deepbook.m8.replay-stream-id",
            "--recording-id" => "deepbook.m8.recording-id",
            "--from" => "deepbook.m8.from",
            "--to" => "deepbook.m8.to",
            "--questdb" => "deepbook.m8.questdb",
            "--checkpoint" => "deepbook.m8.checkpoint",
            "--batch-rows" => "deepbook.m8.batch-rows",
            "--flush-ms" => "deepbook.m8.flush-ms",
            "--symbol" => "deepbook.m8.symbol-name",
            "--follow-idle-ms" => "deepbook.m8.follow-idle-ms",
            "--progress-ms" => "deepbook.m8.progress-ms",
            other => return Err(format!("unknown option '{other}'\n\n{USAGE}")),
        };
        properties.put(key, value);
    }

    let cluster_dir = required(&properties, "deepbook.m8.cluster-dir")?;
    let engine = engine_config(&properties)?;
    let seats = seat_registry(&properties)?;
    let symbol = properties
        .get("deepbook.m8.symbol-name")
        .map_or_else(|| format!("SYMBOL-{}", engine.symbol), str::to_owned);
    let price_scale = number(&properties, "deepbook.m8.price-scale", 100.0_f64)?;
    if !(price_scale.is_finite() && price_scale > 0.0) {
        return Err("deepbook.m8.price-scale must be positive".to_owned());
    }
    let depth = number(&properties, "deepbook.m8.l2-depth", 10_usize)?;
    let l2_bucket_ms = number(&properties, "deepbook.m8.l2-bucket-ms", 10_u64)?;
    let batch_rows = number(&properties, "deepbook.m8.batch-rows", 4_096_usize)?;
    let flush_ms = number(&properties, "deepbook.m8.flush-ms", 5_u64)?;
    let recent_capacity = number(&properties, "deepbook.m8.recent-capacity", 10_000_usize)?;

    let aeron_dir = properties
        .get("deepbook.m8.aeron-dir")
        .map_or_else(default_aeron_dir, PathBuf::from);

    Ok(SinkConfig {
        cluster_dir: PathBuf::from(cluster_dir),
        archive: ArchiveConfig {
            aeron_dir,
            request_channel: string(
                &properties,
                "deepbook.m8.archive.request-channel",
                "aeron:ipc?term-length=64k",
            ),
            request_stream_id: number(&properties, "deepbook.m8.archive.request-stream-id", 10)?,
            response_channel: string(
                &properties,
                "deepbook.m8.archive.response-channel",
                "aeron:ipc?control-mode=response",
            ),
            response_stream_id: number(&properties, "deepbook.m8.archive.response-stream-id", 20)?,
            replay_channel: string(
                &properties,
                "deepbook.m8.replay-channel",
                "aeron:ipc?alias=questdb-sink-replay",
            ),
            replay_stream_id: number(&properties, "deepbook.m8.replay-stream-id", 5_001)?,
            message_timeout: Duration::from_secs(10),
        },
        engine,
        seats,
        mapper: MapperConfig {
            symbol,
            price_scale,
            depth,
            l2_bucket_ns: i64::try_from(l2_bucket_ms)
                .unwrap_or(10)
                .saturating_mul(1_000_000),
        },
        batch: BatchConfig {
            questdb: properties.get("deepbook.m8.questdb").map(str::to_owned),
            batch_rows,
            flush_interval: Duration::from_millis(flush_ms),
            max_buffer_bytes: 8 * 1024 * 1024,
        },
        checkpoint: properties.get("deepbook.m8.checkpoint").map(PathBuf::from),
        recording_id: optional_number(&properties, "deepbook.m8.recording-id")?,
        from: optional_number(&properties, "deepbook.m8.from")?,
        to: optional_number(&properties, "deepbook.m8.to")?,
        recent_capacity,
        cluster_id: number(&properties, "deepbook.m8.cluster-id", 0_u32)?,
        follow: properties
            .get("deepbook.m8.follow")
            .is_some_and(|value| value == "true" || value == "1"),
        follow_idle: Duration::from_millis(number(
            &properties,
            "deepbook.m8.follow-idle-ms",
            1_u64,
        )?),
        progress_interval: Duration::from_millis(number(
            &properties,
            "deepbook.m8.progress-ms",
            1_000_u64,
        )?),
    })
}

fn required(properties: &Properties, name: &str) -> Result<String, String> {
    properties
        .get(name)
        .map(str::to_owned)
        .ok_or_else(|| format!("{name} is required\n\n{USAGE}"))
}

fn string(properties: &Properties, name: &str, default: &str) -> String {
    properties
        .get(name)
        .map_or_else(|| default.to_owned(), str::to_owned)
}

fn number<T: std::str::FromStr>(
    properties: &Properties,
    name: &str,
    default: T,
) -> Result<T, String> {
    match properties.get(name) {
        None => Ok(default),
        Some(value) => value
            .parse()
            .map_err(|_| format!("{name}={value} is not a valid value")),
    }
}

fn optional_number<T: std::str::FromStr>(
    properties: &Properties,
    name: &str,
) -> Result<Option<T>, String> {
    match properties.get(name) {
        None => Ok(None),
        Some(value) => value
            .parse()
            .map(Some)
            .map_err(|_| format!("{name}={value} is not a valid value")),
    }
}

fn default_aeron_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("AERON_DIR") {
        return PathBuf::from(dir);
    }
    std::env::temp_dir().join(format!(
        "aeron-{}",
        std::env::var("USER").unwrap_or_else(|_| "unknown".to_owned())
    ))
}

/// Properties has no setter; this is the one the CLI needs.
trait Put {
    fn put(&mut self, name: &str, value: String);
}

impl Put for Properties {
    fn put(&mut self, name: &str, value: String) {
        self.apply_args([format!("-D{name}={value}")])
            .expect("a single well-formed pair");
    }
}
