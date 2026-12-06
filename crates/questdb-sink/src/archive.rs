//! Tailing one log recording through the archive client.
//!
//! The replay goes onto a subscription of our own, and the frames are decoded
//! with the cluster service's own [`BoundedLogAdapter`] — the same adapter the
//! engine container runs. That is deliberate: it is what makes the replay's
//! `log_pos` (a fragment position plus its aligned frame length) and its
//! treatment of control frames, padding and fragmented messages the same as
//! the container's, rather than a second interpretation of the log format.

use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use deepmsg_archive::client::proxy::ReplayParams;
use deepmsg_archive::client::{Archive, ArchiveContext, Handlers, NoCredentials};
use deepmsg_client::client::Client;
use deepmsg_cluster_service::ContainerError;
use deepmsg_cluster_service::log_adapter::{BoundedLogAdapter, LogHandler};

/// How long the replay's image may take to appear.
const IMAGE_TIMEOUT: Duration = Duration::from_secs(10);

/// `SnapshotMarker(100)` in the cluster schema.
const SNAPSHOT_MARKER_TEMPLATE: u16 = deepmsg_codec_cluster::snapshot_marker_codec::SBE_TEMPLATE_ID;
/// `ClientSession(102)` in the cluster schema.
const CLIENT_SESSION_TEMPLATE: u16 = deepmsg_codec_cluster::client_session_codec::SBE_TEMPLATE_ID;
/// How long a bounded replay may take before it is treated as stuck.
const REPLAY_TIMEOUT: Duration = Duration::from_secs(600);

/// The next replay stream id. Two replays in one process — the two segments of
/// one log, or two tests running at once — must not share a stream, or each
/// subscription's first image can be the other's.
static NEXT_STREAM_ID: AtomicI32 = AtomicI32::new(0);

/// The stream this replay publishes on.
fn take_stream_id(config: &ArchiveConfig) -> i32 {
    let offset = NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed);
    config.replay_stream_id.saturating_add(offset)
}

/// Where the archive is and how to ask it for data.
#[derive(Clone, Debug)]
pub struct ArchiveConfig {
    /// The media driver's directory.
    pub aeron_dir: PathBuf,
    /// The archive's control request channel.
    pub request_channel: String,
    /// The archive's control request stream.
    pub request_stream_id: i32,
    /// The archive's control response channel.
    pub response_channel: String,
    /// The archive's control response stream.
    pub response_stream_id: i32,
    /// The channel the replay's frames are published on.
    pub replay_channel: String,
    /// The stream the replay's frames are published on.
    pub replay_stream_id: i32,
    /// How long a control request may take.
    pub message_timeout: Duration,
}

impl ArchiveConfig {
    /// The context this configuration makes, with the driver named.
    #[must_use]
    pub fn context(&self) -> ArchiveContext {
        let mut context = ArchiveContext::new();
        context.aeron_dir = self.aeron_dir.display().to_string();
        context.control_request_channel = Some(self.request_channel.clone());
        context.control_request_stream_id = self.request_stream_id;
        context.control_response_channel = Some(self.response_channel.clone());
        context.control_response_stream_id = self.response_stream_id;
        context.message_timeout_ns =
            i64::try_from(self.message_timeout.as_nanos()).unwrap_or(i64::MAX);
        context
    }
}

/// Why a recording could not be replayed.
#[derive(Debug)]
pub enum ReplayError {
    /// The media driver or the subscription failed.
    Client(String),
    /// The archive refused or timed out.
    Archive(String),
    /// A log frame did not decode.
    Container(ContainerError),
    /// The replay's image never appeared, or never ended.
    Timeout(String),
}

impl fmt::Display for ReplayError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Client(detail) => write!(formatter, "client: {detail}"),
            Self::Archive(detail) => write!(formatter, "archive: {detail}"),
            Self::Container(error) => write!(formatter, "log frame: {error}"),
            Self::Timeout(detail) => write!(formatter, "timeout: {detail}"),
        }
    }
}

impl std::error::Error for ReplayError {}

/// One replay's progress through this poll.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplayPoll {
    /// The next log position the replay has not read.
    pub position: i64,
    /// Fragments read in this poll.
    pub read: usize,
    /// The recording reached its end of stream.
    pub end_of_stream: bool,
    /// The recording's image was closed (the term ended).
    pub image_closed: bool,
}

/// A replay that stays open while the recording grows.
///
/// The client and the archive are kept alive for the life of the term; a new
/// term opens a new `LiveReplay` on the next recording. The caller moves the
/// bound with [`LiveReplay::poll`] as the cluster's commit position advances.
///
/// The length passed to the archive is `i64::MAX - from`, not `i64::MAX`:
/// the server computes `replay_position + replay_length`, so the former is
/// the largest value that does not overflow for a non-zero `from`.
pub struct LiveReplay {
    client: Client,
    archive: Archive,
    subscription: i64,
    adapter: BoundedLogAdapter,
    recording_id: i64,
    start: i64,
    from: i64,
    position: i64,
}

impl LiveReplay {
    /// Open a replay of `recording_id` from `from_position`.
    ///
    /// `to_position` is `Some` for a bounded replay and `None` for a live one;
    /// a live replay continues as the recording is extended.
    ///
    /// # Errors
    ///
    /// [`ReplayError`] for the driver, the archive, or the image timeout.
    pub fn open(
        config: &ArchiveConfig,
        recording_id: i64,
        from_position: i64,
        to_position: Option<i64>,
    ) -> Result<Self, ReplayError> {
        let mut client = Client::connect(&config.aeron_dir)
            .map_err(|error| ReplayError::Client(error.to_string()))?;
        let context = config.context();
        let mut archive = Archive::connect(
            &context,
            &mut client,
            &mut NoCredentials,
            Handlers::default(),
        )
        .map_err(|error| ReplayError::Archive(error.to_string()))?;

        let start = archive
            .get_start_position(&mut client, recording_id)
            .map_err(|error| ReplayError::Archive(error.to_string()))?;
        let from = if from_position < 0 {
            start
        } else {
            from_position.max(start)
        };
        let length = match to_position {
            Some(to) => to.saturating_sub(from),
            // See the type comment: the server adds position + length.
            None => i64::MAX.saturating_sub(from.max(0)),
        };

        let subscription = archive
            .replay(
                &mut client,
                recording_id,
                &config.replay_channel,
                take_stream_id(config),
                &ReplayParams {
                    position: from,
                    length,
                    ..ReplayParams::default()
                },
            )
            .map_err(|error| ReplayError::Archive(error.to_string()))?;

        let image = wait_for_image(&mut client, subscription)?;
        let mut adapter = BoundedLogAdapter::new(256);
        adapter.set_max_log_position(to_position.unwrap_or(from));
        adapter.set_image(subscription, image);

        Ok(Self {
            client,
            archive,
            subscription,
            adapter,
            recording_id,
            start,
            from,
            position: from,
        })
    }

    /// The recording this replay reads.
    #[must_use]
    pub const fn recording_id(&self) -> i64 {
        self.recording_id
    }

    /// The recording's first position.
    #[must_use]
    pub const fn start_position(&self) -> i64 {
        self.start
    }

    /// Where this replay started.
    #[must_use]
    pub const fn from_position(&self) -> i64 {
        self.from
    }

    /// The next unread position.
    #[must_use]
    pub const fn position(&self) -> i64 {
        self.position
    }

    /// Read up to `bound`, which must not exceed the committed position.
    ///
    /// # Errors
    ///
    /// [`ReplayError`] for the driver, a bad frame, or a handler error.
    pub fn poll(
        &mut self,
        bound: i64,
        handler: &mut dyn LogHandler,
    ) -> Result<ReplayPoll, ReplayError> {
        self.adapter.set_max_log_position(bound);
        self.client.poll();
        let read = self
            .adapter
            .poll(bound, handler)
            .map_err(ReplayError::Container)?;

        let (position, end_of_stream, image_closed) = match self.adapter.image() {
            Some(image) => {
                if let Some(counters) = self.client.counters_writable() {
                    counters.set_value(image.subscriber_position_id(), image.position());
                }
                (
                    image.position(),
                    image.is_end_of_stream().unwrap_or(false),
                    image.is_closed(),
                )
            }
            None => (self.position, true, true),
        };
        self.position = position.max(self.position);
        Ok(ReplayPoll {
            position: self.position,
            read,
            end_of_stream,
            image_closed,
        })
    }

    /// Stop the replay and release the subscription.
    pub fn close(mut self) {
        let _ = self
            .archive
            .stop_all_replays(&mut self.client, self.recording_id);
        let _ = self
            .client
            .remove_subscription(self.subscription, Duration::from_secs(5));
    }
}

/// Replay `recording_id` from `from_position` up to `to_position`.
///
/// A bounded wrapper around [`LiveReplay`]: the replay stops at `to_position`,
/// which must not exceed what the cluster has committed.
///
/// # Errors
///
/// [`ReplayError`] for the driver, the archive, a bad frame or a timeout.
pub fn replay_recording(
    config: &ArchiveConfig,
    recording_id: i64,
    from_position: i64,
    to_position: i64,
    handler: &mut dyn LogHandler,
) -> Result<(), ReplayError> {
    let mut live = LiveReplay::open(config, recording_id, from_position, Some(to_position))?;
    if live.from_position() >= to_position {
        return Ok(());
    }
    let deadline = Instant::now() + REPLAY_TIMEOUT;
    loop {
        let poll = live.poll(to_position, handler)?;
        if poll.position >= to_position || poll.end_of_stream || poll.image_closed {
            return Ok(());
        }
        if poll.read == 0 {
            if Instant::now() > deadline {
                return Err(ReplayError::Timeout(format!(
                    "the replay of {recording_id} never reached {to_position}"
                )));
            }
            std::thread::sleep(Duration::from_micros(50));
        }
    }
}

/// Read a whole stopped recording's payloads, concatenated.
///
/// The snapshot recording is a stream of chunks of one byte record; the
/// caller wants the record, not the chunks. `length = -2` is the archive's
/// "replay all of it and stop" (`REPLAY_ALL_AND_STOP`), and the replay ends
/// when the image reaches the recording's stop.
///
/// # Errors
///
/// [`ReplayError`] for the driver, the archive, a timeout, or a frame that
/// cannot be copied.
pub fn read_recording(config: &ArchiveConfig, recording_id: i64) -> Result<Vec<u8>, ReplayError> {
    let mut client = Client::connect(&config.aeron_dir)
        .map_err(|error| ReplayError::Client(error.to_string()))?;
    let context = config.context();
    let mut archive = Archive::connect(
        &context,
        &mut client,
        &mut NoCredentials,
        Handlers::default(),
    )
    .map_err(|error| ReplayError::Archive(error.to_string()))?;

    let subscription = archive
        .replay(
            &mut client,
            recording_id,
            &config.replay_channel,
            take_stream_id(config),
            &ReplayParams {
                position: -1,
                length: -2,
                ..ReplayParams::default()
            },
        )
        .map_err(|error| ReplayError::Archive(error.to_string()))?;

    let mut image = wait_for_image(&mut client, subscription)?;
    let mut bytes = Vec::new();
    let mut scratch: Vec<u8> = Vec::new();
    // The service container's snapshot recording is a record stream, not the
    // business's bytes alone: `SnapshotMarker(BEGIN)` (100), one `ClientSession`
    // (102) per live session, then `SnapshotMarker(END)`. The business's own
    // records follow END. A consumer that concatenates everything gets the
    // container's prefix in front of `DBS3`.
    let mut markers = 0_u32;
    let mut collecting = false;
    let deadline = Instant::now() + REPLAY_TIMEOUT;
    loop {
        client.poll();
        let read = image.poll(256, |fragment| {
            let length = fragment.payload_length();
            scratch.resize(length, 0);
            if fragment.copy_payload(&mut scratch).is_none() {
                return;
            }
            if !collecting && scratch.len() >= 8 {
                let template = u16::from_le_bytes([scratch[2], scratch[3]]);
                let schema = u16::from_le_bytes([scratch[4], scratch[5]]);
                if schema == deepmsg_codec_cluster::SBE_SCHEMA_ID
                    && (template == SNAPSHOT_MARKER_TEMPLATE || template == CLIENT_SESSION_TEMPLATE)
                {
                    if template == SNAPSHOT_MARKER_TEMPLATE {
                        markers = markers.saturating_add(1);
                        // BEGIN (0) then END (2); the records after END are
                        // the business's.
                        collecting = markers >= 2;
                    }
                    return;
                }
            }
            // A recording with no container prefix starts with the business's
            // own bytes; start collecting at the first one.
            collecting = true;
            bytes.extend_from_slice(&scratch);
        });
        if image.is_end_of_stream().unwrap_or(false) || image.is_closed() {
            return Ok(bytes);
        }
        if read == 0 {
            if Instant::now() > deadline {
                return Err(ReplayError::Timeout(format!(
                    "recording {recording_id} never reached its stop"
                )));
            }
            std::thread::sleep(Duration::from_micros(50));
        }
    }
}

/// Poll the client until the replay's subscription has an image, and take it.
fn wait_for_image(
    client: &mut Client,
    subscription: i64,
) -> Result<deepmsg_client::image::Image, ReplayError> {
    let deadline = Instant::now() + IMAGE_TIMEOUT;
    loop {
        client.poll();
        let registration = client
            .subscription(subscription)
            .and_then(|subscription| subscription.images().first())
            .map(deepmsg_client::image::Image::registration_id);
        if let Some(registration) = registration {
            return client
                .take_image(subscription, registration)
                .ok_or_else(|| {
                    ReplayError::Client("the replay image left the subscription".to_owned())
                });
        }
        if Instant::now() > deadline {
            return Err(ReplayError::Timeout(
                "the replay image never appeared".to_owned(),
            ));
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}
