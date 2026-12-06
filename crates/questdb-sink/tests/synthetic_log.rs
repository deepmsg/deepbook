//! A synthetic cluster log: generate it once, then replay it.
//!
//! The generator writes the frames the cluster log publication carries — a
//! `SessionOpenEvent`, two `BindSeat` envelopes, and one `SeatCommand` per
//! order — into a real archive recording, and writes the `recording.log` entry
//! that names it. The sink then cannot tell it from a cluster's own recording,
//! which is what makes this a throughput and crash test rather than a unit
//! test of the parser.
//!
//! ```text
//! DEEPBOOK_M8_SYNTH_COMMANDS=1000000 DEEPBOOK_M8_SYNTH_DIR=/tmp/m8-synth \
//!   cargo test -p deepbook-questdb-sink --test synthetic_log -- --ignored --nocapture
//! ```
//!
//! Set `DEEPBOOK_M8_SYNTH_QUESTDB` to a running QuestDB's ingestion config to
//! measure the projection rate; without it the replay is a dry run.

use std::path::{Path, PathBuf};
use std::process::{Child, Command as Process, Stdio};
use std::time::{Duration, Instant};

use deepbook_engine_cluster::envelope::{BindSeat, Ingress, SeatCommand};
use deepbook_engine_core::wire::encode_command;
use deepbook_engine_core::{Command, NewOrder, OrdType, TimeInForce};
use deepbook_questdb_sink::{config, sink};
use deepbook_types::Side;
use deepmsg_archive::client::{Archive, ArchiveContext, Handlers, NoCredentials};
use deepmsg_client::client::Client;
use deepmsg_codec_cluster::WriteBuf;
use deepmsg_codec_cluster::message_header_codec::ENCODED_LENGTH as MESSAGE_HEADER_LENGTH;
use deepmsg_codec_cluster::session_message_header_codec::{
    SBE_BLOCK_LENGTH as SESSION_MESSAGE_BLOCK_LENGTH, SessionMessageHeaderEncoder,
};
use deepmsg_codec_cluster::session_open_event_codec::{
    SBE_BLOCK_LENGTH as SESSION_OPEN_BLOCK_LENGTH, SessionOpenEventEncoder,
};
use deepmsg_core::logbuffer::append::Appended;

/// The SBE header plus the `SessionMessageHeader` block.
const SESSION_HEADER_LENGTH: usize = MESSAGE_HEADER_LENGTH + SESSION_MESSAGE_BLOCK_LENGTH as usize;
/// An SBE variable-data header.
const VAR_DATA_HEADER_LENGTH: usize = 4;
/// The two seats the synthetic orders use.
const BUYER_SEAT: u16 = 1;
const SELLER_SEAT: u16 = 2;
const BUYER_ACCOUNT: u32 = 1;
const SELLER_ACCOUNT: u32 = 2;
/// The session the log frames name.
const SESSION_ID: i64 = 10;
/// The first order's price, and the resting quantity it buys. Each sell takes
/// one of it, so the resting order is the maker for every fill.
const PRICE: i64 = 10_000;
const RESTING_QTY: i64 = 1_000_000;
/// One command every millisecond.
const STEP_NS: i64 = 1_000_000;
/// The first command's timestamp.
const BASE_TS: i64 = 1_700_000_000_000_000_000;

fn synth_dir() -> PathBuf {
    std::env::var("DEEPBOOK_M8_SYNTH_DIR")
        .map_or_else(|_| std::env::temp_dir().join("m8-synth"), PathBuf::from)
}

fn commands() -> u64 {
    std::env::var("DEEPBOOK_M8_SYNTH_COMMANDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(10_000)
}

fn deepmsg_binary(name: &str) -> PathBuf {
    let root = std::env::var("DEEPBOOK_DEEPMSG_DIR").map_or_else(
        |_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../deepmsg"),
        PathBuf::from,
    );
    let profile = std::env::var("DEEPMSG_PROFILE").unwrap_or_else(|_| "release".to_owned());
    root.join("target").join(profile).join(name)
}

/// The archiving media driver, killed when the test ends.
struct Driver {
    child: Child,
    dir: PathBuf,
    log: PathBuf,
}

impl Drop for Driver {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn start_driver(root: &Path, base_port: u16) -> Driver {
    let aeron = root.join("aeron");
    let archive = root.join("archive");
    std::fs::create_dir_all(&aeron).expect("aeron dir");
    std::fs::create_dir_all(&archive).expect("archive dir");
    let log = root.join("driver.log");
    let stdout = std::fs::File::create(&log).expect("driver log");
    let stderr = stdout.try_clone().expect("driver log");
    let binary = deepmsg_binary("deepmsg-archiving-media-driver");
    let child = Process::new(&binary)
        .arg(format!("-Daeron.dir={}", aeron.display()))
        .arg("-Daeron.dir.delete.on.start=false")
        .arg("-Daeron.dir.delete.on.shutdown=false")
        .arg(format!("-Daeron.archive.dir={}", archive.display()))
        .arg("-Daeron.threading.mode=SHARED")
        .arg("-Daeron.archive.threading.mode=SHARED")
        .arg(format!(
            "-Daeron.archive.control.channel=aeron:udp?endpoint=localhost:{base_port}"
        ))
        .arg("-Daeron.archive.control.response.stream.id=20")
        .arg("-Daeron.archive.local.control.channel=aeron:ipc?term-length=64k")
        .arg("-Daeron.archive.local.control.stream.id=10")
        .arg("-Daeron.conductor.idle.strategy=spin")
        .arg("-Daeron.sender.idle.strategy=spin")
        .arg("-Daeron.receiver.idle.strategy=spin")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()
        .unwrap_or_else(|error| panic!("{}: {error}", binary.display()));
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        if text.contains("archive running") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the driver never started:\n{text}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    Driver {
        child,
        dir: aeron,
        log,
    }
}

/// A `SessionMessageHeader` frame carrying `payload`.
fn message_frame(session: i64, timestamp: i64, payload: &[u8]) -> Vec<u8> {
    let mut frame = vec![0_u8; SESSION_HEADER_LENGTH + payload.len()];
    {
        let encoder = SessionMessageHeaderEncoder::default().wrap(
            WriteBuf::new(&mut frame[..SESSION_HEADER_LENGTH]),
            MESSAGE_HEADER_LENGTH,
        );
        let mut header = encoder.header(0);
        let mut message = header.parent().expect("the encoder was just wrapped");
        message
            .leadership_term_id(0)
            .cluster_session_id(session)
            .timestamp(timestamp);
    }
    frame[SESSION_HEADER_LENGTH..].copy_from_slice(payload);
    frame
}

/// A `SessionOpenEvent` frame.
fn session_open_frame(session: i64, timestamp: i64) -> Vec<u8> {
    let channel = b"aeron:ipc";
    let principal: &[u8] = &[];
    let length = MESSAGE_HEADER_LENGTH
        + usize::from(SESSION_OPEN_BLOCK_LENGTH)
        + VAR_DATA_HEADER_LENGTH
        + channel.len()
        + VAR_DATA_HEADER_LENGTH
        + principal.len();
    let mut frame = vec![0_u8; length];
    {
        let encoder = SessionOpenEventEncoder::default()
            .wrap(WriteBuf::new(&mut frame[..length]), MESSAGE_HEADER_LENGTH);
        let mut header = encoder.header(0);
        let mut message = header.parent().expect("the encoder was just wrapped");
        message
            .leadership_term_id(0)
            .correlation_id(0)
            .cluster_session_id(session)
            .timestamp(timestamp)
            .response_stream_id(-1)
            .response_channel(channel)
            .encoded_principal(principal);
    }
    frame
}

fn cl_ord_id(prefix: char, index: u64) -> deepbook_engine_core::ClientOrderId {
    // 20 bytes: one letter and nineteen digits.
    format!("{prefix}{index:019}")
        .parse()
        .expect("client order id")
}

fn new_order(
    account: u32,
    id: deepbook_engine_core::ClientOrderId,
    side: Side,
    qty: i64,
) -> Command {
    Command::NewOrder(NewOrder {
        symbol: 1,
        account,
        cl_ord_id: id,
        side,
        price: Some(PRICE),
        qty,
        ord_type: OrdType::Limit,
        time_in_force: TimeInForce::GoodTillCanceled,
        post_only: false,
    })
}

fn bind_frame(seat: u16, account: u32, timestamp: i64) -> Vec<u8> {
    let envelope = Ingress::BindSeat(BindSeat {
        seat_id: seat,
        account_id: account,
        last_journal_seq: 0,
    })
    .encode()
    .expect("bind envelope");
    message_frame(SESSION_ID, timestamp, &envelope)
}

fn command_frame(seat: u16, command: &Command, timestamp: i64) -> Vec<u8> {
    let encoded = encode_command(command);
    let envelope = Ingress::SeatCommand(SeatCommand {
        seat_id: seat,
        epoch: 1,
        command: &encoded,
    })
    .encode()
    .expect("seat command envelope");
    message_frame(SESSION_ID, timestamp, &envelope)
}

/// Write every frame into one recording, and answer its id and stop.
fn record(driver: &Driver, count: u64) -> (i64, i64) {
    let mut client = Client::connect(&driver.dir).expect("the client connects");
    let mut context = ArchiveContext::new();
    context.aeron_dir = driver.dir.display().to_string();
    context.control_request_channel = Some("aeron:ipc?term-length=64k".to_owned());
    context.control_request_stream_id = 10;
    context.control_response_channel = Some("aeron:ipc?control-mode=response".to_owned());
    context.control_response_stream_id = 20;
    let mut archive = Archive::connect(
        &context,
        &mut client,
        &mut NoCredentials,
        Handlers::default(),
    )
    .expect("the archive connects");

    let channel = "aeron:udp?endpoint=localhost:40570";
    let stream_id = 9_001;
    let publication = client
        .add_exclusive_publication(channel, stream_id, Duration::from_secs(10))
        .expect("the publication");
    let reader = client
        .add_subscription(channel, stream_id, Duration::from_secs(10))
        .expect("the reader");
    // Name the publication's session, as the archive's own
    // `add_recorded_publication` does: an IPC recording subscription that does
    // not name the session does not link to the publication.
    let session = client
        .exclusive_publication(publication)
        .map(|publication| publication.session_id())
        .expect("the publication has a session");
    let recorded_channel =
        deepmsg_archive::client::archive::channel_with_session_id(channel, session)
            .expect("a channel");
    let subscription_id = archive
        .start_recording(&mut client, &recorded_channel, stream_id, true, false)
        .expect("the recording starts");

    let mut frames = Vec::new();
    frames.push(session_open_frame(SESSION_ID, BASE_TS - 1));
    frames.push(bind_frame(BUYER_SEAT, BUYER_ACCOUNT, BASE_TS - 1));
    frames.push(bind_frame(SELLER_SEAT, SELLER_ACCOUNT, BASE_TS - 1));
    let resting = new_order(BUYER_ACCOUNT, cl_ord_id('B', 0), Side::Buy, RESTING_QTY);
    frames.push(command_frame(BUYER_SEAT, &resting, BASE_TS));
    for index in 0..count {
        let sell = new_order(SELLER_ACCOUNT, cl_ord_id('S', index), Side::Sell, 1);
        frames.push(command_frame(
            SELLER_SEAT,
            &sell,
            BASE_TS + (index as i64 + 1) * STEP_NS,
        ));
    }
    eprintln!("synthetic: offering {} frames", frames.len());
    let deadline = Instant::now() + Duration::from_secs(600);
    let mut offered = 0_usize;
    while offered < frames.len() {
        match client.offer_exclusive(publication, &frames[offered]) {
            Some(Appended::Ok { .. }) => offered += 1,
            Some(Appended::EndOfLog | Appended::BackPressured | Appended::NotConnected) => {}
            other => panic!("the publication refused a frame: {other:?}"),
        }
        client.poll();
        drain(&mut client, reader);
        assert!(
            Instant::now() < deadline,
            "the publication took {offered} of {}",
            frames.len()
        );
    }
    eprintln!(
        "synthetic: {} frames offered, stopping the recording",
        frames.len()
    );
    archive
        .stop_recording_subscription(&mut client, subscription_id)
        .expect("the recording stops");

    // The listing names the recording and where it stopped.
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let mut found: Vec<(i64, i64)> = Vec::new();
        let mut consumer = |descriptor: &deepmsg_archive::client::RecordingDescriptor| {
            found.push((descriptor.recording_id, descriptor.stop_position));
        };
        let listed = archive.list_recordings(&mut client, -1, 16, &mut consumer);
        eprintln!("synthetic: listed={listed:?} found={found:?}");
        if let Some((recording_id, stop)) = found
            .into_iter()
            .filter(|(_, stop)| *stop >= 0)
            .max_by_key(|(id, _)| *id)
        {
            return (recording_id, stop);
        }
        assert!(
            Instant::now() < deadline,
            "the recording never got a stop position"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Poll the reader so the publication can rotate.
fn drain(client: &mut Client, subscription: i64) {
    if let Some(registration_id) = client
        .subscription(subscription)
        .and_then(|subscription| subscription.images().first())
        .map(deepmsg_client::image::Image::registration_id)
    {
        client.poll_image(subscription, registration_id, 1_000, |_fragment| {});
    }
}

/// Write the `recording.log` entry that names one stopped recording.
fn write_recording_log(cluster_dir: &Path, recording_id: i64, stop: i64) {
    std::fs::create_dir_all(cluster_dir).expect("cluster dir");
    let mut entry = vec![0_u8; 64];
    entry[0..8].copy_from_slice(&recording_id.to_le_bytes());
    entry[8..16].copy_from_slice(&0_i64.to_le_bytes()); // leadership term
    entry[16..24].copy_from_slice(&0_i64.to_le_bytes()); // term base
    entry[24..32].copy_from_slice(&stop.to_le_bytes()); // committed at stop
    entry[32..40].copy_from_slice(&0_i64.to_le_bytes()); // timestamp
    entry[40..44].copy_from_slice(&(-1_i32).to_le_bytes()); // consensus module
    entry[44..48].copy_from_slice(&0_i32.to_le_bytes()); // TERM, valid
    std::fs::write(cluster_dir.join("recording.log"), entry).expect("recording.log");
}

fn sink_config(root: &Path, to: i64, questdb: Option<&str>) -> config::SinkConfig {
    let mut args = vec![
        "--cluster-dir".to_owned(),
        root.join("cluster").display().to_string(),
        "--aeron-dir".to_owned(),
        root.join("aeron").display().to_string(),
        "--to".to_owned(),
        to.to_string(),
        "-Ddeepbook.engine.max-orders=1048576".to_owned(),
        "-Ddeepbook.engine.recent-window=1000000".to_owned(),
        "-Ddeepbook.m8.l2-bucket-ms=10".to_owned(),
    ];
    if let Some(questdb) = questdb {
        args.push("--questdb".to_owned());
        args.push(questdb.to_owned());
    }
    config::parse(args).expect("the sink configuration")
}

#[test]
#[ignore = "starts a media driver and generates a synthetic archive"]
fn generate_and_replay_a_synthetic_log() {
    let root = synth_dir();
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("run dir");
    let driver = start_driver(&root, 40_567);
    let count = commands();
    let (recording_id, stop) = record(&driver, count);
    write_recording_log(&root.join("cluster"), recording_id, stop);
    eprintln!("synthetic: recording stopped at {stop}");

    let questdb = std::env::var("DEEPBOOK_M8_SYNTH_QUESTDB").ok();
    let started = Instant::now();
    let stats = sink::run(sink_config(&root, stop, questdb.as_deref())).expect("the replay");
    let elapsed = started.elapsed();
    eprintln!(
        "synthetic: commands={count} messages={} events={} rows={} flushes={} fills={} \
         elapsed={:.3}s rows/s={:.0} book_hash={:016x} destination={:?} driver_log={}",
        stats.messages,
        stats.events,
        stats.rows,
        stats.flushes,
        stats.fills,
        elapsed.as_secs_f64(),
        stats.rows as f64 / elapsed.as_secs_f64(),
        stats.book_hash,
        stats.destination,
        driver.log.display()
    );
    assert_eq!(
        count + 3,
        stats.messages,
        "two binds, the resting buy and {count} sells; session opens are not session messages"
    );
    assert_eq!(
        count, stats.fills,
        "one match per sell; the resting buy is the other side of each"
    );

    if std::env::var_os("DEEPBOOK_M8_SYNTH_KEEP_DRIVER").is_some() {
        // The deploy scripts replay this directory afterwards; leave the
        // archive serving until the caller stops it.
        eprintln!(
            "synthetic: leaving the driver running (pid {})",
            driver.child.id()
        );
        std::mem::forget(driver);
    }
}

/// A handler that only counts session messages, for the live-replay test.
struct CountingHandler {
    messages: u64,
}

impl deepmsg_cluster_service::log_adapter::LogHandler for CountingHandler {
    fn on_log_event(
        &mut self,
        event: deepmsg_cluster_service::log_adapter::LogEvent<'_>,
    ) -> Result<(), deepmsg_cluster_service::ContainerError> {
        if let deepmsg_cluster_service::log_adapter::LogMessage::SessionMessage { .. } =
            event.message
        {
            self.messages = self.messages.saturating_add(1);
        }
        Ok(())
    }
}

/// Offer one frame, polling the reader so the publication can rotate.
fn offer_frame(
    client: &mut Client,
    publication: i64,
    reader: i64,
    frame: &[u8],
    deadline: Instant,
) {
    loop {
        match client.offer_exclusive(publication, frame) {
            Some(Appended::Ok { .. }) => return,
            Some(Appended::EndOfLog | Appended::BackPressured | Appended::NotConnected) => {}
            other => panic!("the publication refused a frame: {other:?}"),
        }
        client.poll();
        drain(client, reader);
        assert!(Instant::now() < deadline, "the frame was never accepted");
    }
}

/// The live half: a replay opened while the recording is still growing must
/// see the frames offered after it opened.
#[test]
#[ignore = "starts a media driver and follows an active recording"]
fn live_replay_follows_an_active_recording() {
    use deepbook_questdb_sink::archive::LiveReplay;

    let root = std::env::temp_dir().join(format!("m8-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).expect("run dir");
    let driver = start_driver(&root, 26_680);

    let mut client = Client::connect(&driver.dir).expect("the client connects");
    let mut context = ArchiveContext::new();
    context.aeron_dir = driver.dir.display().to_string();
    context.control_request_channel = Some("aeron:ipc?term-length=64k".to_owned());
    context.control_request_stream_id = 10;
    context.control_response_channel = Some("aeron:ipc?control-mode=response".to_owned());
    context.control_response_stream_id = 20;
    let mut archive = Archive::connect(
        &context,
        &mut client,
        &mut NoCredentials,
        Handlers::default(),
    )
    .expect("the archive connects");

    let channel = "aeron:udp?endpoint=localhost:26671";
    let stream_id = 9_002;
    let publication = client
        .add_exclusive_publication(channel, stream_id, Duration::from_secs(10))
        .expect("the publication");
    let reader = client
        .add_subscription(channel, stream_id, Duration::from_secs(10))
        .expect("the reader");
    let session = client
        .exclusive_publication(publication)
        .map(|publication| publication.session_id())
        .expect("the publication has a session");
    let recorded_channel =
        deepmsg_archive::client::archive::channel_with_session_id(channel, session)
            .expect("a channel");
    let subscription_id = archive
        .start_recording(&mut client, &recorded_channel, stream_id, true, false)
        .expect("the recording starts");

    let mut setup = vec![
        session_open_frame(SESSION_ID, BASE_TS - 1),
        bind_frame(BUYER_SEAT, BUYER_ACCOUNT, BASE_TS - 1),
        bind_frame(SELLER_SEAT, SELLER_ACCOUNT, BASE_TS - 1),
    ];
    let resting = new_order(BUYER_ACCOUNT, cl_ord_id('B', 0), Side::Buy, RESTING_QTY);
    setup.push(command_frame(BUYER_SEAT, &resting, BASE_TS));
    let mut first = Vec::new();
    let mut rest = Vec::new();
    for index in 0..100_u64 {
        let sell = new_order(SELLER_ACCOUNT, cl_ord_id('S', index), Side::Sell, 1);
        let frame = command_frame(SELLER_SEAT, &sell, BASE_TS + (index as i64 + 1) * STEP_NS);
        if index < 50 {
            first.push(frame);
        } else {
            rest.push(frame);
        }
    }

    let deadline = Instant::now() + Duration::from_secs(300);
    for frame in setup.iter().chain(first.iter()) {
        offer_frame(&mut client, publication, reader, frame, deadline);
    }
    // The active descriptor names the recording and its current stop.
    let mut found = None;
    let mut consumer = |descriptor: &deepmsg_archive::client::RecordingDescriptor| {
        found = Some((descriptor.recording_id, descriptor.stop_position));
    };
    archive
        .list_recordings(&mut client, -1, 16, &mut consumer)
        .expect("list recordings");
    let (recording_id, _) = found.expect("the active recording is listed");

    let archive_config = sink_config(&root, 0, None).archive;
    let mut live = LiveReplay::open(&archive_config, recording_id, 0, None).expect("live replay");
    let mut handler = CountingHandler { messages: 0 };
    let poll = live.poll(i64::MAX, &mut handler).expect("first poll");
    assert!(
        poll.position >= 0 && poll.read > 0,
        "the first poll saw no frames: {:?}",
        poll
    );
    let before = handler.messages;

    for frame in &rest {
        offer_frame(&mut client, publication, reader, frame, deadline);
    }
    let until = Instant::now() + Duration::from_secs(30);
    let mut after = before;
    while Instant::now() < until {
        let poll = live.poll(i64::MAX, &mut handler).expect("follow poll");
        after = handler.messages;
        if after > before {
            assert!(poll.position > 0);
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert!(
        after > before,
        "the live replay did not see the frames offered after it opened (before {before}, after {after})"
    );
    live.close();
    archive
        .stop_recording_subscription(&mut client, subscription_id)
        .expect("the recording stops");
    let _ = std::fs::remove_dir_all(root);
}
