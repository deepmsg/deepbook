//! The DeepOUCH open-loop client.
//!
//! One event loop owns every connection: a non-blocking socket, a partial
//! decoder and an outbound buffer per connection, and one absolute-time pacer
//! for the whole process. Nothing sleeps per order and nothing takes a lock:
//! the reader and the sender are the same thread.
//!
//! Two workloads:
//!
//! - **pipe**: a BUY LIMIT IOC below the book; every order is acknowledged and
//!   cancelled, so the book never grows.
//! - **crossing**: per connection, an even order is a resting 1-lot BUY LIMIT
//!   and the next odd order is a 1-lot SELL LIMIT IOC at the same tick. One
//!   TCP stream + one cluster session means FIFO, so the odd order fills the
//!   even one; the book holds at most one order per seat. The same account
//!   trades, which needs the engine's `self-trade=none` (its default).

use std::collections::HashMap;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use deepbook_ouch::wire::{self, Message, liquidity, ord_type, side, tif};

use crate::idle::Idle;
use crate::pacer::Pacer;
use crate::report::Report;
use crate::seats::SeatSpec;

/// Keep a connection's unsent bytes bounded; a client that cannot write is a
/// client failure, not a server result.
const MAX_OUTBOUND_BYTES: usize = 64 << 20;
/// How long a login may take.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a client heartbeat is sent on an idle connection.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);
/// The read buffer one turn uses.
const READ_BUFFER: usize = 16 << 10;

/// One connection's target.
#[derive(Clone, Debug)]
pub struct SeatTarget {
    /// The gateway address.
    pub address: SocketAddr,
    /// The seat and its token.
    pub seat: SeatSpec,
}

/// What the connection sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Workload {
    /// A BUY LIMIT IOC below the book.
    Pipe {
        /// Price in ticks.
        price: i64,
        /// Quantity.
        qty: u64,
        /// Symbol id.
        symbol: u16,
    },
    /// Even orders rest, odd orders cross them.
    Crossing {
        /// Price in ticks.
        price: i64,
        /// Quantity per order.
        qty: u64,
        /// Symbol id.
        symbol: u16,
    },
}

impl Workload {
    fn order(self, cl_ord_id: u64, ordinal: u64) -> Message {
        match self {
            Self::Pipe { price, qty, symbol } => Message::EnterOrder {
                cl_ord_id,
                price,
                qty,
                symbol,
                side: side::BUY,
                ord_type: ord_type::LIMIT,
                tif: tif::IOC,
                flags: 0,
            },
            Self::Crossing { price, qty, symbol } => {
                let (order_side, order_tif) = if ordinal.is_multiple_of(2) {
                    (side::BUY, tif::DAY)
                } else {
                    (side::SELL, tif::IOC)
                };
                Message::EnterOrder {
                    cl_ord_id,
                    price,
                    qty,
                    symbol,
                    side: order_side,
                    ord_type: ord_type::LIMIT,
                    tif: order_tif,
                    flags: 0,
                }
            }
        }
    }
}

/// What one run should do.
#[derive(Clone, Debug)]
pub struct OuchBenchConfig {
    /// Every connection the process owns.
    pub connections: Vec<SeatTarget>,
    /// Orders per second, all connections together; `0` is unlimited.
    pub rate_per_second: u64,
    /// Measured orders, all connections together.
    pub samples: u64,
    /// Orders sent before the first measured one.
    pub warmup: u64,
    /// The whole run's deadline.
    pub timeout: Duration,
    /// The order pattern.
    pub workload: Workload,
    /// Optional per-second series.
    pub series: Option<PathBuf>,
    /// The first `cl_ord_id` (minus one) for the first connection.
    ///
    /// The engine's idempotency window is per account, so two processes that
    /// both start at 1 make the second run's orders look like replays of the
    /// first. A fresh base per process avoids that; the CLI uses the start
    /// time unless `--cl-ord-base` says otherwise.
    pub cl_ord_base: u64,
}

/// Why a run stopped.
#[derive(Debug)]
pub enum OuchError {
    /// A socket operation failed.
    Io(io::Error),
    /// A frame could not be built or decoded.
    Wire(String),
    /// The configuration cannot produce a run.
    Config(String),
    /// The peer closed the connection.
    Closed(u16),
    /// The client's own outbound buffer reached its cap.
    Overloaded(u16),
}

impl fmt::Display for OuchError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "{error}"),
            Self::Wire(detail) => write!(formatter, "wire: {detail}"),
            Self::Config(detail) => write!(formatter, "configuration: {detail}"),
            Self::Closed(seat) => {
                write!(formatter, "seat {seat}: the gateway closed the connection")
            }
            Self::Overloaded(seat) => write!(formatter, "seat {seat}: the client's outbound cap"),
        }
    }
}

impl std::error::Error for OuchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for OuchError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// The run's outcome.
#[derive(Clone, Debug)]
pub struct OuchReport {
    /// All connections aggregated.
    pub aggregate: Report,
    /// One report per seat.
    pub per_connection: Vec<(u16, Report)>,
    /// The warm-up order count, so a caller can subtract the warm-up fills.
    pub warmup: u64,
    /// The base the `cl_ord_id`s started from.
    pub cl_ord_base: u64,
}

impl OuchReport {
    /// One JSON object: the aggregate plus the per-seat summaries.
    #[must_use]
    pub fn to_json(&self) -> String {
        let mut out = String::from("{\"aggregate\":");
        out.push_str(&self.aggregate.to_json());
        out.push_str(",\"warmup\":");
        out.push_str(&self.warmup.to_string());
        out.push_str(",\"cl_ord_base\":");
        out.push_str(&self.cl_ord_base.to_string());
        out.push_str(",\"per_connection\":[");
        for (index, (seat, report)) in self.per_connection.iter().enumerate() {
            if index > 0 {
                out.push(',');
            }
            out.push_str("{\"seat\":");
            out.push_str(&seat.to_string());
            out.push_str(",\"report\":");
            out.push_str(&report.to_json());
            out.push('}');
        }
        out.push_str("]}");
        out
    }
}

struct Inflight {
    queued_at: Instant,
    measured: bool,
    ordinal: u64,
}

struct Connection {
    seat: SeatSpec,
    stream: TcpStream,
    decoder: Vec<u8>,
    outbound: Vec<u8>,
    offset: usize,
    inflight: HashMap<u64, Inflight>,
    next_ordinal: u64,
    cl_ord_base: u64,
    samples: Vec<u64>,
    completed: u64,
    rejected: u64,
    fills: u64,
    filled_qty: u64,
    sent: u64,
    window_sent: u64,
    /// Measured orders that have completed. Warmup completions do not count,
    /// so `window_sent - window_completed` is the measured outstanding.
    window_completed: u64,
    /// The continuous high-water mark of `window_sent - window_completed`.
    window_peak_inflight: u64,
    measured_first: Option<Instant>,
    measured_last: Option<Instant>,
    last_report: Option<Instant>,
    last_completed: Option<u64>,
    last_heartbeat: Instant,
    closed: bool,
}

impl Connection {
    fn connect(target: &SeatTarget, cl_ord_base: u64) -> Result<Self, OuchError> {
        let token = target
            .seat
            .token
            .ok_or_else(|| OuchError::Config("an OUCH seat needs a token".to_owned()))?;
        let mut stream = TcpStream::connect_timeout(&target.address, Duration::from_secs(5))?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_millis(100)))?;
        write_message(
            &mut stream,
            &Message::LoginRequest {
                seat_id: target.seat.seat_id,
                token,
                requested_seq: u64::MAX,
            },
        )?;
        let mut decoder = Vec::new();
        let deadline = Instant::now() + LOGIN_TIMEOUT;
        loop {
            match read_one(&mut stream, &mut decoder, deadline)? {
                Message::LoginAccepted { .. } => break,
                Message::LoginRejected { reason } => {
                    return Err(OuchError::Config(format!(
                        "seat {} login rejected (reason {reason})",
                        target.seat.seat_id
                    )));
                }
                _ => {}
            }
        }
        stream.set_nonblocking(true)?;
        Ok(Self {
            seat: target.seat.clone(),
            stream,
            decoder: Vec::new(),
            outbound: Vec::new(),
            offset: 0,
            inflight: HashMap::new(),
            next_ordinal: 0,
            cl_ord_base,
            samples: Vec::new(),
            completed: 0,
            rejected: 0,
            fills: 0,
            filled_qty: 0,
            sent: 0,
            window_sent: 0,
            window_completed: 0,
            window_peak_inflight: 0,
            measured_first: None,
            measured_last: None,
            last_report: None,
            last_completed: None,
            last_heartbeat: Instant::now(),
            closed: false,
        })
    }

    fn queue(
        &mut self,
        ordinal: u64,
        measured: bool,
        now: Instant,
        workload: Workload,
    ) -> Result<(), OuchError> {
        if self.outbound.len().saturating_sub(self.offset) >= MAX_OUTBOUND_BYTES {
            return Err(OuchError::Overloaded(self.seat.seat_id));
        }
        let cl_ord_id = self.cl_ord_base.wrapping_add(ordinal).wrapping_add(1);
        let message = workload.order(cl_ord_id, ordinal);
        let frame = wire::encode(&message).map_err(|error| OuchError::Wire(error.to_string()))?;
        self.outbound.extend_from_slice(&frame);
        self.next_ordinal = ordinal.saturating_add(1);
        self.sent = self.sent.saturating_add(1);
        self.inflight.insert(
            cl_ord_id,
            Inflight {
                queued_at: now,
                measured,
                ordinal,
            },
        );
        if measured {
            self.window_sent = self.window_sent.saturating_add(1);
            let outstanding = self.window_sent.saturating_sub(self.window_completed);
            self.window_peak_inflight = self.window_peak_inflight.max(outstanding);
            self.measured_first.get_or_insert(now);
            self.measured_last = Some(now);
        }
        Ok(())
    }

    fn drain(&mut self) -> Result<usize, OuchError> {
        let mut decoded = 0_usize;
        let mut buffer = [0_u8; READ_BUFFER];
        loop {
            match self.stream.read(&mut buffer) {
                Ok(0) => {
                    self.closed = true;
                    return Ok(decoded);
                }
                Ok(count) => self.decoder.extend_from_slice(&buffer[..count]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(OuchError::Io(error)),
            }
        }
        loop {
            match wire::decode(&self.decoder) {
                Ok((message, used)) => {
                    self.decoder.drain(..used);
                    self.on_message(message)?;
                    decoded = decoded.saturating_add(1);
                }
                Err(wire::FrameError::Truncated) => break,
                Err(error) => return Err(OuchError::Wire(error.to_string())),
            }
        }
        Ok(decoded)
    }

    fn on_message(&mut self, message: Message) -> Result<(), OuchError> {
        match message {
            Message::OrderAccepted { cl_ord_id, .. } | Message::OrderCanceled { cl_ord_id, .. } => {
                self.first_report(cl_ord_id);
            }
            Message::OrderExecuted {
                cl_ord_id,
                fill_qty,
                liquidity: fill_liquidity,
                ..
            } => {
                // A trade produces one OrderExecuted for each side. Workload B
                // keeps both sides on the same seat, so counting every frame
                // would double the trade count; the taker's frame is the one
                // trade. The maker's frame still completes its own order.
                if fill_liquidity == liquidity::TAKER {
                    self.fills = self.fills.saturating_add(1);
                    self.filled_qty = self.filled_qty.saturating_add(fill_qty);
                }
                self.first_report(cl_ord_id);
            }
            Message::OrderRejected { cl_ord_id, .. } => {
                self.rejected = self.rejected.saturating_add(1);
                self.first_report(cl_ord_id);
            }
            Message::OrderReplaced { req_cl_ord_id, .. } => {
                self.first_report(req_cl_ord_id);
            }
            Message::Logout { .. } => self.closed = true,
            Message::ServerHeartbeat | Message::ClientHeartbeat => {}
            Message::LoginAccepted { .. } | Message::LoginRejected { .. } => {}
            _ => {}
        }
        Ok(())
    }

    fn first_report(&mut self, cl_ord_id: u64) {
        let now = Instant::now();
        self.last_report = Some(now);
        if let Some(inflight) = self.inflight.remove(&cl_ord_id) {
            self.completed = self.completed.saturating_add(1);
            self.last_completed = Some(
                self.last_completed
                    .map_or(inflight.ordinal, |last| last.max(inflight.ordinal)),
            );
            if inflight.measured {
                self.window_completed = self.window_completed.saturating_add(1);
                self.samples.push(
                    u64::try_from(now.saturating_duration_since(inflight.queued_at).as_nanos())
                        .unwrap_or(u64::MAX),
                );
            }
        }
    }

    fn flush(&mut self) -> Result<(), OuchError> {
        while self.offset < self.outbound.len() {
            match self.stream.write(&self.outbound[self.offset..]) {
                Ok(0) => {
                    self.closed = true;
                    break;
                }
                Ok(count) => self.offset += count,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(OuchError::Io(error)),
            }
        }
        if self.offset == self.outbound.len() {
            self.outbound.clear();
            self.offset = 0;
        }
        Ok(())
    }

    fn heartbeat(&mut self, now: Instant) -> Result<(), OuchError> {
        if now.saturating_duration_since(self.last_heartbeat) < HEARTBEAT_INTERVAL {
            return Ok(());
        }
        let frame = wire::encode(&Message::ClientHeartbeat)
            .map_err(|error| OuchError::Wire(error.to_string()))?;
        self.outbound.extend_from_slice(&frame);
        self.last_heartbeat = now;
        Ok(())
    }

    fn report(&self, elapsed: Duration) -> Report {
        let window_elapsed = match (self.measured_first, self.measured_last) {
            (Some(first), Some(last)) => last.saturating_duration_since(first),
            _ => Duration::ZERO,
        };
        Report {
            sent: self.sent,
            completed: self.completed,
            rejected: self.rejected,
            unanswered: u64::try_from(self.inflight.len()).unwrap_or(u64::MAX),
            elapsed,
            samples_ns: self.samples.clone(),
            fills: self.fills,
            filled_qty: self.filled_qty,
            late_orders: 0,
            max_lateness_ns: 0,
            window_sent: self.window_sent,
            window_peak_inflight: self.window_peak_inflight,
            window_elapsed,
        }
    }
}

fn write_message(stream: &mut TcpStream, message: &Message) -> Result<(), OuchError> {
    let frame = wire::encode(message).map_err(|error| OuchError::Wire(error.to_string()))?;
    stream.write_all(&frame)?;
    Ok(())
}

fn read_one(
    stream: &mut TcpStream,
    decoder: &mut Vec<u8>,
    deadline: Instant,
) -> Result<Message, OuchError> {
    let mut buffer = [0_u8; 4096];
    loop {
        match wire::decode(decoder) {
            Ok((message, used)) => {
                decoder.drain(..used);
                return Ok(message);
            }
            Err(wire::FrameError::Truncated) => {}
            Err(error) => return Err(OuchError::Wire(error.to_string())),
        }
        match stream.read(&mut buffer) {
            Ok(0) => return Err(OuchError::Closed(0)),
            Ok(count) => decoder.extend_from_slice(&buffer[..count]),
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::TimedOut =>
            {
                if Instant::now() >= deadline {
                    return Err(OuchError::Config("login timed out".to_owned()));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(OuchError::Io(error)),
        }
    }
}

struct Series {
    file: Option<std::fs::File>,
    started: Instant,
    last: Instant,
}

impl Series {
    fn new(path: Option<&PathBuf>, start: Instant) -> Result<Self, OuchError> {
        let file = path
            .map(std::fs::File::create)
            .transpose()
            .map_err(OuchError::Io)?;
        Ok(Self {
            file,
            started: start,
            last: start,
        })
    }

    fn maybe_write(
        &mut self,
        now: Instant,
        sent: u64,
        completed: u64,
        fills: u64,
        rejected: u64,
        unanswered: u64,
    ) -> Result<(), OuchError> {
        let Some(file) = self.file.as_mut() else {
            return Ok(());
        };
        if now.saturating_duration_since(self.last) < Duration::from_secs(1) {
            return Ok(());
        }
        self.last = now;
        writeln!(
            file,
            "{{\"t_ms\":{},\"sent\":{},\"completed\":{},\"fills\":{},\"rejected\":{},\"unanswered\":{}}}",
            now.saturating_duration_since(self.started).as_millis(),
            sent,
            completed,
            fills,
            rejected,
            unanswered
        )
        .map_err(OuchError::Io)?;
        file.flush().map_err(OuchError::Io)
    }
}

/// Poll every connection's socket until `deadline`, idling only when a pass
/// read nothing. This is the Aeron benchmark rig's pacing wait: the read path
/// keeps running inside the wait, so a report is decoded when it arrives
/// rather than at the next send slot.
fn poll_until(
    deadline: Instant,
    connections: &mut [Connection],
    idle: Idle,
) -> Result<(), OuchError> {
    loop {
        if Instant::now() >= deadline {
            return Ok(());
        }
        let mut progressed = false;
        for connection in connections.iter_mut() {
            if !connection.closed && connection.drain()? > 0 {
                progressed = true;
            }
        }
        if !progressed {
            idle.idle();
        }
    }
}

/// Run one process: every connection, one pacer, one event loop.
///
/// # Errors
///
/// [`OuchError`] when a connection cannot log in, a frame fails, or the
/// client's own buffers fill.
pub fn run(config: &OuchBenchConfig) -> Result<OuchReport, OuchError> {
    if config.samples == 0 {
        return Err(OuchError::Config("samples must be positive".to_owned()));
    }
    if config.connections.is_empty() {
        return Err(OuchError::Config(
            "at least one connection is required".to_owned(),
        ));
    }
    let total = config
        .samples
        .checked_add(config.warmup)
        .ok_or_else(|| OuchError::Config("samples + warmup overflows".to_owned()))?;

    let mut connections = Vec::with_capacity(config.connections.len());
    for (index, target) in config.connections.iter().enumerate() {
        let base = config
            .cl_ord_base
            .wrapping_add((index as u64).wrapping_mul(1_000_000_000));
        connections.push(Connection::connect(target, base)?);
    }

    let start = Instant::now();
    let deadline = start + config.timeout;
    let idle = Idle::from_env();
    let mut pacer = Pacer::new(config.rate_per_second, total, start);
    // One interval of lateness is normal scheduling jitter. Only a client
    // that missed a whole deadline is "late" in the gate's sense.
    let late_threshold = pacer.interval().unwrap_or(Duration::ZERO);
    let mut series = Series::new(config.series.as_ref(), start)?;
    let mut next_connection = 0_usize;
    let mut global_ordinal = 0_u64;
    let mut sent = 0_u64;
    let mut first_send: Option<Instant> = None;
    let mut measured_first: Option<Instant> = None;
    let mut measured_last: Option<Instant> = None;
    let mut window_sent = 0_u64;
    let mut window_peak_inflight = 0_u64;
    let mut late_orders = 0_u64;
    let mut max_lateness_ns = 0_u64;

    loop {
        for connection in &mut connections {
            if !connection.closed {
                let _ = connection.drain()?;
            }
        }
        let now = Instant::now();
        for connection in &mut connections {
            if !connection.closed {
                connection.heartbeat(now)?;
            }
        }

        let due = pacer.due(now);
        if due.count > 0 && due.lateness > late_threshold {
            late_orders = late_orders.saturating_add(due.count);
            max_lateness_ns =
                max_lateness_ns.max(u64::try_from(due.lateness.as_nanos()).unwrap_or(u64::MAX));
        }
        for _ in 0..due.count {
            let index = next_connection % connections.len();
            next_connection = next_connection.saturating_add(1);
            let measured = global_ordinal >= config.warmup;
            let ordinal = connections[index].next_ordinal;
            let now = Instant::now();
            connections[index].queue(ordinal, measured, now, config.workload)?;
            first_send.get_or_insert(now);
            if measured {
                window_sent = window_sent.saturating_add(1);
                measured_first.get_or_insert(now);
                measured_last = Some(now);
            }
            global_ordinal = global_ordinal.saturating_add(1);
            sent = sent.saturating_add(1);
        }

        // The measured outstanding can only rise on a send, so the burst's
        // end is where the aggregate high-water mark can move.
        let window_inflight: u64 = connections
            .iter()
            .map(|connection| {
                connection
                    .window_sent
                    .saturating_sub(connection.window_completed)
            })
            .sum();
        window_peak_inflight = window_peak_inflight.max(window_inflight);

        for connection in &mut connections {
            if !connection.closed {
                connection.flush()?;
            }
        }

        let unanswered: u64 = connections
            .iter()
            .map(|connection| u64::try_from(connection.inflight.len()).unwrap_or(u64::MAX))
            .sum();
        let completed: u64 = connections
            .iter()
            .map(|connection| connection.completed)
            .sum();
        let fills: u64 = connections.iter().map(|connection| connection.fills).sum();
        let rejected: u64 = connections
            .iter()
            .map(|connection| connection.rejected)
            .sum();
        series.maybe_write(Instant::now(), sent, completed, fills, rejected, unanswered)?;

        let now = Instant::now();
        if global_ordinal >= total && unanswered == 0 {
            break;
        }
        if now >= deadline {
            break;
        }
        if connections.iter().all(|connection| connection.closed) {
            break;
        }
        if let Some(wait) = pacer.time_to_next(now) {
            // Poll the sockets while waiting for the next send slot, the way
            // the Aeron benchmark rig does: the RTT sample is taken in
            // `drain()`, so sleeping the interval (or a 50 us slice of it)
            // leaves the reports in the socket until the next wake. The idle
            // is a spin (or yield) with no sleep syscall, and it resets
            // implicitly as soon as a read makes progress.
            poll_until(now + wait, &mut connections, idle)?;
        } else if due.count == 0 {
            // After the last send the loop drains the tail; poll rather than
            // sleeping a whole slice.
            poll_until(
                Instant::now() + Duration::from_micros(50),
                &mut connections,
                idle,
            )?;
        }
    }

    let last_event = connections
        .iter()
        .filter_map(|connection| connection.last_report)
        .max()
        .unwrap_or_else(Instant::now);
    let elapsed = first_send.map_or(Duration::ZERO, |first| {
        last_event.max(first).saturating_duration_since(first)
    });
    let window_elapsed = match (measured_first, measured_last) {
        (Some(first), Some(last)) => last.saturating_duration_since(first),
        _ => Duration::ZERO,
    };

    let mut samples = Vec::new();
    let mut completed = 0_u64;
    let mut rejected = 0_u64;
    let mut fills = 0_u64;
    let mut filled_qty = 0_u64;
    let mut per_connection = Vec::with_capacity(connections.len());
    for connection in &connections {
        let report = connection.report(elapsed);
        samples.extend_from_slice(&report.samples_ns);
        completed = completed.saturating_add(report.completed);
        rejected = rejected.saturating_add(report.rejected);
        fills = fills.saturating_add(report.fills);
        filled_qty = filled_qty.saturating_add(report.filled_qty);
        per_connection.push((connection.seat.seat_id, report));
    }
    let unanswered: u64 = connections
        .iter()
        .map(|connection| u64::try_from(connection.inflight.len()).unwrap_or(u64::MAX))
        .sum();
    if unanswered > 0 {
        let mut missing: Vec<u64> = Vec::new();
        let mut last_completed = None;
        for connection in &connections {
            for cl_ord_id in connection.inflight.keys() {
                if let Some(ordinal) = cl_ord_id
                    .checked_sub(connection.cl_ord_base)
                    .and_then(|value| value.checked_sub(1))
                {
                    missing.push(ordinal);
                }
            }
            last_completed = last_completed.max(connection.last_completed);
        }
        missing.sort_unstable();
        eprintln!(
            "ouch-bench: unanswered {} (last completed ordinal {:?}); missing ordinals {:?}{}",
            missing.len(),
            last_completed,
            &missing[..missing.len().min(20)],
            if missing.len() > 20 { " ..." } else { "" }
        );
    }
    let aggregate = Report {
        sent,
        completed,
        rejected,
        unanswered,
        elapsed,
        samples_ns: samples,
        fills,
        filled_qty,
        late_orders,
        max_lateness_ns,
        window_sent,
        window_peak_inflight,
        window_elapsed,
    };
    Ok(OuchReport {
        aggregate,
        per_connection,
        warmup: config.warmup,
        cl_ord_base: config.cl_ord_base,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn order(workload: Workload, ordinal: u64) -> Message {
        workload.order(ordinal + 1, ordinal)
    }

    #[test]
    fn crossing_alternates_the_resting_buy_and_the_crossing_sell() {
        let workload = Workload::Crossing {
            price: 10_025,
            qty: 1,
            symbol: 1,
        };
        let Message::EnterOrder {
            side: maker_side,
            tif: maker_tif,
            ..
        } = order(workload, 0)
        else {
            panic!("an EnterOrder");
        };
        assert_eq!(side::BUY, maker_side);
        assert_eq!(tif::DAY, maker_tif);

        let Message::EnterOrder {
            side: taker_side,
            tif: taker_tif,
            ..
        } = order(workload, 1)
        else {
            panic!("an EnterOrder");
        };
        assert_eq!(side::SELL, taker_side);
        assert_eq!(tif::IOC, taker_tif);
    }

    #[test]
    fn the_pipe_is_an_ioc_buy() {
        let Message::EnterOrder {
            side: order_side,
            tif: order_tif,
            ..
        } = order(
            Workload::Pipe {
                price: 10_025,
                qty: 1,
                symbol: 1,
            },
            0,
        )
        else {
            panic!("an EnterOrder");
        };
        assert_eq!(side::BUY, order_side);
        assert_eq!(tif::IOC, order_tif);
    }
}
