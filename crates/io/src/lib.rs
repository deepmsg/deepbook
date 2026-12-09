//! Completion event loop: epoll and io_uring behind one trait (M5).
//!
//! The gateway drives both backends the same way: it arms an accept, arms one
//! read per connection, submits a write, and consumes completions. The epoll
//! backend is readiness-based underneath and turns readiness into the same
//! completions by performing the non-blocking read/write when `wait` returns;
//! the io_uring backend submits real operations and reports their results.
//!
//! # The unsafe boundary
//!
//! This crate is the only place that needs `unsafe`: wrapping an accepted raw
//! file descriptor in an [`OwnedFd`] and zeroing the `sockaddr_storage` the
//! kernel fills in. Both are marked and justified inline. Everything the
//! gateway touches is safe.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use mio::net::TcpListener as MioListener;
use mio::net::TcpStream as MioStream;
use mio::{Events, Interest, Poll, Token};

mod uring;

pub use uring::UringLoop;

/// One read may take this many bytes; the FIX decoder buffers the rest.
pub const READ_BUFFER: usize = 64 * 1024;

/// Which backend [`open`] builds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BackendKind {
    /// `mio` over epoll: readiness turned into completions.
    #[default]
    Epoll,
    /// `io_uring`: real completion operations.
    Uring,
}

/// One completion the loop produced.
#[derive(Debug)]
pub enum Event {
    /// A connection was accepted; its id is the handle for every other call.
    Accepted {
        /// The backend's connection id.
        id: u64,
        /// The peer's address.
        peer: SocketAddr,
    },
    /// An accept failed (the acceptor re-arms and logs).
    AcceptFailed(io::Error),
    /// A read finished; the bytes are in [`EventLoop::read_data`].
    Read {
        /// Connection id.
        id: u64,
        /// Bytes read, `Ok(0)` for end of stream, or the error.
        result: io::Result<usize>,
    },
    /// A write finished.
    Written {
        /// Connection id.
        id: u64,
        /// Bytes written, or the error.
        result: io::Result<usize>,
    },
}

/// A completion event loop.
pub trait EventLoop: Send {
    /// The bound address.
    ///
    /// # Errors
    ///
    /// The listener has no address.
    fn local_addr(&self) -> io::Result<SocketAddr>;

    /// Arm the next accept.
    ///
    /// # Errors
    ///
    /// The accept operation could not be submitted.
    fn start_accept(&mut self) -> io::Result<()>;

    /// Arm one read for `id`; its bytes arrive in [`Self::read_data`].
    ///
    /// # Errors
    ///
    /// The read could not be armed.
    fn start_read(&mut self, id: u64) -> io::Result<()>;

    /// Stop arming reads for `id`; the connection stays open for writes.
    ///
    /// The gateway uses this to stop accepting orders when a peer's outbound
    /// report queue reaches its high-water mark. An already armed read may
    /// still complete; the caller simply must not arm the next one.
    ///
    /// # Errors
    ///
    /// The interest could not be changed.
    fn stop_read(&mut self, id: u64) -> io::Result<()>;

    /// Submit `bytes` for `id`. The bytes are copied.
    ///
    /// # Errors
    ///
    /// The write could not be submitted.
    fn submit_write(&mut self, id: u64, bytes: &[u8]) -> io::Result<()>;

    /// The bytes of the last completed read for `id`.
    fn read_data(&self, id: u64) -> &[u8];

    /// Close `id`.
    ///
    /// The io_uring backend cancels the connection's outstanding read and
    /// write, so the descriptor and its buffers are released when the kernel
    /// posts their completions; a peer that has gone quiet without closing
    /// must not pin them. The epoll backend forgets the connection at once.
    fn close(&mut self, id: u64);

    /// Wait for completions, appending them to `events`.
    ///
    /// # Errors
    ///
    /// The poller failed.
    fn wait(&mut self, timeout: Duration, events: &mut Vec<Event>) -> io::Result<()>;
}

/// Bind `addr` with the chosen backend.
///
/// # Errors
///
/// The address cannot be bound, or io_uring is unavailable on this kernel.
pub fn open(kind: BackendKind, addr: SocketAddr) -> io::Result<Box<dyn EventLoop>> {
    match kind {
        BackendKind::Epoll => Ok(Box::new(EpollLoop::bind(addr)?)),
        BackendKind::Uring => Ok(Box::new(UringLoop::bind(addr)?)),
    }
}

const LISTENER_TOKEN: Token = Token(0);
const EVENT_CAPACITY: usize = 256;

// ---------------------------------------------------------------------------
// epoll

struct EpollConnection {
    stream: MioStream,
    read_buffer: Vec<u8>,
    write_buffer: Vec<u8>,
    write_offset: usize,
    reading: bool,
    writing: bool,
    /// The interest the kernel currently holds for this connection, as
    /// `(readable, writable)`. `update_interest` skips the `epoll_ctl` when
    /// the target matches: the gateway re-arms a read after every packet, and
    /// the kernel interest usually did not change.
    registered: Option<(bool, bool)>,
}

/// `mio`/epoll: readiness converted to completions.
pub struct EpollLoop {
    poll: Poll,
    listener: MioListener,
    events: Events,
    connections: HashMap<u64, EpollConnection>,
    next_id: u64,
    accepting: bool,
    /// Completions produced while submitting, drained by the next `wait`.
    pending: VecDeque<Event>,
    /// Reused readiness buffer; `poll` fills `events`, this copies the fields
    /// that can be read without holding the `Events` borrow.
    tokens: Vec<(Token, bool, bool, bool, bool)>,
}

impl EpollLoop {
    /// Bind `addr`.
    ///
    /// # Errors
    ///
    /// The address cannot be bound or the poller cannot be created.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        let mut listener = MioListener::from_std(listener);
        let poll = Poll::new()?;
        poll.registry()
            .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)?;
        Ok(Self {
            poll,
            listener,
            events: Events::with_capacity(EVENT_CAPACITY),
            connections: HashMap::new(),
            next_id: 1,
            accepting: false,
            pending: VecDeque::new(),
            tokens: Vec::with_capacity(EVENT_CAPACITY),
        })
    }

    fn update_interest(&mut self, id: u64) -> io::Result<()> {
        let Some((reading, writing, registered)) = self.connections.get(&id).map(|connection| {
            (
                connection.reading,
                connection.writing,
                connection.registered,
            )
        }) else {
            return Ok(());
        };
        // With neither side armed, leave the kernel registration alone: it
        // still holds the last interest, and `registered` says so.
        if !reading && !writing {
            return Ok(());
        }
        let want = (reading, writing);
        if registered == Some(want) {
            return Ok(());
        }
        let interest = match want {
            (true, true) => Interest::READABLE | Interest::WRITABLE,
            (true, false) => Interest::READABLE,
            (false, true) => Interest::WRITABLE,
            (false, false) => return Ok(()),
        };
        let token = Token(usize::try_from(id).unwrap_or(usize::MAX));
        if let Some(connection) = self.connections.get_mut(&id) {
            self.poll
                .registry()
                .reregister(&mut connection.stream, token, interest)?;
            connection.registered = Some(want);
        }
        Ok(())
    }
}

impl EventLoop for EpollLoop {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    fn start_accept(&mut self) -> io::Result<()> {
        self.accepting = true;
        Ok(())
    }

    fn start_read(&mut self, id: u64) -> io::Result<()> {
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.reading = true;
        }
        self.update_interest(id)
    }

    fn stop_read(&mut self, id: u64) -> io::Result<()> {
        if let Some(connection) = self.connections.get_mut(&id) {
            connection.reading = false;
        }
        self.update_interest(id)
    }

    fn submit_write(&mut self, id: u64, bytes: &[u8]) -> io::Result<()> {
        if bytes.is_empty() {
            self.pending.push_back(Event::Written { id, result: Ok(0) });
            return Ok(());
        }
        enum Outcome {
            Done(usize),
            Buffered,
            Failed(io::Error),
        }
        let outcome = {
            let Some(connection) = self.connections.get_mut(&id) else {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "no such connection",
                ));
            };
            if connection.writing || connection.write_offset < connection.write_buffer.len() {
                // A previous write is still flushing; append behind it so the
                // stream keeps its order.
                connection.write_buffer.extend_from_slice(bytes);
                connection.writing = true;
                Outcome::Buffered
            } else {
                // Nothing buffered: write now instead of copying into the
                // buffer, arming EPOLLOUT and waiting for the next poll turn.
                // A short or blocked write falls back to the buffered path;
                // `writing` must be set so the interest arms for writability.
                connection.write_buffer.clear();
                connection.write_offset = 0;
                use std::io::Write;
                match connection.stream.write(bytes) {
                    Ok(written) if written == bytes.len() => Outcome::Done(written),
                    Ok(written) => {
                        connection.write_buffer.extend_from_slice(&bytes[written..]);
                        connection.writing = true;
                        Outcome::Done(written)
                    }
                    Err(error)
                        if error.kind() == io::ErrorKind::WouldBlock
                            || error.kind() == io::ErrorKind::Interrupted =>
                    {
                        connection.write_buffer.extend_from_slice(bytes);
                        connection.writing = true;
                        Outcome::Buffered
                    }
                    Err(error) => Outcome::Failed(error),
                }
            }
        };
        match outcome {
            // The gateway counts the bytes through `Written` and flushes the
            // next chunk, so a completed fast-path write still reports.
            Outcome::Done(written) => self.pending.push_back(Event::Written {
                id,
                result: Ok(written),
            }),
            Outcome::Buffered => {}
            Outcome::Failed(error) => {
                self.close(id);
                return Err(error);
            }
        }
        self.update_interest(id)
    }

    fn read_data(&self, id: u64) -> &[u8] {
        self.connections
            .get(&id)
            .map_or(&[], |connection| connection.read_buffer.as_slice())
    }

    fn close(&mut self, id: u64) {
        self.connections.remove(&id);
    }

    fn wait(&mut self, timeout: Duration, events: &mut Vec<Event>) -> io::Result<()> {
        events.extend(self.pending.drain(..));
        if !events.is_empty() {
            return Ok(());
        }
        self.poll.poll(&mut self.events, Some(timeout))?;
        let mut tokens = std::mem::take(&mut self.tokens);
        tokens.clear();
        tokens.extend(self.events.iter().map(|event| {
            (
                event.token(),
                event.is_readable(),
                event.is_writable(),
                event.is_read_closed() || event.is_write_closed(),
                event.is_error(),
            )
        }));
        for (token, readable, writable, closed, error) in tokens.drain(..) {
            if token == LISTENER_TOKEN {
                if self.accepting {
                    self.accepting = false;
                    self.accept(events)?;
                }
                continue;
            }
            let id = u64::try_from(usize::from(token)).unwrap_or(u64::MAX);
            if error || closed {
                let _ = self.update_interest(id);
                events.push(Event::Read {
                    id,
                    result: Err(io::Error::new(
                        io::ErrorKind::ConnectionReset,
                        "connection closed",
                    )),
                });
                continue;
            }
            if readable {
                self.read_ready(id, events)?;
            }
            if writable {
                self.write_ready(id, events)?;
            }
        }
        Ok(())
    }
}

impl EpollLoop {
    fn accept(&mut self, events: &mut Vec<Event>) -> io::Result<()> {
        loop {
            match self.listener.accept() {
                Ok((stream, peer)) => {
                    let id = self.next_id;
                    self.next_id += 1;
                    let token = Token(usize::try_from(id).unwrap_or(usize::MAX));
                    let mut stream = stream;
                    stream.set_nodelay(true).ok();
                    if let Err(error) =
                        self.poll
                            .registry()
                            .register(&mut stream, token, Interest::READABLE)
                    {
                        events.push(Event::AcceptFailed(error));
                        continue;
                    }
                    self.connections.insert(
                        id,
                        EpollConnection {
                            stream,
                            read_buffer: vec![0_u8; READ_BUFFER],
                            write_buffer: Vec::new(),
                            write_offset: 0,
                            reading: true,
                            writing: false,
                            // `register` above armed READABLE.
                            registered: Some((true, false)),
                        },
                    );
                    events.push(Event::Accepted { id, peer });
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    events.push(Event::AcceptFailed(error));
                    break;
                }
            }
        }
        Ok(())
    }

    fn read_ready(&mut self, id: u64, events: &mut Vec<Event>) -> io::Result<()> {
        let Some(connection) = self.connections.get_mut(&id) else {
            return Ok(());
        };
        if !connection.reading {
            // A readiness event queued before the last read was consumed.
            return Ok(());
        }
        connection.reading = false;
        let result = {
            use std::io::Read;
            connection.stream.read(&mut connection.read_buffer)
        };
        if matches!(&result, Err(error) if error.kind() == io::ErrorKind::WouldBlock) {
            // Spurious readiness: re-arm instead of reporting a broken
            // connection.
            if let Some(connection) = self.connections.get_mut(&id) {
                connection.reading = true;
            }
            let _ = self.update_interest(id);
            return Ok(());
        }
        let _ = self.update_interest(id);
        events.push(Event::Read { id, result });
        Ok(())
    }

    fn write_ready(&mut self, id: u64, events: &mut Vec<Event>) -> io::Result<()> {
        let Some(connection) = self.connections.get_mut(&id) else {
            return Ok(());
        };
        if !connection.writing {
            // A readiness event queued before the write completed.
            return Ok(());
        }
        let result = {
            use std::io::Write;
            if connection.write_offset >= connection.write_buffer.len() {
                Ok(0)
            } else {
                connection
                    .stream
                    .write(&connection.write_buffer[connection.write_offset..])
            }
        };
        let written = match &result {
            Ok(count) => *count,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Ok(());
            }
            Err(_) => 0,
        };
        connection.write_offset += written;
        if connection.write_offset >= connection.write_buffer.len() {
            connection.writing = false;
        }
        let _ = self.update_interest(id);
        events.push(Event::Written { id, result });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;

    fn round_trip(kind: BackendKind) {
        let mut io = match open(kind, "127.0.0.1:0".parse().expect("address")) {
            Ok(io) => io,
            Err(error) => {
                eprintln!("SKIPPED {kind:?}: {error}");
                return;
            }
        };
        io.start_accept().expect("accept");
        let address = io.local_addr().expect("address");
        let mut client = TcpStream::connect(address).expect("connect");
        client.set_nodelay(true).expect("nodelay");

        let mut events = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut id = None;
        while std::time::Instant::now() < deadline && id.is_none() {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Accepted { id: accepted, .. } = event {
                    id = Some(*accepted);
                }
            }
        }
        let id = id.expect("accepted");
        io.start_read(id).expect("read");

        client.write_all(b"hello").expect("write");
        let mut received = Vec::new();
        while std::time::Instant::now() < deadline {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Read {
                    id: event_id,
                    result,
                } = event
                {
                    assert_eq!(id, *event_id);
                    let count = result.as_ref().expect("read");
                    received.extend_from_slice(&io.read_data(id)[..*count]);
                }
            }
            if !received.is_empty() {
                break;
            }
        }
        assert_eq!(b"hello", received.as_slice());

        io.submit_write(id, &received).expect("write");
        let mut written = false;
        while std::time::Instant::now() < deadline && !written {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Written {
                    id: event_id,
                    result,
                } = event
                {
                    assert_eq!(id, *event_id);
                    assert_eq!(&5, result.as_ref().expect("written"));
                    written = true;
                }
            }
        }
        assert!(written, "no write completion");

        let mut echoed = [0_u8; 5];
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("timeout");
        client.read_exact(&mut echoed).expect("echo");
        assert_eq!(b"hello", &echoed);
        io.close(id);
    }

    #[test]
    fn epoll_round_trips() {
        round_trip(BackendKind::Epoll);
    }

    #[test]
    fn uring_round_trips_or_is_unavailable() {
        round_trip(BackendKind::Uring);
    }

    #[test]
    fn uring_closing_a_quiet_connection_cancels_its_read_or_is_unavailable() {
        // A read armed against a peer that keeps the connection open but
        // sends nothing has no completion of its own. Closing must cancel it,
        // otherwise the descriptor and the read buffer never come back.
        let mut io = match open(BackendKind::Uring, "127.0.0.1:0".parse().expect("address")) {
            Ok(io) => io,
            Err(error) => {
                eprintln!("SKIPPED {:?}: {error}", BackendKind::Uring);
                return;
            }
        };
        io.start_accept().expect("accept");
        let address = io.local_addr().expect("address");
        // Held for the whole test so the peer stays connected and quiet.
        let _client = TcpStream::connect(address).expect("connect");

        let mut events = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut id = None;
        while std::time::Instant::now() < deadline && id.is_none() {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Accepted { id: accepted, .. } = event {
                    id = Some(*accepted);
                }
            }
        }
        let id = id.expect("accepted");
        io.start_read(id).expect("read");
        io.close(id);

        let mut cancelled = false;
        while std::time::Instant::now() < deadline && !cancelled {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Read {
                    id: event_id,
                    result,
                } = event
                {
                    assert_eq!(id, *event_id);
                    assert!(result.is_err(), "a cancelled read is an error");
                    cancelled = true;
                }
            }
        }
        assert!(
            cancelled,
            "closing a quiet connection did not cancel its read"
        );
        assert!(
            io.read_data(id).is_empty(),
            "the closed connection kept its buffer"
        );
    }

    #[test]
    fn epoll_a_buffered_write_keeps_the_next_one_behind_it() {
        // A write larger than the socket will take falls back to the buffer;
        // the next submit must append behind the remainder, not replace it.
        let mut io =
            open(BackendKind::Epoll, "127.0.0.1:0".parse().expect("address")).expect("open");
        io.start_accept().expect("accept");
        let address = io.local_addr().expect("address");
        let mut client = TcpStream::connect(address).expect("connect");
        client.set_nodelay(true).expect("nodelay");
        client
            .set_read_timeout(Some(Duration::from_millis(200)))
            .expect("timeout");
        let mut events = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let mut id = None;
        while std::time::Instant::now() < deadline && id.is_none() {
            events.clear();
            io.wait(Duration::from_millis(100), &mut events)
                .expect("wait");
            for event in &events {
                if let Event::Accepted { id: accepted, .. } = event {
                    id = Some(*accepted);
                }
            }
        }
        let id = id.expect("accepted");

        let first = vec![0xa5_u8; 8 * 1024 * 1024];
        let second = vec![0x5a_u8; 1024];
        io.submit_write(id, &first).expect("first write");
        io.submit_write(id, &second).expect("second write");

        let mut received = Vec::new();
        let mut chunk = vec![0_u8; 64 * 1024];
        while received.len() < first.len() + second.len() && std::time::Instant::now() < deadline {
            events.clear();
            io.wait(Duration::from_millis(20), &mut events)
                .expect("wait");
            match client.read(&mut chunk) {
                Ok(0) => break,
                Ok(count) => received.extend_from_slice(&chunk[..count]),
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::TimedOut => {}
                Err(error) => panic!("read: {error}"),
            }
        }
        assert_eq!(first.len() + second.len(), received.len(), "short stream");
        assert!(received[..first.len()].iter().all(|byte| *byte == 0xa5));
        assert!(received[first.len()..].iter().all(|byte| *byte == 0x5a));
        io.close(id);
    }
}
