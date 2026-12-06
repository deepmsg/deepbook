//! The micro-batcher: one reused buffer, two flush triggers, one checkpoint.
//!
//! Rows are appended to a single [`Buffer`] and flushed when it holds
//! `batch_rows` rows, when the flush interval has passed, or when the replay
//! ends. A flush that the server rejects is retried with the buffer intact —
//! QuestDB's unfitness must not lose rows — and the checkpoint only moves
//! after a flush the server acknowledged.

use std::time::{Duration, Instant};

use questdb::ingress::{Buffer, ProtocolVersion, Sender};

use crate::checkpoint::{Checkpoint, Marks};

/// Which high-water mark a freshly appended row carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowKey {
    /// A fill or order row: `(log_pos, event_seq)`.
    Order {
        /// The command's log position.
        log_pos: i64,
        /// The event's index within the command.
        event_seq: u32,
    },
    /// A market row: its `md_seq`.
    Market {
        /// The market-data sequence.
        md_seq: u64,
    },
}

/// How the batcher flushes.
#[derive(Clone, Debug)]
pub struct BatchConfig {
    /// The QuestDB ingestion configuration string, or `None` for a dry run
    /// that counts rows without a database.
    pub questdb: Option<String>,
    /// Rows per flush.
    pub batch_rows: usize,
    /// Maximum time between flushes.
    pub flush_interval: Duration,
    /// The buffer is flushed before it grows past this many bytes, even with
    /// fewer rows, so a row with arrays cannot build a request the server
    /// refuses for size.
    pub max_buffer_bytes: usize,
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            questdb: None,
            batch_rows: 4_096,
            flush_interval: Duration::from_millis(5),
            max_buffer_bytes: 8 * 1024 * 1024,
        }
    }
}

/// Where a batch goes when it does not go to QuestDB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Destination {
    /// Rows are encoded and dropped; the run is a dry run.
    DryRun,
    /// Rows are encoded and sent.
    QuestDb,
}

/// The batcher.
pub struct Batcher {
    sender: Option<Sender>,
    buffer: Buffer,
    rows: usize,
    max_rows: usize,
    flush_interval: Duration,
    max_buffer_bytes: usize,
    last_flush: Instant,
    /// Marks of the rows currently in the buffer.
    pending: Marks,
    /// Marks of every row a flush acknowledged.
    flushed: Marks,
    checkpoint: Option<Checkpoint>,
    total_rows: u64,
    flushes: u64,
}

impl Batcher {
    /// Build a batcher. A `None` DSN is a dry run.
    ///
    /// # Errors
    ///
    /// The QuestDB configuration string is invalid.
    pub fn new(config: &BatchConfig, checkpoint: Option<Checkpoint>) -> Result<Self, String> {
        let (sender, protocol) = match &config.questdb {
            None => (None, ProtocolVersion::V2),
            Some(conf) => {
                // The checkpoint is advanced on a flush the *server* answered.
                // Only HTTP ILP answers per batch; TCP streams and UDP do not,
                // so those transports would make the checkpoint a guess.
                let trimmed = conf.trim_start();
                if !(trimmed.starts_with("http::") || trimmed.starts_with("https::")) {
                    return Err(
                        "the QuestDB configuration must use http:: or https:: so a flush is \
                         acknowledged per batch"
                            .to_owned(),
                    );
                }
                let sender =
                    Sender::from_conf(conf).map_err(|error| format!("questdb config: {error}"))?;
                let protocol = sender.protocol_version();
                if protocol == ProtocolVersion::V1 {
                    return Err(
                        "the QuestDB server negotiated ILP v1; arrays need protocol_version=2"
                            .to_owned(),
                    );
                }
                (Some(sender), protocol)
            }
        };
        let flushed = checkpoint
            .as_ref()
            .map_or_else(Marks::empty, Checkpoint::marks);
        Ok(Self {
            sender,
            buffer: Buffer::with_init_capacity_and_max_name_len(protocol, 256 * 1024, 127),
            rows: 0,
            max_rows: config.batch_rows.max(1),
            flush_interval: config.flush_interval,
            max_buffer_bytes: config.max_buffer_bytes,
            last_flush: Instant::now(),
            pending: Marks::empty(),
            flushed,
            checkpoint,
            total_rows: 0,
            flushes: 0,
        })
    }

    /// The buffer a mapper appends rows to.
    pub fn buffer(&mut self) -> &mut Buffer {
        &mut self.buffer
    }

    /// Where rows go.
    #[must_use]
    pub const fn destination(&self) -> Destination {
        if self.sender.is_some() {
            Destination::QuestDb
        } else {
            Destination::DryRun
        }
    }

    /// The marks a flush has acknowledged.
    #[must_use]
    pub const fn flushed(&self) -> Marks {
        self.flushed
    }

    /// Rows a flush has acknowledged.
    #[must_use]
    pub const fn total_rows(&self) -> u64 {
        self.total_rows
    }

    /// Flushes so far.
    #[must_use]
    pub const fn flushes(&self) -> u64 {
        self.flushes
    }

    /// Account for one complete row and flush if a trigger says so.
    ///
    /// # Errors
    ///
    /// The server rejected the batch and the retry budget ran out.
    pub fn row(&mut self, key: RowKey) -> Result<(), String> {
        self.rows = self.rows.saturating_add(1);
        match key {
            RowKey::Order { log_pos, event_seq } => self.pending.observe_order(log_pos, event_seq),
            RowKey::Market { md_seq } => self.pending.observe_market(md_seq),
        }
        if self.rows >= self.max_rows
            || self.buffer.len() >= self.max_buffer_bytes
            || self.last_flush.elapsed() >= self.flush_interval
        {
            self.flush()?;
        }
        Ok(())
    }

    /// Account for a row without flushing, even when a trigger fires.
    ///
    /// The market rows of one `md_seq` — the BBO row and the L2 row — share a
    /// checkpoint key, so they must land in the same batch; a flush between
    /// them would let a restart suppress the second. The caller writes both
    /// with this and then calls [`Self::flush_if_needed`].
    ///
    /// # Errors
    ///
    /// Never today; the signature matches [`Self::row`] so the two are
    /// interchangeable.
    pub fn row_quiet(&mut self, key: RowKey) -> Result<(), String> {
        self.rows = self.rows.saturating_add(1);
        match key {
            RowKey::Order { log_pos, event_seq } => self.pending.observe_order(log_pos, event_seq),
            RowKey::Market { md_seq } => self.pending.observe_market(md_seq),
        }
        Ok(())
    }

    /// Apply the flush triggers now that a group of rows is complete.
    ///
    /// # Errors
    ///
    /// The server rejected the batch and the retry budget ran out.
    pub fn flush_if_needed(&mut self) -> Result<(), String> {
        if self.rows >= self.max_rows
            || self.buffer.len() >= self.max_buffer_bytes
            || self.last_flush.elapsed() >= self.flush_interval
        {
            self.flush()?;
        }
        Ok(())
    }

    /// Flush if the interval has passed and there is anything to send.
    ///
    /// # Errors
    ///
    /// The server rejected the batch and the retry budget ran out.
    pub fn maybe_flush(&mut self) -> Result<(), String> {
        if self.rows > 0 && self.last_flush.elapsed() >= self.flush_interval {
            self.flush()?;
        }
        Ok(())
    }

    /// Flush now.
    ///
    /// A rejected batch is retried with the same bytes, with a short backoff,
    /// until it is accepted or the replay is abandoned. The checkpoint is
    /// advanced only after the server answered.
    ///
    /// # Errors
    ///
    /// The batch was not accepted within the retry budget, or the checkpoint
    /// could not be written.
    pub fn flush(&mut self) -> Result<(), String> {
        if self.rows == 0 {
            self.last_flush = Instant::now();
            return Ok(());
        }
        if let Some(sender) = self.sender.as_mut() {
            let started = Instant::now();
            let mut attempt = 0_u32;
            loop {
                match sender.flush(&mut self.buffer) {
                    Ok(()) => break,
                    Err(error) => {
                        attempt = attempt.saturating_add(1);
                        if started.elapsed() > Duration::from_secs(300) {
                            return Err(format!(
                                "questdb did not accept the batch after {attempt} attempts: {error}"
                            ));
                        }
                        if attempt == 1 || attempt.is_multiple_of(100) {
                            eprintln!(
                                "engine: questdb flush: {error} (attempt {attempt}, {} rows)",
                                self.rows
                            );
                        }
                        std::thread::sleep(Duration::from_millis(10));
                    }
                }
            }
        } else {
            self.buffer.clear();
        }

        self.flushed
            .observe_order(self.pending.log_pos, self.pending.event_seq);
        self.flushed.observe_market(self.pending.md_seq);
        if let Some(checkpoint) = self.checkpoint.as_mut() {
            checkpoint
                .advance(self.flushed)
                .map_err(|error| format!("checkpoint: {error}"))?;
        }
        self.total_rows = self.total_rows.saturating_add(self.rows as u64);
        self.flushes = self.flushes.saturating_add(1);
        self.rows = 0;
        self.pending = Marks::empty();
        self.last_flush = Instant::now();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batcher() -> Batcher {
        Batcher::new(
            &BatchConfig {
                questdb: None,
                batch_rows: 4,
                flush_interval: Duration::from_secs(60),
                max_buffer_bytes: 1 << 20,
            },
            None,
        )
        .expect("batcher")
    }

    #[test]
    fn rows_flush_at_the_row_limit() {
        let mut batcher = batcher();
        batcher.buffer().table("t").expect("table");
        batcher.buffer().column_i64("n", 1).expect("column");
        batcher
            .buffer()
            .at(questdb::ingress::TimestampNanos::new(1))
            .expect("at");
        batcher
            .row(RowKey::Order {
                log_pos: 1,
                event_seq: 0,
            })
            .expect("row");
        assert_eq!(batcher.flushes(), 0);
        for _ in 0..3 {
            batcher.buffer().table("t").expect("table");
            batcher.buffer().column_i64("n", 1).expect("column");
            batcher
                .buffer()
                .at(questdb::ingress::TimestampNanos::new(1))
                .expect("at");
            batcher
                .row(RowKey::Order {
                    log_pos: 2,
                    event_seq: 0,
                })
                .expect("row");
        }
        assert_eq!(batcher.flushes(), 1);
        assert_eq!(batcher.total_rows(), 4);
        assert_eq!(batcher.flushed().log_pos, 2);
    }

    #[test]
    fn a_transport_without_per_batch_acks_is_refused() {
        let error = Batcher::new(
            &BatchConfig {
                questdb: Some("tcp::addr=127.0.0.1:9009;".to_owned()),
                ..BatchConfig::default()
            },
            None,
        )
        .err()
        .expect("a TCP configuration is refused");
        assert!(
            error.contains("http"),
            "the refusal names the transport: {error}"
        );
    }

    #[test]
    fn explicit_flush_advances_the_interval() {
        let mut batcher = batcher();
        batcher.buffer().table("t").expect("table");
        batcher.buffer().column_i64("n", 1).expect("column");
        batcher
            .buffer()
            .at(questdb::ingress::TimestampNanos::new(1))
            .expect("at");
        batcher.row(RowKey::Market { md_seq: 7 }).expect("row");
        batcher.flush().expect("flush");
        assert_eq!(batcher.flushes(), 1);
        assert_eq!(batcher.flushed().md_seq, 7);
    }
}
