//! Engine events to QuestDB rows.
//!
//! Four tables, all written from the engine's own events:
//!
//! * `deepbook_fills` — one row per `TradeEvent`;
//! * `deepbook_order_events` — one row per execution report or cancel reject;
//! * `deepbook_bbo` — one row per market-data incremental;
//! * `deepbook_l2_book` — the top levels, downsampled by a **cluster-time**
//!   bucket. A wall clock here would make an offline catch-up and a live tail
//!   produce different row sets, and would make a SIGKILL replay produce a
//!   different set again.
//!
//! Every row carries the engine's own identity: `(ts, log_pos, event_seq)` for
//! order rows and `(ts, symbol, md_seq)` for market rows. The table `DEDUP`
//! keys are exactly those, so a replay after a crash rewrites the same rows
//! and QuestDB keeps one of each.

use std::collections::HashMap;
use std::fmt;

use deepbook_engine_cluster::{EngineService, SeatProtocol, SeatRegistry};
use deepbook_engine_core::{
    CancelRejectEvent, ClientOrderId, Event, ExecType, ExecutionReportEvent, TradeEvent,
};
use deepbook_marketdata::Level;
use deepbook_types::{AccountId, Price, Side};
use questdb::ingress::TimestampNanos;

use crate::batcher::{Batcher, RowKey};
use crate::checkpoint::Marks;

/// The fixed-point scale prices are printed with. The engine's `Price` is an
/// integer; the FIX layer treats it as hundredths.
pub const DEFAULT_PRICE_SCALE: f64 = 100.0;

/// How the mapper names things.
#[derive(Clone, Debug)]
pub struct MapperConfig {
    /// The `symbol` value written to every row.
    pub symbol: String,
    /// The fixed-point scale of `Price`.
    pub price_scale: f64,
    /// How many levels `deepbook_l2_book` carries per side.
    pub depth: usize,
    /// The cluster-time bucket for `deepbook_l2_book`.
    pub l2_bucket_ns: i64,
}

impl Default for MapperConfig {
    fn default() -> Self {
        Self {
            symbol: "SYMBOL".to_owned(),
            price_scale: DEFAULT_PRICE_SCALE,
            depth: 10,
            l2_bucket_ns: 10_000_000,
        }
    }
}

/// A mapper failure.
#[derive(Debug)]
pub struct MapperError(String);

impl fmt::Display for MapperError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for MapperError {}

impl From<questdb::Error> for MapperError {
    fn from(error: questdb::Error) -> Self {
        Self(format!("questdb: {error}"))
    }
}

impl From<String> for MapperError {
    fn from(error: String) -> Self {
        Self(error)
    }
}

/// The event-to-row projection.
pub struct Mapper {
    config: MapperConfig,
    seat_names: HashMap<AccountId, String>,
    protocols: HashMap<AccountId, &'static str>,
    bids: Vec<Level>,
    asks: Vec<Level>,
    bid_prices: Vec<f64>,
    bid_sizes: Vec<f64>,
    ask_prices: Vec<f64>,
    ask_sizes: Vec<f64>,
    last_l2_bucket: i64,
    /// Rows up to here were already acknowledged before this run started;
    /// they are re-derived (the engine needs the events) but not re-written.
    writable: Marks,
    /// Events before this log position are replayed into the engine and the
    /// mirror but not projected.
    from_log_pos: i64,
    /// Fills the engine produced, projected or not.
    fills: u64,
}

impl Mapper {
    /// Build a mapper, naming seats from the deployment's registry.
    #[must_use]
    pub fn new(config: MapperConfig, seats: &SeatRegistry) -> Self {
        let mut seat_names = HashMap::new();
        let mut protocols = HashMap::new();
        for seat in seats.iter() {
            let name = seat
                .sender
                .clone()
                .unwrap_or_else(|| format!("seat-{}", seat.seat_id));
            seat_names.insert(seat.account_id, name);
            protocols.insert(
                seat.account_id,
                match seat.protocol {
                    SeatProtocol::Fix => "FIX44",
                    SeatProtocol::Ouch => "OUCH",
                },
            );
        }
        Self {
            config,
            seat_names,
            protocols,
            bids: Vec::with_capacity(16),
            asks: Vec::with_capacity(16),
            bid_prices: Vec::with_capacity(16),
            bid_sizes: Vec::with_capacity(16),
            ask_prices: Vec::with_capacity(16),
            ask_sizes: Vec::with_capacity(16),
            last_l2_bucket: i64::MIN,
            writable: Marks::empty(),
            from_log_pos: i64::MIN,
            fills: 0,
        }
    }

    /// Fills the engine produced.
    #[must_use]
    pub const fn fills(&self) -> u64 {
        self.fills
    }

    /// Suppress rows the previous run already flushed.
    pub fn set_writable(&mut self, marks: Marks) {
        self.writable = marks;
    }

    /// Do not project events before this log position.
    ///
    /// The engine still applies them: `--from` trims the projection, not the
    /// state.
    pub fn set_from_log_pos(&mut self, log_pos: i64) {
        self.from_log_pos = log_pos;
    }

    /// Project one engine event, whose command timestamp is `ts_ns`.
    ///
    /// The caller has already advanced the market-data mirror by this event,
    /// so the top of book read here is the state after it.
    ///
    /// # Errors
    ///
    /// The QuestDB buffer refused a value, or a batch flush failed.
    pub fn on_event(
        &mut self,
        batcher: &mut Batcher,
        service: &EngineService,
        ts_ns: i64,
        event: &Event,
    ) -> Result<(), MapperError> {
        if event.header().log_pos < self.from_log_pos {
            return Ok(());
        }
        match event {
            Event::Trade(trade) => {
                self.fills = self.fills.saturating_add(1);
                self.write_fill(batcher, ts_ns, trade)?;
                self.write_market(batcher, service, ts_ns)?;
            }
            Event::BookUpdate(_) => self.write_market(batcher, service, ts_ns)?,
            Event::ExecutionReport(report) => {
                self.write_execution_report(batcher, ts_ns, report)?;
            }
            Event::CancelReject(reject) => self.write_cancel_reject(batcher, ts_ns, reject)?,
            Event::Snapshot(_) => {}
        }
        Ok(())
    }

    fn write_fill(
        &mut self,
        batcher: &mut Batcher,
        ts_ns: i64,
        trade: &TradeEvent,
    ) -> Result<(), MapperError> {
        if self
            .writable
            .covers_order(trade.header.log_pos, trade.header.event_seq)
        {
            return Ok(());
        }
        let price = to_f64(trade.price, self.config.price_scale);
        let qty = trade.qty as f64;
        let buffer = batcher.buffer();
        // ILP wants every symbol before the first non-symbol column.
        buffer
            .table("deepbook_fills")?
            .symbol("symbol", &self.config.symbol)?
            .symbol_opt("maker_seat", self.seat_name(trade.maker_account))?
            .symbol_opt("taker_seat", self.seat_name(trade.taker_account))?
            .symbol("aggressor_side", side_name(trade.aggressor_side))?
            .symbol("maker_cl_ord_id", client_id(&trade.maker_cl_ord_id))?
            .symbol("taker_cl_ord_id", client_id(&trade.taker_cl_ord_id))?
            .column_i64("log_pos", trade.header.log_pos)?
            .column_i64("event_seq", i64::from(trade.header.event_seq))?
            .column_i64("maker_account", i64::from(trade.maker_account))?
            .column_i64("taker_account", i64::from(trade.taker_account))?
            .column_i64("maker_order_id", i64::from(trade.maker_order_id))?
            .column_i64("taker_order_id", i64::from(trade.taker_order_id))?
            .column_i64("price_raw", trade.price)?
            .column_i64("qty_raw", trade.qty)?
            .column_f64("price", price)?
            .column_f64("qty", qty)?
            .at(TimestampNanos::new(ts_ns))?;
        batcher.row(RowKey::Order {
            log_pos: trade.header.log_pos,
            event_seq: trade.header.event_seq,
        })?;
        Ok(())
    }

    fn write_execution_report(
        &mut self,
        batcher: &mut Batcher,
        ts_ns: i64,
        report: &ExecutionReportEvent,
    ) -> Result<(), MapperError> {
        if self
            .writable
            .covers_order(report.header.log_pos, report.header.event_seq)
        {
            return Ok(());
        }
        let event_type = match report.exec_type {
            ExecType::New => "NEW",
            ExecType::Trade => "TRADE",
            ExecType::Canceled => "CXL",
            ExecType::Replaced => "REPLACE",
            ExecType::Rejected => "REJECT",
        };
        let reason = report.reason.map(|reason| reason.as_str());
        let price_raw = report.last_px.or(report.price).unwrap_or(0);
        let buffer = batcher.buffer();
        buffer
            .table("deepbook_order_events")?
            .symbol("symbol", &self.config.symbol)?
            .symbol_opt("seat", self.seat_name(report.account))?
            .symbol_opt("protocol", self.protocol(report.account))?
            .symbol("event_type", event_type)?
            .symbol_opt("reject_reason", reason)?
            .symbol("cl_ord_id", client_id(&report.cl_ord_id))?
            .symbol("side", side_name(report.side))?
            .column_i64("log_pos", report.header.log_pos)?
            .column_i64("event_seq", i64::from(report.header.event_seq))?
            .column_i64("account", i64::from(report.account))?
            .column_i64("order_id", i64::from(report.order_id))?
            .column_i64("price_raw", price_raw)?
            .column_i64("qty_raw", report.last_qty)?
            .column_i64("order_qty", report.order_qty)?
            .column_i64("leaves_qty", report.leaves_qty)?
            .column_i64("cum_qty", report.cum_qty)?
            .at(TimestampNanos::new(ts_ns))?;
        batcher.row(RowKey::Order {
            log_pos: report.header.log_pos,
            event_seq: report.header.event_seq,
        })?;
        Ok(())
    }

    fn write_cancel_reject(
        &mut self,
        batcher: &mut Batcher,
        ts_ns: i64,
        reject: &CancelRejectEvent,
    ) -> Result<(), MapperError> {
        if self
            .writable
            .covers_order(reject.header.log_pos, reject.header.event_seq)
        {
            return Ok(());
        }
        let event_type = if reject.is_replace {
            "REPLACE_REJECT"
        } else {
            "CANCEL_REJECT"
        };
        let buffer = batcher.buffer();
        buffer
            .table("deepbook_order_events")?
            .symbol("symbol", &self.config.symbol)?
            .symbol_opt("seat", self.seat_name(reject.account))?
            .symbol_opt("protocol", self.protocol(reject.account))?
            .symbol("event_type", event_type)?
            .symbol("reject_reason", reject.reason.as_str())?
            .symbol("cl_ord_id", client_id(&reject.cl_ord_id))?
            .symbol_opt("side", None::<&str>)?
            .column_i64("log_pos", reject.header.log_pos)?
            .column_i64("event_seq", i64::from(reject.header.event_seq))?
            .column_i64("account", i64::from(reject.account))?
            .column_i64("order_id", reject.order_id.map_or(0, i64::from))?
            .column_i64("price_raw", 0)?
            .column_i64("qty_raw", 0)?
            .column_i64("order_qty", 0)?
            .column_i64("leaves_qty", 0)?
            .column_i64("cum_qty", 0)?
            .at(TimestampNanos::new(ts_ns))?;
        batcher.row(RowKey::Order {
            log_pos: reject.header.log_pos,
            event_seq: reject.header.event_seq,
        })?;
        Ok(())
    }

    /// One BBO row for the incremental the caller just advanced, plus the L2
    /// row when the cluster-time bucket changed.
    fn write_market(
        &mut self,
        batcher: &mut Batcher,
        service: &EngineService,
        ts_ns: i64,
    ) -> Result<(), MapperError> {
        let Some(md_seq) = service.market_sequence() else {
            return Ok(());
        };
        // The bucket advances for **every** market event, including the ones a
        // checkpoint suppresses. Otherwise a resumed run starts with no
        // previous bucket and writes one extra L2 row for the bucket its
        // checkpoint fell inside (measured: three kills, three extra rows).
        let bucket = ts_ns.div_euclid(self.config.l2_bucket_ns.max(1));
        let bucket_changed = bucket != self.last_l2_bucket;
        self.last_l2_bucket = bucket;
        if self.writable.covers_market(md_seq) {
            return Ok(());
        }
        let bid = service.best_bid();
        let ask = service.best_ask();
        if bid.is_none() && ask.is_none() {
            return Ok(());
        }
        let scale = self.config.price_scale;
        let (bid_px, bid_qty) = bid.map_or((0, 0), |level| (level.price, level.qty));
        let (ask_px, ask_qty) = ask.map_or((0, 0), |level| (level.price, level.qty));
        let bid_px_f = to_f64(bid_px, scale);
        let ask_px_f = to_f64(ask_px, scale);
        let bid_qty_f = bid_qty as f64;
        let ask_qty_f = ask_qty as f64;
        let mid = match (bid.is_some(), ask.is_some()) {
            (true, true) => 0.5 * (bid_px_f + ask_px_f),
            (true, false) => bid_px_f,
            (false, true) => ask_px_f,
            (false, false) => 0.0,
        };
        let (microprice, obi) = if bid.is_some() && ask.is_some() && bid_qty_f + ask_qty_f > 0.0 {
            (
                (bid_px_f * ask_qty_f + ask_px_f * bid_qty_f) / (bid_qty_f + ask_qty_f),
                (bid_qty_f - ask_qty_f) / (bid_qty_f + ask_qty_f),
            )
        } else {
            (mid, 0.0)
        };
        {
            let buffer = batcher.buffer();
            buffer
                .table("deepbook_bbo")?
                .symbol("symbol", &self.config.symbol)?
                .column_i64("md_seq", as_i64(md_seq))?
                .column_f64("bid_px", bid_px_f)?
                .column_f64("bid_qty", bid_qty_f)?
                .column_f64("ask_px", ask_px_f)?
                .column_f64("ask_qty", ask_qty_f)?
                .column_f64("mid_px", mid)?
                .column_f64("microprice", microprice)?
                .column_f64("obi", obi)?
                .column_i64("bid_px_raw", bid_px)?
                .column_i64("ask_px_raw", ask_px)?
                .at(TimestampNanos::new(ts_ns))?;
        }
        batcher.row_quiet(RowKey::Market { md_seq })?;

        if bucket_changed
            && service.top_levels(self.config.depth, &mut self.bids, &mut self.asks)
            && (!self.bids.is_empty() || !self.asks.is_empty())
        {
            self.bid_prices.clear();
            self.bid_sizes.clear();
            self.ask_prices.clear();
            self.ask_sizes.clear();
            for level in &self.bids {
                self.bid_prices.push(to_f64(level.price, scale));
                self.bid_sizes.push(level.qty as f64);
            }
            for level in &self.asks {
                self.ask_prices.push(to_f64(level.price, scale));
                self.ask_sizes.push(level.qty as f64);
            }
            {
                let buffer = batcher.buffer();
                buffer
                    .table("deepbook_l2_book")?
                    .symbol("symbol", &self.config.symbol)?
                    .column_i64("md_seq", as_i64(md_seq))?
                    .column_arr("bid_prices", &self.bid_prices)?
                    .column_arr("bid_sizes", &self.bid_sizes)?
                    .column_arr("ask_prices", &self.ask_prices)?
                    .column_arr("ask_sizes", &self.ask_sizes)?
                    .at(TimestampNanos::new(ts_ns))?;
            }
            batcher.row_quiet(RowKey::Market { md_seq })?;
        }
        batcher.flush_if_needed()?;
        Ok(())
    }

    fn seat_name(&self, account: AccountId) -> Option<&str> {
        self.seat_names.get(&account).map(String::as_str)
    }

    fn protocol(&self, account: AccountId) -> Option<&'static str> {
        self.protocols.get(&account).copied()
    }
}

/// `Price` as a `DOUBLE` at `scale`.
fn to_f64(price: Price, scale: f64) -> f64 {
    price as f64 / scale
}

/// The side as QuestDB stores it.
const fn side_name(side: Side) -> &'static str {
    match side {
        Side::Buy => "B",
        Side::Sell => "S",
    }
}

/// A client order id as a symbol value, without its NUL padding.
fn client_id(id: &ClientOrderId) -> &str {
    // The id is ASCII by construction (`ClientOrderId::new`).
    std::str::from_utf8(id.as_slice()).unwrap_or("")
}

/// `md_seq` as a signed column value.
fn as_i64(seq: u64) -> i64 {
    i64::try_from(seq).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use deepbook_engine_core::{
        Command, DEFAULT_MIGRATE_BUCKETS, NewOrder, OrdType, RiskConfig, TimeInForce,
        encode_command,
    };
    use deepbook_types::Qty;

    fn service() -> EngineService {
        EngineService::with_market_tracking(
            deepbook_engine_core::EngineConfig {
                symbol: 1,
                max_orders: 64,
                recent_order_window: 64,
                migrate_buckets: DEFAULT_MIGRATE_BUCKETS,
                risk: RiskConfig::disabled(),
            },
            16,
        )
    }

    fn command(id: &str, side: Side, price: Price, qty: Qty) -> Command {
        Command::NewOrder(NewOrder {
            symbol: 1,
            account: 1,
            cl_ord_id: id.parse().expect("id"),
            side,
            price: Some(price),
            qty,
            ord_type: OrdType::Limit,
            time_in_force: TimeInForce::GoodTillCanceled,
            post_only: false,
        })
    }

    #[test]
    fn a_trade_writes_a_fill_and_a_bbo_row() {
        let mut service = service();
        let mut batcher = Batcher::new(
            &crate::batcher::BatchConfig {
                batch_rows: 1024,
                ..crate::batcher::BatchConfig::default()
            },
            None,
        )
        .expect("batcher");
        let mut mapper = Mapper::new(
            MapperConfig {
                symbol: "TEST".to_owned(),
                ..MapperConfig::default()
            },
            &SeatRegistry::default(),
        );
        let mut events = Vec::new();
        service.replay_session_open(deepmsg_cluster_service::SessionId(10));
        let bind = deepbook_engine_cluster::envelope::Ingress::BindSeat(
            deepbook_engine_cluster::envelope::BindSeat {
                seat_id: 1,
                account_id: 1,
                last_journal_seq: 0,
            },
        )
        .encode()
        .expect("bind");
        service
            .replay_message(10, 1, &bind, &mut events)
            .expect("bind");

        for (index, command) in [
            command("S1", Side::Buy, 100, 10),
            command("S2", Side::Sell, 100, 4),
        ]
        .iter()
        .enumerate()
        {
            let encoded = encode_command(command);
            let seat = deepbook_engine_cluster::envelope::Ingress::SeatCommand(
                deepbook_engine_cluster::envelope::SeatCommand {
                    seat_id: 1,
                    epoch: 1,
                    command: &encoded,
                },
            )
            .encode()
            .expect("seat");
            events.clear();
            service
                .replay_message(10, 2 + index as i64, &seat, &mut events)
                .expect("command");
            for event in &events {
                service.advance_market_data(std::slice::from_ref(event));
                mapper
                    .on_event(&mut batcher, &service, 1_000_000_000, event)
                    .expect("row");
            }
        }
        batcher.flush().expect("flush");
        // Two orders: reports plus book updates; the second crosses and emits
        // a trade, so the fill table has a row.
        assert!(batcher.total_rows() >= 4);
    }
}
