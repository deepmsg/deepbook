-- M8: the QuestDB tables the sink projects into.
--
-- Create these before the first replay. ILP cannot add a DEDUP key to a table
-- it creates on the fly, and enabling deduplication afterwards does not remove
-- rows that are already duplicated.
--
-- The dedup keys are the engine's own identities:
--   order rows:  (ts, log_pos, event_seq)
--   market rows: (ts, symbol, md_seq)
-- Both are deterministic — the replay derives them again byte for byte — so a
-- crash and replay rewrites the same keys and QuestDB keeps one of each.

CREATE TABLE IF NOT EXISTS deepbook_fills (
    ts TIMESTAMP_NS,
    log_pos LONG,
    event_seq LONG,
    symbol SYMBOL,
    maker_account LONG,
    taker_account LONG,
    maker_seat SYMBOL,
    taker_seat SYMBOL,
    aggressor_side SYMBOL,
    maker_order_id LONG,
    taker_order_id LONG,
    maker_cl_ord_id SYMBOL,
    taker_cl_ord_id SYMBOL,
    price_raw LONG,
    qty_raw LONG,
    price DOUBLE,
    qty DOUBLE
) TIMESTAMP(ts) PARTITION BY DAY WAL
DEDUP UPSERT KEYS(ts, log_pos, event_seq);

CREATE TABLE IF NOT EXISTS deepbook_order_events (
    ts TIMESTAMP_NS,
    log_pos LONG,
    event_seq LONG,
    symbol SYMBOL,
    account LONG,
    seat SYMBOL,
    protocol SYMBOL,
    event_type SYMBOL,
    reject_reason SYMBOL,
    cl_ord_id SYMBOL,
    order_id LONG,
    side SYMBOL,
    price_raw LONG,
    qty_raw LONG,
    order_qty LONG,
    leaves_qty LONG,
    cum_qty LONG
) TIMESTAMP(ts) PARTITION BY DAY WAL
DEDUP UPSERT KEYS(ts, log_pos, event_seq);

CREATE TABLE IF NOT EXISTS deepbook_bbo (
    ts TIMESTAMP_NS,
    md_seq LONG,
    symbol SYMBOL,
    bid_px DOUBLE,
    bid_qty DOUBLE,
    ask_px DOUBLE,
    ask_qty DOUBLE,
    mid_px DOUBLE,
    microprice DOUBLE,
    obi DOUBLE,
    bid_px_raw LONG,
    ask_px_raw LONG
) TIMESTAMP(ts) PARTITION BY DAY WAL
DEDUP UPSERT KEYS(ts, symbol, md_seq);

CREATE TABLE IF NOT EXISTS deepbook_l2_book (
    ts TIMESTAMP_NS,
    md_seq LONG,
    symbol SYMBOL,
    bid_prices DOUBLE[],
    bid_sizes DOUBLE[],
    ask_prices DOUBLE[],
    ask_sizes DOUBLE[]
) TIMESTAMP(ts) PARTITION BY DAY WAL
DEDUP UPSERT KEYS(ts, symbol, md_seq);
