-- M8: the TCA queries the tables are for.
--
-- QuestDB 10.2.0 syntax. The timestamp units are the ones QuestDB uses:
-- 'n' nanoseconds, 'u' microseconds, 'T' milliseconds, 'm' minutes. An ASOF
-- JOIN uses the designated timestamp it finds; a subquery that wants a
-- *different* column must say so with ORDER BY (the documented override).

-- 1. Per-seat 100 ms markout against the microprice.
--
-- The shifted time is a new designated timestamp, so the join asks the book
-- for the state 100 ms *after* the fill rather than at it. TOLERANCE 200T is
-- 200 milliseconds; the BBO is step-held, and a sparse tape can leave
-- the last row more than 50 ms before the shifted time.
WITH shifted_fills AS (
    SELECT
        dateadd('T', 100, ts) AS lookup_ts,
        ts AS fill_ts,
        symbol,
        maker_account,
        taker_account,
        maker_seat,
        taker_seat,
        aggressor_side,
        price AS fill_px,
        qty
    FROM deepbook_fills
    WHERE ts > dateadd('h', -1, now())
    ORDER BY lookup_ts ASC
)
SELECT
    f.maker_seat,
    f.taker_seat,
    count() AS fills_cnt,
    sum(f.qty) AS total_vol,
    avg(
        CASE WHEN f.aggressor_side = 'S'
             THEN b.microprice - f.fill_px
             ELSE f.fill_px - b.microprice
        END
    ) AS avg_100ms_markout_per_unit
FROM shifted_fills f
ASOF JOIN deepbook_bbo b ON (symbol) TOLERANCE 200T
GROUP BY f.maker_seat, f.taker_seat
ORDER BY avg_100ms_markout_per_unit ASC;

-- 2. One-second OHLCV and VWAP per symbol.
SELECT
    ts,
    symbol,
    first(price) AS open,
    max(price) AS high,
    min(price) AS low,
    last(price) AS close,
    sum(qty) AS volume,
    sum(price * qty) / sum(qty) AS vwap
FROM deepbook_fills
WHERE ts > dateadd('h', -1, now())
SAMPLE BY 1s FILL(PREV);

-- 3. Projection health: rows per table and the last sequence seen.
SELECT 'fills' AS tbl, count() AS rows, max(log_pos) AS last_seq
FROM deepbook_fills
UNION ALL
SELECT 'order_events', count(), max(log_pos) FROM deepbook_order_events
UNION ALL
SELECT 'bbo', count(), max(md_seq) FROM deepbook_bbo
UNION ALL
SELECT 'l2', count(), max(md_seq) FROM deepbook_l2_book;
