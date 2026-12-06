# PREREG — 2026-12 M8 cloud campaign

> Commit this file before the first cloud cell. The results commit comes
> after; the history shows the gates were not edited after seeing numbers.

## Fixed before the run

- Hosts: 5 x `c9i.8xlarge` spot, 16 physical cores / SMT off / 64 GiB;
  node0/1/2 members, node3 gateways+load, Jumpbox QuestDB+controller.
- deepmsg pin: `<fill before run>` (must include #189, #190, #191).
- deepbook commit: `<fill before run>`.
- Disks: members 200 GiB, node3 100 GiB, Jumpbox 300 GiB (same-config hosts;
  the system ESSD is the only disk).
- No real-time dashboard; readouts only.

## Rate selection (fixed rule)

P1 discovery runs `5000 10000 20000 40000` orders/s, Workload A, 60 s each.
The **knee** is the first rate where any of:

- p99 > 500 µs for the one-member topology, or > 1.0 ms for three members;
- `rejected != 0`;
- `unanswered != 0` after the drain;
- gateway `pending_commands` or `outbound_high_water_bytes` grows monotonically
  over the last 10 s of the cell.

The formal ladder is the cells **below** the knee. The two highest discovery
rungs are exploratory and are not gated.

## Gates

1. **Protocol (Suite 1)**: OUCH `E[X|X<p99]` beats FIX by more than 2x the
   same-session FIX/FIX noise floor; p99 does not exceed the floor; gateway
   cycles/order falls >= 30%. p99.9 is recorded, not gated.
2. **Capacity (Suites 2/3)**: `completed == offered` (send window, drain
   excluded), `unanswered == 0`, `rejected == 0`, `achieved >= 0.999 x
   offered`, p99 below the topology's line, no outbox fence, exactly one
   `Cluster election count` in Suites 1-4.
3. **M8 isolation (Suite 4)**: B/B2 p99 within the A/A noise floor plus the
   pre-registered margin; a frozen QuestDB leaves the trading p99 unchanged
   while the sink is visibly retrying and its checkpoint does not advance.
4. **M8 correctness (Suite 4/5)**: after quiesce and a sentinel order,
   `count()` = engine `filled_total`, `sum(qty_raw)` = engine
   `filled_qty_total`, sink `book_hash` = engine book hash; SIGKILL of the
   sink converges to the baseline counts; SIGKILL of QuestDB recovers through
   WAL + DEDUP.
5. **Failover (Suite 5)**: the sink stays on node1 across term 0 -> term 1;
   no frame above the new term base is projected; the new leader's book hash
   matches the bounded replay; client `unanswered` is reported separately.

## Liveness

A case with an empty series, zero completed orders, empty metric snapshots,
no sink progress, or no `Cluster election count` is a **FAIL**, not a pass.

## Deviations

Record every deviation here with time and reason. Do not change the gates
after the run.
