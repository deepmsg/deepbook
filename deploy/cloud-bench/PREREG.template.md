# PREREG — cloud-bench campaign

> Fill this in **before** the first cloud cell and commit it on the campaign
> branch. The results commit comes after; history shows the gates were not
> changed after seeing the numbers.

## Topology and pin

- 5 x `c9i.8xlarge` spot, 16 physical cores each, SMT off, 64 GiB:
  node0/1/2 members, node3 gateways+load, Jumpbox QuestDB+controller.
- deepmsg pin: `<rev>` (must include #189/#190/#191).
- deepbook commit: `<sha>`.
- Binaries sha256: see `preflight/sha256.txt`.

## Rates

- P1 discovery: `5000 10000 20000 40000` orders/s, Workload A, 60 s each.
- **Knee rule** (fixed before the run): the first rate whose p99 > 500 µs
  (one member) or > 1.0 ms (three members), or whose `rejected != 0`, or whose
  gateway `pending`/`outbound_high_water` grows monotonically for the last
  10 s. The ladder for the formal suites is chosen from the cell **below** the
  knee; the top two discovery rungs are exploratory and not gated.
- Suite 1 ABBA: `<rates>`; 100,000 measured orders + 5,000 warm-up per arm,
  two discarded pre-arms.
- Suite 2/3 ladders: `<rates>`; 60 s + 5 s warm-up per rung.
- Suite 4: 70% of the lower of the one-member and three-member knees, or the
  QuestDB-calibrated cap, whichever is smaller; 60 s per arm.
- Suite 5: 20,000 orders/s for 30 s, kill at second 15.

## Gates (relative, same session)

1. **Protocol (Suite 1)**: OUCH `E[X|X<p99]` better than FIX by more than 2x
   the FIX/FIX noise floor; no p99 regression beyond that floor; gateway
   `perf` cycles/order down >= 30%. p99.9 recorded, not gated.
2. **Capacity (Suite 2/3)**: `completed == offered`, `unanswered == 0`,
   `rejected == 0` (except the deliberately gated arms), `achieved >= 0.999 x
   offered` measured over the send window (drain excluded), p99 below the
   topology's red line, no `FenceEvicted(OutboxOverflow)`, exactly one
   `Cluster election count` for Suite 1-4.
3. **M8 isolation (Suite 4)**: A1/B/B2/A2; B/B2 p99 must not exceed the A/A
   noise floor by more than the pre-registered margin; a frozen QuestDB must
   leave the trading p99 unchanged while the sink is visibly retrying and its
   checkpoint is not advancing.
4. **M8 correctness (Suite 4/5)**: after quiescing, a sentinel order bounds the
   replay; QuestDB `count()` = engine `filled_total`; `sum(qty_raw)` = engine
   `filled_qty_total`; the sink's `book_hash` = the engine's book hash at the
   same position; a SIGKILL of the sink leaves the four table counts equal to
   the baseline; a SIGKILL of QuestDB recovers through WAL + DEDUP.
5. **Failover (Suite 5)**: the sink on node1 follows term 0 -> term 1 without
   moving hosts; no frame above the new leadership's `termBaseLogPosition` is
   projected; the new leader's `book_hash` matches the bounded replay. The
   client-side `unanswered` is reported separately; in-flight loss is the
   documented at-most-once behaviour, not a consistency failure.

## Liveness (the gate must be able to fail)

Every case must prove it ran: `completed > 0`, the series file is non-empty,
the gateway and engine metric snapshots are non-empty, the sink progress
advances during its arms, and `Cluster election count` is present in the
counters. A missing or empty measurement is a FAIL, not a pass.

## Deviations

Record every deviation here (rate, duration, machine, retry, excluded arm)
with the reason and the time. Do not edit the gates above after the run.
