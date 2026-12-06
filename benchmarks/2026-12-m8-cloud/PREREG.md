# PREREG — 2026-12 M8 cloud campaign

> Commit this file before the first cloud cell. The results commit comes
> after; the history shows the gates were not edited after seeing numbers.

## Fixed before the run

- Hosts: 5 x `c9i.8xlarge` spot, 16 physical cores / SMT off / 64 GiB;
  node0/1/2 members, node3 gateways+load, Jumpbox QuestDB+controller.
- deepmsg pin: `98f4ed0` (the image clean-to-target #189, the send batch
  #190, the conductor-side image cleaning #191).
- deepbook commit: `8cf5acb` plus the campaign's uncommitted working tree
  (see Deviations).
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

- 2026-12-06 15:35 CST: preflight and the P1 discovery started before the
  pin and commit fields above were filled and committed. The gates and the
  rate-selection rule were not changed; the fields were filled from the
  deployed tree after P1 began. Run id `20261206-1535-m8`.
- 2026-12-06: the binaries are built from deepbook `8cf5acb` plus the
  campaign's uncommitted working tree. The engine, bench and sink binaries
  come from the package built at 12:52 CST; node3's gateway binaries were
  rebuilt at 15:23 CST with the seat-journal discard fix (the change proposed
  in PR #48): `ouch-gateway` sha256
  `f01fa7ca41176b05a57a48a3503fc3be33d54ddd4fefd511efb70147bb92adcf`,
  `fix-gateway` sha256
  `738d8e6b9f78e28b8048b2ffbe1306a8ff8213c606a6aa707f0f9b078b42d3b9`.
- 2026-12-06 15:43 CST: the first P1 discovery (`20261206-1535-m8`) is
  discarded. `ouch-bench` slept the whole pacer interval and sampled the RTT
  when the report was decoded in `drain()`, so at the 5k/10k cells (625 and
  1250 sends per second per connection) the read wait dominated p50 and p99
  (1,555 and 755 us), and the knee rule would have fired at 5,000. The wait is
  now sliced at 50 us, matching `fix-bench` (`crates/bench/src/client.rs`);
  `ouch-bench` sha256
  `22c99c3429e727fb48ef30909c17df29d74c31214dafeb4618496d255ccf4817`.
  P1 was re-run as `20261206-1543-m8`; the gates and the rate-selection rule
  are unchanged.
- 2026-12-06 15:48 CST: the P1 re-run `20261206-1543-m8` aborted in its first
  cell on a harness race, not a bench failure: the worker writes its JSON and
  exits, and `bench.sh` checked the file's size and the process's liveness
  separately, so a worker that finished between the two checks was reported as
  "exited without writing". All four workers had written their JSONs. The wait
  now re-checks the file for up to two seconds after the process disappears.
  That cell's data was not collected; P1 was re-run as `20261206-1548-m8`. A
  probe with the sliced waiting measured p50 1,126 us at 200 orders/s (a 5 ms
  interval, which the old wait would have put into the sample) and p50 300 us
  at 5,000 orders/s on one seat.

