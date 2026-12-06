# deepbook

[![ci](https://github.com/deepmsg/deepbook/actions/workflows/ci.yml/badge.svg)](https://github.com/deepmsg/deepbook/actions/workflows/ci.yml)

An order book, matching engine, and order gateways for FIX 4.4 and
DeepOUCH/1.0, built as a **deterministic state machine** on top of
[deepmsg](https://github.com/deepmsg/deepmsg).

The goal is a runnable vertical slice that can be demonstrated and measured:
FIX or DeepOUCH client → gateway → replicated log → risk → matching →
execution reports → market data → snapshot/recovery, with a client-side RTT
number and a replay that produces the same state twice.

> Status: **M0–M8 merged.** The FIX session,
> epoll/io_uring acceptor, engine seam, matching engine, market-data channels
> and dashboard are in place. M4 adds engine snapshot/restore, the
> `ClusteredService` adapter and `engine-container`, the gateway's
> `ClusterEngine`, `fix-gateway --cluster`, and a process e2e that kills the
> engine's host and continues the book from the recovered state (ADR 0005,
> ADR 0006). M5 adds the open-loop `fix-bench` client, opt-in journal batching
> and the epoll/io_uring comparison (ADR 0007, ADR 0009), plus the
> market-data → admin → WebSocket/Grafana path (ADR 0008). M6 replaces the
> book with a price band and a radix-64 bitmap (ADR 0011). M7 adds the
> per-seat outbox and `DBS3` snapshots, multi-seat FIX routing and the
> DeepOUCH/1.0 `ouch-gateway` (ADR 0012). M8 adds `questdb-sink`, an
> out-of-process tailer that replays the recorded consensus log through the
> same deterministic engine and projects fills, order events, BBO and L2 depth
> into QuestDB.

Jump to: [Matching engine](#matching-engine-m2) ·
[Cluster mode](#cluster-mode-m4) ·
[Multi-seat & DeepOUCH](#multi-seat-routing-and-deepouch-m7) ·
[Time-series archive (M8)](#time-series-archive-m8) ·
[Benchmark](#benchmark-m5)

## What deepmsg provides, and what deepbook brings

deepmsg is the infrastructure: a media driver, client, archive, and a Rust port
of Aeron Cluster (consensus module, service container, cluster client, backup,
operator tool). deepbook is the application. The dependency direction is
one-way:

```
deepbook  ──▶  deepmsg
```

- deepmsg owns ordering, the replicated log, snapshots, recovery, transport,
  and cluster membership.
- deepbook owns the order book, matching, risk, the FIX and DeepOUCH sessions,
  market data, the out-of-process QuestDB analytical projection, and the UI.

The matching engine is a pure state machine (`engine-core`) that depends only
on `types`; the cluster adapter (`engine-cluster`) is the only crate that knows
about `deepmsg-cluster-service`.

## Architecture

```
FIX client  ──TCP──▶ fix-gateway  ──┐
OUCH client ──TCP──▶ ouch-gateway ──┴──▶ deepmsg cluster (log / consensus)
                                                 │
                    ┌────────────────────────────┴────────────────────────┐
                    ▼                                                     ▼
          engine (ClusteredService)                  deepmsg Archive (log + snapshots)
                    │                                                     │ replay
                    ▼                                                     ▼
              market-data ──▶ UI / recovery                 questdb-sink ──▶ QuestDB
```

Cluster egress returns through the same gateway connections. A single-node
cluster is the default deployment. The archive side is separate: the consensus
log recording and the service snapshots are replayed by `questdb-sink` into
QuestDB ([M8](#time-series-archive-m8)), and nothing on the matching path
talks to it. Three nodes are used only for the failover demo; a single node is
a first-class configuration (quorum of one), not a degraded mode.

## Design

Decisions that affect the code are recorded as ADRs in [`docs/adr/`](docs/adr/).
Longer design documents are maintained outside this repository. The deepmsg pin
and the local patch recipe are in [`docs/deps.md`](docs/deps.md).

## Layout

```
crates/
  types/           Price/Qty/OrderId/...; SBE constants
  fix/             FIX 4.4 session + codec + outbound journal
  ouch/            DeepOUCH/1.0 wire codec (frames, catalog, u64↔ClientOrderId)
  gateway/         FIX and DeepOUCH acceptors, seat registry, cluster client
  engine-core/     pure state machine: order book, matching, risk
  engine-cluster/  ClusteredService adapter; seat outbox; snapshots
  marketdata/      incremental/snapshot/recovery
  admin/           HTTP/WS, kill switch, metrics and the UI host
  io/              epoll and io_uring behind one completion loop
  http/            the admin's HTTP/1.1 server
  codec/snapshot/  generated SBE codec for the engine snapshot record
  bench/           open-loop client, latency harness
  questdb-sink/    M8: archive tailer projecting the log into QuestDB
  spike/           cluster checks: process control, latency, recovery
  ui/              static dashboard (not a workspace member)
schemas/           SBE XML
deploy/            compose, bind-core scripts, spike scripts, QuestDB schema/queries
docs/              ADRs and dependency notes
tests/             integration / conformance / differential / replay
```

## Build

```bash
cargo build --workspace
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
# or
just check
```

Toolchain: Rust 1.95.0 (`rust-toolchain.toml`), edition 2024, MSRV 1.91
(`questdb-rs` 7.3 is the highest requirement).

The cluster tests and the benchmark also start deepmsg's binaries as processes.
`just deps` builds them from the revision `Cargo.toml` pins and records it in a
stamp that `bench.sh` and the e2e check, so a local measurement is the pinned
deepmsg rather than whatever was last built in the checkout (`docs/deps.md`).
The unit tests need nothing extra.

## Run the FIX gateway

```bash
cargo run -p deepbook-gateway --bin fix-gateway -- \
  --bind 127.0.0.1:9876 --session-dir target/fix-sessions
```

It accepts the configured `SenderCompID`/`TargetCompID` pair (default
`DEEPBOOK`/`CLIENT`) and journals each session under `--session-dir`. Without
`--cluster` the M1 stub answers; with it the matching engine runs in the
cluster (below). This is the single-seat mode; `--cluster --seats seats.toml`
hosts many FIX seats on one port (see [Multi-seat routing and
DeepOUCH](#multi-seat-routing-and-deepouch-m7)). `--help` lists the options.

## Cluster mode (M4)

The engine is a deepmsg `ClusteredService` hosted by `engine-container`; the
gateway is a FIX acceptor in front of a deepmsg cluster session:

```text
FIX client ──TCP──▶ fix-gateway --cluster ──▶ cluster ingress ──▶ engine-container
                         ▲                          │
                         └──── cluster egress ◀─────┘
```

With the deepmsg binaries built (`just deps`, which builds the revision
`Cargo.toml` pins and stamps it; see `docs/deps.md`) and a driver + single-node
cluster already running in `-Daeron.dir`:

```bash
cargo run -p deepbook-engine-cluster --bin engine-container -- \
  -Daeron.dir=/dev/shm/aeron -Daeron.cluster.dir=/dev/shm/cluster \
  -Daeron.cluster.members=0,localhost:25000,localhost:25010,localhost:25020,localhost:0,localhost:25040 \
  -Daeron.cluster.member.id=0 -Daeron.cluster.service.count=1 \
  -Daeron.cluster.ingress.channel=aeron:ipc -Daeron.cluster.egress.channel=aeron:ipc

cargo run -p deepbook-gateway --bin fix-gateway -- \
  --bind 127.0.0.1:9876 --session-dir target/fix-sessions \
  --cluster --driver-dir /dev/shm/aeron
```

FIX `Account` is the engine's numeric account id (a missing account is `0`);
`--symbol`/`--symbol-id` name the one engine symbol. See ADR 0006 for the
mapping and its limits.

Pre-trade risk is off by default. Enable it on the container with the
`deepbook.risk.*` properties:

```bash
engine-container ... \
  -Ddeepbook.risk.max-order-qty=1000 \
  -Ddeepbook.risk.max-notional=100000000 \
  -Ddeepbook.risk.price-band-ticks=250 \
  -Ddeepbook.risk.fat-finger-ticks=500 \
  -Ddeepbook.risk.reference-price=10000 \
  -Ddeepbook.risk.max-open-orders=100 \
  -Ddeepbook.risk.self-trade=reject-taker
```

The container prints the effective limits before it joins the cluster
(`risk max-qty=... self-trade=...`) and refuses to start on a malformed value
or on a limit that would halt every order (a zero or negative quantity or
notional limit, a negative band, a non-positive reference price). The price
band and fat-finger checks use the book's last trade, or
`deepbook.risk.reference-price` while the book has none. Risk limits are
deployment configuration, not cluster state (ADR 0005): every node must start
with the same values, and changing one restarts the cluster.

The process e2e covers the whole path — order, crossing, cancel, a cluster
snapshot, `SIGKILL` of the container and module, restart, an identical
`Snapshot` book hash and a continuation fill through the same FIX session:

```bash
cargo build -p deepbook-engine-cluster --bin engine-container
cargo test -p deepbook-gateway --test cluster_e2e -- --ignored --nocapture
```

(`just engine-e2e`). It is opt-in (`#[ignore]`) because it starts a media
driver, a consensus module, a service container and the gateway, and it skips
rather than fails when the deepmsg binaries are not built.

CI runs the epoll e2e in a separate `cluster-e2e` workflow on pull requests,
on `main` and nightly: it checks out the revision `Cargo.toml` pins from
`deepmsg/deepmsg`, builds the four deepmsg binaries in the debug profile, and
sets `DEEPBOOK_E2E_REQUIRED=1` so a missing binary fails the job instead of
skipping it. The io_uring variant stays local because it depends on the
runner's kernel and seccomp policy.

### Three-node failover

`fix-gateway` reaches a multi-member cluster through `--ingress-endpoints` and
an egress channel on a driver of its own. `crates/spike`'s `failover` run
stands that topology up with deepbook's own engine in every member:

```bash
just three-node
# DEEPBOOK_DEEPMSG_DIR=~/data/trader/deepmsg-pin just three-node
```

Three members, each with its own media driver, consensus module and
`engine-container`; one `fix-gateway`; a resting sell is placed and partly
filled; the leader's three processes are `SIGKILL`ed. The same FIX session
then fills the next buy against the replicated resting order, and the run
checks that the connection was never reopened, that each `ClOrdID` produced one
trade, and that the resting order ends `Filled`. It prints the election and
recovery times: about 4.2–4.5 s here, where all three members share one
machine.

**That number is the single-machine one and it does not carry across hosts.**
On four separate machines a failover takes about 13.6 s, and the heartbeat is
not what governs it: a follower's election state does not move until
`aeron.image.liveness.timeout` (10 s by default) plus another 3.6 s, and the
election itself takes 0.4 s. Raising or lowering `leader.heartbeat.timeout`
barely moves the total, because it only lengthens one phase inside that window.
Anything that must outlast a failover — the gateway's
`--new-leader-timeout-ms`, a client's own timer — has to be sized against the
image liveness setting, not against this 4.2–4.5 s.

Market data is off in this topology: every member applies the log, so every
member would publish its own stream (ADR 0006).

### Four hosts

`deploy/cluster-4host/` stands the same topology up across four machines — one
member each, the gateway and the load client on the fourth — and adds the
commands a failover run needs. Its README carries the deployment facts: where
the memory-mapped files have to live, what the failover budget is made of, and
why a killed member still answers `is-leader`.

### What a leader change does to the trading

Measured on four machines, with one deterministic order script run twice: once
on a quiet cluster, and once with the leader's three processes killed between
two halves of the script.

- **The outcome is the same.** With the log position factored out, the engine
  state after both runs is byte-identical, and three members that applied the
  same log agree on their snapshot byte for byte.
- **An order in flight when the leader dies is lost, not replayed.** Of 42,000
  orders sent across a failover, 951–975 never reached the log, and exactly one
  per run was applied without its report arriving. The gateway-to-cluster hop is
  at-most-once, so a client that needs at-least-once semantics has to implement
  FIX session recovery; `fix-scenario` does not.

`fix-scenario` is the client behind the first of those: it replays a script in
which every line carries the terminal status, cumulative quantity and fill
prices the engine must produce, and fails on the first line that disagrees.

## Multi-seat routing and DeepOUCH (M7)

One gateway hosts many seats over one cluster session. A seat is one account
and one protocol, fixed in `seats.toml`; `engine-container`, `fix-gateway` and
`ouch-gateway` load the same file and print its hash, so a run log shows
whether the copies agree, and the service refuses a `BindSeat` whose seat or
account does not match its own copy:

```toml
[[seat]]
seat_id = 1
account_id = 11
protocol = "ouch"
token = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

[[seat]]
seat_id = 2
account_id = 12
protocol = "fix"
sender = "DEEPBOOK"
target = "CLIENT"
journal = "seats/2"          # optional; default seat_<id>
```

Start the container with `-Ddeepbook.seats=seats.toml`. `fix-gateway
--cluster --seats seats.toml` routes the first `Logon` by `49`/`56` to its
configured FIX seat, so one port hosts every FIX seat; the OUCH seats are
served by `ouch-gateway`, which logs them in with the seat id and the seat's
32-byte token:

```bash
cargo run -p deepbook-gateway --bin ouch-gateway -- \
  --bind 127.0.0.1:9880 --driver-dir /dev/shm/aeron --seats seats.toml
```

Every command travels in an 8-byte seat envelope; the service assigns
`seat_seq` in log order and keeps a protocol-neutral per-seat outbox (8 MiB
per seat, 128 MiB across all seats) until the gateway's journal has durably
acknowledged the range (`AckSeat` follows the journal's sync policy, never a
page-cache write). A second login of the same seat fences the first by epoch,
across gateways as well as within one. An overflowed or lost journal resyncs
the seat from the account's resting orders: FIX renders the synthetic state
as an `ExecutionReport` with `ExecType=D` and `58=RESYNC`, DeepOUCH as an
`OrderAccepted`. DeepOUCH/1.0 is 14 fixed-width little-endian messages over
TCP with `TCP_NODELAY`; it is plaintext and belongs inside a colocation
private network or a dedicated VPC/private link, not on the public internet.
The wire tables, budgets and fault-injection matrix are in ADR 0012.

Snapshots are `DBS3`: the unchanged `DBS2` engine record nested under the seat
state (pins, epochs, generations, outbox contents), and `DBS3` still reads the
legacy bare `DBS1`/`DBS2` and the `MDS1`-prefixed records. The ignored
cross-gateway e2e, `a_fix_maker_and_an_ouch_taker_meet_across_two_gateways`,
rests a FIX order and crosses it from an OUCH seat.

## Time-series archive (M8)

`questdb-sink` is a separate process. It replays a recorded deepmsg consensus
log through the same deterministic engine the container runs, and projects the
engine's events into QuestDB. The matching path never talks to it.

The archive is the only source: it holds the consensus log recording and the
service snapshots, not egress, so the sink re-derives every event from ingress
rather than decoding a report stream.

- Four tables — `deepbook_fills`, `deepbook_order_events`, `deepbook_bbo` and
  `deepbook_l2_book`. The DDL and its dedup keys are in
  [`deploy/questdb/schema.sql`](deploy/questdb/schema.sql); the TCA queries
  (100 ms markout with `ASOF JOIN`, OHLCV/VWAP with `SAMPLE BY`) are in
  [`deploy/questdb/queries_tca.sql`](deploy/questdb/queries_tca.sql).
- Every row carries the engine's own identity — `(ts, log_pos, event_seq)` for
  order rows and `(ts, symbol, md_seq)` for market rows — and those are the
  tables' `DEDUP UPSERT` keys. A replay after a **sink or server process
  crash** (`SIGKILL`) rewrites the same keys, so a killed sink converges to the
  same rows. An acknowledged HTTP ILP batch is in the server's WAL, which is
  not the same promise as an `fsync` across a host power loss.
- A replay to a container snapshot's position reproduces the container's
  `book_hash`; the ignored integration test checks that against a retained
  cluster run. The newest term's committed bound comes from the local CnC
  commit-position counter, and a term that cannot be proven committed is
  refused rather than projected speculatively.

Run it (the full recipe, including the no-Docker QuestDB start, is
[`deploy/questdb/README.md`](deploy/questdb/README.md)):

```bash
cargo build --release -p deepbook-questdb-sink
target/release/questdb-sink --cluster-dir <cluster dir> --aeron-dir <aeron dir> \
  --questdb 'http::addr=127.0.0.1:9000;protocol_version=2;'
# without --questdb it is a dry run: every row is encoded, nothing is sent
deploy/questdb/demo.sh <cluster dir> <aeron dir>   # schema, replay, TCA answers
# <to-position> is the committed log position the replay stops at
deploy/questdb/chaos.sh <cluster dir> <aeron dir> <to-position> 3   # kill, restart, compare
```

`questdb-sink` reads the same `-Ddeepbook.engine.*`, `-Ddeepbook.risk.*` and
`-Ddeepbook.seats` settings as `engine-container` (flags or a property file).
Those are deployment configuration, not log state: a replay with different
risk limits or a different seat registry can gate commands differently, so
pass the container's configuration to the sink as well.

Measured on the single-host rig (`release`, 8 CPUs) with a synthetic log of one
million takes against one resting order (6.1M rows, 1M fills):

| what | result |
|---|---|
| projection, one core, no database | 6.1M rows in 4.2 s = **1.44M rows/s** |
| end-to-end HTTP ILP into a colocated QuestDB | **406K rows/s** (sink CPU 4.8 s of 15.0 s) |
| catch-up after the server was frozen 5 s | 17 s for 6.1M rows |
| three SIGKILLs during the projection | final table counts equal the baseline exactly |

The hot-path isolation is measured, not assumed: with QuestDB stopped with
`SIGSTOP` and the sink blocked on its flush, the FIX benchmark's p99 was
215 µs against a 265–292 µs baseline; with QuestDB ingesting on the same
8-core host, p99 rose to 7.6 ms. That is host CPU contention, not a
sink/cluster interaction, so the strict "within 1%" claim needs a separate host
or a cgroup for the projection.

The synthetic generator (`crates/questdb-sink/tests/synthetic_log.rs`) writes a
real archive recording of a `SessionOpen`, two `BindSeat`s and N `SeatCommand`s,
so the sink cannot tell it from a cluster's own recording. QuestDB 10.2.0
requires Java 25; on a Java 21 host 9.2.2 has the same array, nanosecond and
dedup surface. Both were validated, including a full re-send under `DEDUP`.

Known debt: a `DBS3` snapshot does not carry `seat -> cluster_session_id`
bindings, so a sink starting from a mid-stream snapshot needs a binding
pre-pass or a `DBS4` snapshot. This version replays from genesis and refuses a
log whose earliest term starts mid-history.

## Benchmark (M5)

`fix-bench` is an open-loop FIX client. It queues IOC buys at absolute send
deadlines, takes `t0` when the order is queued and `t1` when the first report
for its `ClOrdID` is decoded, and prints nearest-rank percentiles:

```bash
cargo run --release -p deepbook-bench --bin fix-bench -- \
  --connect 127.0.0.1:9876 --rate 10000 --samples 100000 --warmup 5000
# or one JSON object for a script:
cargo run --release -p deepbook-bench --bin fix-bench -- --json ...
```

Every order it sends is an IOC buy at a price the book does not cross, so each
is acknowledged and then cancelled: **the benchmark produces no trades.** These
numbers describe the pipe — FIX decode, gateway, cluster replication, book
insertion and cancel — and never the matcher. `fix-scenario` is the client that
does cross, and checks each fill (see below).

The one-click stack (driver + module + `engine-container` + `fix-gateway
--cluster`) prints the machine fingerprint and the result table:

```bash
deploy/bench.sh --rate 10000 --samples 20000 --warmup 2000
deploy/bench.sh --journal-sync each ...   # the M1 durability policy
deploy/bench.sh --tick-us 50 ...          # epoll poll ceiling; 200 µs default
```

`--journal-sync batch --journal-batch 64` (the script's default) batches the
session journal and sequence-file syncs; a crash then loses at most 63
outbound messages (ADR 0007). The default deployment keeps M1's
`fdatasync`-per-message policy.

The gateway runs on `epoll` by default and on `io_uring` with `--backend
uring` (ADR 0009). The backend comparison is one command:

```bash
deploy/bench.sh --compare --rate 5000 --samples 20000 --warmup 2000
```

It runs `epoll, uring, uring, epoll` (ABBA), a separate gateway process and
account per arm, and prints:

| backend | p50 | p90 | p99 | p99.9 | completed |
|---|---|---|---|---|---|
| epoll | 311–312 µs | 313 µs | 339–403 µs | 1.6–6.0 ms | 20 000 / 20 000 |
| io_uring | 112 µs | 112–113 µs | 123–175 µs | 0.6–1.2 ms | 20 000 / 20 000 |

Both arms sustained 5 000 orders/s at a 5 k/s offered rate; the uring p50 is
64% lower (median 112 µs against 311 µs). At this rate the epoll median is the
uring median plus the 200 µs poll ceiling — the poll design, not the I/O path:
at 10k/s the queue never empties and `--tick-us 50` and `--tick-us 200` give
the same median (193 µs against 197 µs). The run takes about a minute because
each arm waits out the consensus module's session timeout before the next.

The same stack at a 10k/s offered rate, 20k samples, default 200 µs tick:

| journal policy | achieved | p50 | p99 | p99.9 |
|---|---|---|---|---|
| `each` (M1) | 10.0k orders/s | 205 µs | 3.31 ms | 6.20 ms |
| `batch 64` | 10.0k orders/s | 197 µs | 234 µs | 1.40 ms |

Both policies keep up with the offered rate here, so batching buys the tail
rather than the rate: p99 falls by 14× and p99.9 by 4.4×. (The WSL2 run of the
same comparison also showed a throughput difference, 5.5k against 9.8k
orders/s; it does not reproduce on this machine.) The 50k/s offered run still
saturates below the offered rate — 45.9k orders/s with a 54 ms median backlog —
reported as a backlog, not as a throughput.

All numbers above are from the Linux bench machine (Intel i7-9700K, 8 CPUs,
kernel 7.0.0-38-generic, `release` profile, deepmsg `4bddeef`, session
directories on `/dev/shm`). Each run prints the machine fingerprint and the
binary digests, and `bench.sh` refuses binaries that are not the pinned revision
(`docs/deps.md`). The WSL2 numbers in earlier versions of this section are
superseded.

### DeepOUCH and the FIX-vs-OUCH ABBA (M7)

`ouch-bench` is the DeepOUCH open-loop client; it shares the absolute-time
scheduler and the histogram with `fix-bench` (t0 when the frame is queued for
the socket, t1 at the first report for its `cl_ord_id`):

```bash
cargo run --release -p deepbook-bench --bin ouch-bench -- \
  --connect 127.0.0.1:9880 --seat 1 --token <64 hex> \
  --rate 5000 --samples 20000 --warmup 2000
```

`deploy/protocol-abba.sh` runs the pre-registered comparison against an
already-running stack (one cluster, one container, `fix-gateway --seats` and
`ouch-gateway --seats`): FIX → OUCH → OUCH → FIX, one JSON per arm, the
FIX/FIX noise floor, and `--fix-cpus`/`--ouch-cpus` to pin each client.

On the single-host e2e rig at 5 000 orders/s (20 000 samples) OUCH's p50 was
245 µs against FIX's 309–312 µs, **21% lower**; p99 was 3.4% worse and
`E[X | X < p99]` 5.7% lower. The p50 clears twice the FIX-vs-FIX noise floor
(0.86%), but the preregistered `E[X]`/p99 gate is **not met**: at this point
the protocol gain is diluted by the cluster, the event loop and the client's
own cost. At 2 000 orders/s the arms are inside the noise floor. At 10 000
orders/s the single-host stack tops out at about 7.8k orders/s with a ~0.11 s
p50 — a capacity result, not a protocol measurement; pinning the processes
and the multi-host run are the next capacity steps.

These are single-host e2e numbers from 2026-11-28, not the bench machine's
numbers above: different topology, separate binaries and no market data.

### Dashboard and Grafana

The engine publishes its `BookUpdate`/`Trade` stream on the same deepmsg
driver. `deepbook-admin` subscribes, mirrors the book and trade tape, and
serves a build-free dashboard plus Prometheus metrics:

```bash
deploy/bench.sh --admin --serve --rate 2000 --samples 5000
# dashboard: http://127.0.0.1:26060
# metrics:   http://127.0.0.1:26060/metrics
```

The page shows order-book depth, recent trades and the last benchmark's
p50/p90/p99; `/ws` pushes the conflated view at 10 Hz. The recovery channel is
served by a dedicated thread in `engine-container`, so a dashboard that
connects while the cluster is idle still gets a snapshot.

The kill switch is a real write path: `POST /api/kill` offers
`Command::KillSwitch` to the cluster log on the admin's own cluster session,
and `GET /api/control` reports what was submitted. The body is `{}` (or empty)
for the whole market and `{"account": N}` for one account:

```bash
curl -s -X POST localhost:26060/api/kill -d '{"account": 7}'
# {"status":"queued","account":7}
curl -s localhost:26060/api/control
# {"connected":true,"pending":0,"kill_all":false,"killed_accounts":[7],...}
```

A kill has no engine acknowledgement, and no un-kill: the kill state is in the
cluster snapshot, so resuming means restarting the cluster with a fresh log.
Only a loopback client may kill unless `--control-token TOKEN` is set, in
which case `Authorization: Bearer TOKEN` is required (the dashboard itself has
no login). ADR 0008 records the design and its limits.

Grafana and Prometheus are provisioned from `deploy/`:

```bash
deploy/bench.sh --admin --serve --admin-host 0.0.0.0
docker compose -f deploy/docker-compose.monitoring.yml up -d
# Grafana http://127.0.0.1:3000, Prometheus http://127.0.0.1:9090
```

The dashboard panels cover benchmark RTT/throughput, market-data rate, book
levels and quantity, trades, and the cluster's commit position, snapshot count
and role. ADR 0008 records the market-data wiring and the admin design.

## FIX conformance

```bash
./tests/fix_conformance/run.sh
```

Starts the real gateway and drives it with QuickFIX/J and a byte-level probe:
logon, order/report, an in-window resend with `43`/`122` and an admin gap fill,
and an over-window `Logout`. The script fetches the QuickFIX/J jars into
`target/quickfixj/` on first use; see
[`tests/fix_conformance/README.md`](tests/fix_conformance/README.md).

## Matching engine (M2)

```bash
cargo test -p deepbook-engine-core
```

`engine-core` is a pure state machine: the only ordering input is the log
position, and every output is an event. Price-time matching runs over a slab
and a **price band with a three-level radix-64 bitmap** (ADR 0011): each side
is a contiguous `Box<[PriceLevel]>` over a 262,144-tick band (4 MiB per side)
plus `l0`/`l1`/`l2` words, so the best price is three `tzcnt`/`lzcnt`s and
opening a new level is an array write and a bit set. The duplicate-`ClOrdID`
window's table rebuilds once live entries plus eviction tombstones reach 7/8
of its slots, and its hash ends in a murmur-style mix: a long run of unique
ids used to degrade from microseconds to minutes per command when the window
rolled; one million commands now take 0.44–0.66 s. An order priced outside
the band still rests, in a cold `BTreeMap` (`outlier_inserts` counts the one
allocating path). When the last trade comes within 16,384 ticks of an edge,
or leaves the band, the base moves once, aligned to 65,536 ticks, and is
persisted in the engine snapshot (v3). It implements limit and market orders,
DAY/GTC/IOC/FOK, cancel/replace (a same-price size reduction keeps queue
priority), post-only, self-trade prevention (off, cancel resting, or reject
taker), the common pre-trade limits, a bounded duplicate-`ClOrdID` window and
end-of-day expiry of resting DAY orders (a logged `ExpireDayOrders` command
offered by the cluster service at UTC midnight). A retry of an accepted order
replays its original acknowledgement instead of rejecting it.

The acceptance tests are in the crate:

- `tests/differential.rs` runs proptest command streams through the slab engine
  and a naive `Vec` oracle, comparing trades and the final book view.
- `tests/allocation.rs` installs a counting allocator and asserts that
  matching, canceling, opening a brand-new in-band level and rolling the
  duplicate window allocate **zero** after warmup (out-of-band inserts are the
  one counted exception).
- Unit tests cover partial fills, price-time priority, market sweeps, TIF,
  post-only, self-trade, replace priority, risk and replay determinism.

Snapshot serialization and the cluster adapter are M4; market data is M3.

## Market data (M3)

```bash
cargo test -p deepbook-marketdata

# the driver loss-generator test (needs the deepmsg checkout and its binaries)
DEEPBOOK_DEEPMSG_DIR=../deepmsg cargo test -p deepbook-marketdata \
  --test deepmsg_loss -- --nocapture
```

`marketdata` has a producer-side `MarketDataService` and a consumer-side
`Subscriber`:

- one contiguous `md_seq` per symbol, assigned to every incremental (trade and
  book update);
- a bounded ring of recent incrementals and a level snapshot at the last
  sequence;
- a subscriber that ignores stale/duplicate messages, reports a hole, and
  recovers through the request/response channel with either the missing
  incrementals or a snapshot;
- a versioned fixed wire frame (`marketdata::wire`), with a deepmsg transport
  adapter (`marketdata::deepmsg`) and a `reliable=false` subscription for the
  loss path.

`tests/recovery.rs` drives a simulated lossy link (including a blackout longer
than the ring), and `tests/deepmsg_loss.rs` starts the production media driver
with `deepmsg.debug.send.data.loss.drop.every=4`, publishes 1024-byte frames,
and proves the subscriber catches up with the same book. The driver test skips when the
deepmsg checkout is absent, so the default workspace run needs no external
build. ADR 0004 records the channel and recovery semantics.

## Snapshots and cluster adapter

`engine-core` has `Engine::snapshot()` / `Engine::restore()`:
the snapshot preserves the slab slots, every slot's generation, the free-list
order, the band levels and their base price (schema v3), the idempotency
window, the DAY/GTC flag, the open-order counts and the kill switches. A
restored engine has the same book hash and produces the same future order ids
and events as the engine that wrote the snapshot.

`engine-cluster` has the SBE `DBS2` snapshot record and, since M7, the `DBS3`
envelope around it (seat pins, epochs, generations and outbox contents), the
`EngineService` `ClusteredService` adapter (seat envelope command/event wire,
per-account routing, the per-seat outbox, chunked snapshot write and restore)
and the `engine-container` binary. The gateway's cluster client and the
process-based single-node kill/restart e2e are covered above; ADR 0005, ADR
0006 and ADR 0012 record the decisions.

## Dependency on deepmsg

deepmsg is pinned by revision, not by branch. The pin and the local-development
patch recipe are in [`docs/deps.md`](docs/deps.md).

## Cloud benchmark campaign (2026-12)

The five-host M8/capacity campaign (three members, a gateway/load host and a
Jumpbox running QuestDB 10.2.0) is described in
[`deploy/cloud-bench/README.md`](deploy/cloud-bench/README.md). The
pre-registration, plan and result tree are under
[`benchmarks/2026-12-m8-cloud/`](benchmarks/2026-12-m8-cloud/). The member
lifecycle is the unchanged `deploy/cluster-4host/run-cluster.sh`; the campaign
adds four OUCH gateways, an eight-connection load, the M8 sink and the
collection scripts.

## License

Apache-2.0. See [`LICENSE`](LICENSE).
