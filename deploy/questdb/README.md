# M8: the QuestDB sink

`questdb-sink` replays a recorded deepmsg cluster log and projects the engine's
events into four QuestDB tables. It is a separate process; the cluster does not
know it exists.

## Run

QuestDB 10.2.0 is the target (arrays, `TIMESTAMP_NS`, `DEDUP UPSERT`). Its
build is compiled for Java 25 (class file 69), so a Java 21 host needs QuestDB
**9.2.2** (same array, nanosecond and dedup surface) or a JRE 25 for 10.2. Both
were validated: the schema applies, ILP v2 arrays are accepted (a one-sided
book writes an empty array), deduplication survives a full re-send, and the
tables match exactly after kills and a frozen server.

With Docker:

    docker compose -f deploy/questdb/docker-compose.yml up -d

Without Docker (this host):

    mkdir -p /tmp/questdb && cd /tmp/questdb
    curl -LO https://github.com/questdb/questdb/releases/download/10.2.0/questdb-10.2.0-no-jre-bin.tar.gz
    tar xzf questdb-10.2.0-no-jre-bin.tar.gz
    mv questdb-10.2.0-no-jre-bin questdb-10.2.0
    ./questdb-10.2.0/questdb.sh start -d /tmp/questdb/root

Then create the tables **before the first replay**:

    curl -G http://localhost:9000/exec --data-urlencode "query=$(cat deploy/questdb/schema.sql)"

and replay:

    cargo run -p deepbook-questdb-sink --bin questdb-sink -- \
      --cluster-dir <member cluster dir> \
      --aeron-dir <aeron dir> \
      --questdb 'http::addr=127.0.0.1:9000;protocol_version=2;' \
      --checkpoint <somewhere>/sink.checkpoint

Without `--questdb` the sink is a dry run: it encodes every row and sends
nothing. `--from` trims the *projection* only: the engine still replays the log
from genesis, because a command must be applied to the state the previous
commands built.

## What the checkpoint guarantees

The replay is deterministic: the same log produces the same `ts`, `log_pos`,
`event_seq` and `md_seq`. The `DEDUP UPSERT KEYS` in `schema.sql` are exactly
those identities, so replaying a window after a crash writes the same keys and
QuestDB keeps one row of each. The checkpoint is an optimisation — it tells the
run which rows were already acknowledged, so a restart does not re-send them.

The engine state itself is **not** checkpointed. A restart replays the engine
from the base of the log (or the snapshot) up to the checkpoint; the projection
suppresses rows below it. That is why the SIGKILL test can kill the sink at any
point and still assert bit-exact totals.

## Boundaries

* **Committed positions only.** A live term's `recording.log` entry has
  `logPosition = -1` until the term ends. The sink bounds the newest term by
  the local CnC `Cluster commit-pos` counter (type 203), falling back to the
  newest snapshot. If the counter is gone — a restarted driver reinitialises
  the CnC file — the tail has no provable bound and the run is refused unless
  the operator passes `--to` (the assertion that the tail was committed).
* **Snapshot records have a container prefix.** A service snapshot recording
  starts with `SnapshotMarker(BEGIN)`, the live `ClientSession` records and
  `SnapshotMarker(END)`; the business's `DBS3` bytes follow END. The sink skips
  the prefix by SBE header (schema 111, templates 100 and 102).
* **Snapshot bootstrap and seat bindings.** A `DBS3` snapshot carries the
  engine, `md_seq` and the seat outboxes, but **not** the
  `cluster_session_id -> seat` bindings. A real cluster restart re-establishes
  them from the log (gateways rebind); a sink starting from a mid-stream
  snapshot of a *running* cluster would not. The v1 sink therefore replays from
  the earliest recorded term, where every `BindSeat` is present. If the log has
  been truncated past those binds, the run must be refused — the durable fix is
  a snapshot format that carries the bindings (a `DBS4` change).
* **QuestDB durability.** An HTTP ILP 2xx means "committed to the WAL", not
  "fsynced to disk". The zero-loss claim holds for a killed sink process, not
  for a host that loses power mid-write.
