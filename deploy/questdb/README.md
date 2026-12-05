# M8: the QuestDB sink

`questdb-sink` replays a recorded deepmsg cluster log and projects the engine's
events into four QuestDB tables. It is a separate process; the cluster does not
know it exists.

## Run

QuestDB 10.2.0 is the target (arrays, `TIMESTAMP_NS`, `DEDUP UPSERT`).

With Docker:

    docker compose -f deploy/questdb/docker-compose.yml up -d

Without Docker (this host):

    mkdir -p /tmp/questdb && cd /tmp/questdb
    curl -LO https://repo1.maven.org/maven2/org/questdb/questdb/10.2.0/questdb-10.2.0.jar
    java -p questdb-10.2.0.jar -m io.questdb/io.questdb.ServerMain -d /tmp/questdb/root

Then create the tables **before the first replay**:

    curl -G http://localhost:9000/exec --data-urlencode "query=$(cat deploy/questdb/schema.sql)"

and replay:

    cargo run -p deepbook-questdb-sink --bin questdb-sink -- \
      --cluster-dir <member cluster dir> \
      --aeron-dir <aeron dir> \
      --questdb 'http::addr=127.0.0.1:9000;protocol_version=2;' \
      --checkpoint <somewhere>/sink.checkpoint

Without `--questdb` the sink is a dry run: it encodes every row and sends
nothing.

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
  `logPosition = -1` until the term ends, so the sink takes the newest
  snapshot's position as the bound. A recording that is not provably committed
  is refused rather than projected speculatively.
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
