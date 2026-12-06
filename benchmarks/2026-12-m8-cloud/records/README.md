# Result records

One directory per run: `records/<YYYYMMDD-HHMMSS>/`.

```
<run-id>/
  RUN-INFO.md
  fingerprint/            # uname, lscpu, free, binary sha256 per host
  preflight/              # RTT, dd, perf, java, QuestDB, ports, run-cluster list
  p1-discovery/rate-<n>/
  suite1-abba/
  suite2-single/rate-<n>/
  suite3-three/rate-<n>/
  suite4-questdb/A1|B|B2|A2/
  suite5-failover/
  summary.csv
  summary.md
  checksums.sha256
  logs/                   # pulled sink output and any application log
```

Each `<case>/` directory carries:

| file | meaning |
|---|---|
| `case.env` | run id, commit, deepmsg pin, topology, rate, workload, cores |
| `bench-w0..3.json` | one per bench process (aggregate + per connection) |
| `series-w0..3.jsonl` | one line per second per process |
| `metrics/engine-node*.prom` | engine `/metrics` at the end of the case |
| `metrics/ouch-gateway-*.prom`, `metrics/fix-gateway.prom` | gateway snapshots |
| `counters/cnc.txt` | `cnc-dump --all`, including `Cluster election count` |
| `counters/disk-node*.txt` | archive/cluster directory sizes |
| `samplers/pidstat-*.log` | per-thread CPU during the case |
| `checksums.sha256` | the case's own artifact manifest |
| `logs/sink.*` | Suite 4/5 only: sink stdout and progress JSONL |

## What is not committed

- deepmsg archive recordings (`archive/` under each member's run root);
- the QuestDB data directory;
- binary packages and `.pem` files.

Record their paths, sizes and sha256 in `RUN-INFO.md`. The commit cap is 50 MiB
per run (`deploy/cloud-bench/artifacts.sh check` enforces it); keep raw
recordings outside git and refer to them by hash.

## Summary columns

`summary.csv` uses:

```
run_id,suite,case,workload,offered_rate,achieved_rate,completed,rejected,
unanswered,fills,filled_qty,p50_us,p99_us,p999_us,engine_applied,
engine_filled,gateway_pending_max,outbox_high_water,election_count,notes
```

`summary.md` is the human table; it must name the deepmsg pin and the boot
(the same numbers do not compare across boots).
