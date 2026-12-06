# cloud-bench

The five-host M8/capacity campaign: three cluster members, one gateway/load
host, and one Jumpbox that runs QuestDB 10.2.0 and the controller.

```
node0  c9i.8xlarge 16/16, SMT off   leader, archive, engine
node1  same                         follower, then leader after the Suite 5 kill;
                                    questdb-sink tails its local recording
node2  same                         follower
node3  same                         4 x ouch-gateway, 1 x fix-gateway,
                                    4 x ouch-bench (2 connections each)
jumpbox 16/16, 64 GiB, PL2         controller, result collection, QuestDB
```

The member lifecycle is **not** reimplemented here: `run-cluster.sh up/down/
status/counters/kill-leader` from `deploy/cluster-4host/` is used unchanged
(decision 2026-12-06). This directory only adds the four OUCH gateways, the
multi-connection OUCH load, the M8 sink, QuestDB, and the collection.

## Before anything runs

1. Build and upload the package:
   `scripts/cloud-package.sh`, then `scripts/cloud-upload.sh`.
2. Copy the example environment on the Jumpbox:
   `cp deploy/cloud-bench/m8.env.example deploy/cloud-bench/m8.env` and edit the
   five addresses.
3. Upload QuestDB 10.2.0 and a Java 25 runtime; set `CLUSTER_QUESTDB_HOME` and
   `CLUSTER_QUESTDB_JAVA`.
4. Run `deploy/cloud-bench/preflight.sh`. It fails unless:
   - all five hosts report **16 physical cores and one thread per core**;
   - the member and Jumpbox disks have the planned headroom
     (members 150 GiB free, node3 80 GiB, Jumpbox 250 GiB);
   - `/dev/shm` has at least 16 GiB;
   - the binaries and the P0.5 surfaces exist (`ouch-bench --seats`,
     `ouch-bench --workload`, `ouch-gateway --metrics-bind`,
     `questdb-sink --follow`);
   - the seats file is on node3 and node1;
   - node3's gateway and metrics ports are free.

## The campaign

```
deploy/cloud-bench/preflight.sh
deploy/cloud-bench/campaign.sh p1       # discovery, Workload A
deploy/cloud-bench/campaign.sh suite1   # FIX vs OUCH ABBA, same core
deploy/cloud-bench/campaign.sh suite2   # one-member cluster
deploy/cloud-bench/campaign.sh suite3   # three-member Workload B
deploy/cloud-bench/campaign.sh suite4   # QuestDB A1/B/B2/A2
deploy/cloud-bench/campaign.sh suite5   # follower sink across a kill
deploy/cloud-bench/campaign.sh all
deploy/cloud-bench/artifacts.sh check --run-dir benchmarks/2026-12-m8-cloud/records/<run-id>
```

Results are written under `benchmarks/2026-12-m8-cloud/records/<run-id>/`.
Every case has `case.env`, the per-worker JSON, per-second series, metrics,
counters, pidstat and logs. Archive recordings and QuestDB's data directory are
never committed; record their sizes and hashes in `RUN-INFO.md` instead.

## What is measured, and what is not

- **Measured**: engine `/metrics` (applied, filled, filled qty, commit, book
  hash, outbox watermarks), gateway `/metrics` (orders, reports, rejects,
  outbound high water, backpressure), cluster counters (including
  `Cluster election count`), client p50/p90/p99/p99.9, the gateway process
  CPU, and the sink progress.
- **Not run**: the Victoria/Grafana stack. There is no real-time dashboard in
  this campaign (decision 2026-12-06); charts are made after the run from the
  collected files. On Suite 4's timed arms the app-host log shipping is off.
- **Not in this directory**: the `run-cluster.sh` member lifecycle, the engine
  and gateway code, and the QuestDB schema (they live in their own places).

## Ports and cores

| what | where | port | core |
|---|---|---|---|
| cluster ingress | node0..2 | 25000..25002 | driver 2/3/4 |
| legacy fix-gateway (stopped) | node3 | 25050 | 14 |
| campaign FIX (Suite 1) | node3 | 25050 | 5 |
| OUCH gateways | node3 | 9881..9884 | 5..8 |
| OUCH metrics | node3 | 26881..26884 | - |
| FIX metrics | node3 | 26880 | - |
| engine metrics | node0..2 | 26100 | - |
| ouch-bench | node3 | - | 9..12 |
| sink | node1 | - | 9 |
| QuestDB HTTP/ILP | jumpbox | 9000 | - |

The legacy FIX gateway that `run-cluster.sh up` starts is stopped by
`gateways.sh`; it is the single-session path, not the seat path this campaign
compares.

## Known debts

- `questdb-sink --follow` and the OUCH bench/gateway surfaces are P0.5 code;
  preflight fails until they are built.
- The engine accepts `BindSeat` without `deepbook.seats` (the registry is an
  optional validation layer), so the member scripts stay unchanged; the
  gateways get their authentication from `seats_10.toml`.
- The sink's live replay uses `length = i64::MAX - from` to avoid the archive
  server's `position + length` overflow; the client-side workaround is enough
  for this campaign.
- `run-cluster.sh up` deletes its run root. Pull every case before the next
  `up`; `campaign.sh` does this per suite.
