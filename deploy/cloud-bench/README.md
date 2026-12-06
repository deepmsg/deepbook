# cloud-bench

The five-host M8/capacity campaign: three cluster members, one gateway/load
host, and one Jumpbox that runs QuestDB 10.2.0 and the controller.

```
node0  c9i.8xlarge 16/16, SMT off   leader, archive, engine; DPDK media on eth1
node1  same                         follower, then leader after the Suite 5 kill;
                                    DPDK media; questdb-sink tails its recording
node2  same                         follower; DPDK media
node3  same                         4 x ouch-gateway, 1 x fix-gateway,
                                    4 x ouch-bench; the client media driver
                                    takes eth1 for DPDK, the gateways and
                                    benches stay on kernel sockets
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
3b. DPDK: the data NICs (`eth1`, `0000:00:06.0`) on the members and on the
   client host are bound to vfio-pci; the client's media driver runs on DPDK,
   while its gateways and benches stay on kernel sockets. Set the `*_DATA_IP` addresses and the
   VPC next-hop MAC in `m8.env`; `dpdk.sh deploy` installs/checks DPDK, sets
   huge pages and verifies that both DPDK trees link `rte_eal_init`; `dpdk.sh
   bind` runs before the cluster `up`, and `campaign.sh` unbinds after each
   suite. The package carries the Rust `deepmsg` DPDK tree at
   `/opt/deepmsg-dpdk` and the C++ `deepmsg-cpp` DPDK tree at
   `/opt/deepmsg-cpp-dpdk/bin`; the campaign's three-member cluster uses the
   Rust tree, and the C++ tree is ready for the single-member
   `deploy/cluster-cpp` interop rig. The gateways and benches are deepbook's
   Rust programs on kernel UDP either way.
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
tar --no-same-owner --no-overwrite-dir -C / -xzf cloud-bench-<date>.tgz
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
- **DPDK is the cluster media, on the members and on the client's media
  driver.** The gateways and benches on node3 keep their kernel sockets. The
  C++ DPDK binaries are for the C++ cluster arm; a three-member C++ launcher is
  not part of this campaign yet.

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

## DPDK member pins

The members use the `deepmsg/bench/cluster-arms` **spread** layout:
driver agents 1/2/3, driver process `taskset 1,2,3,11`, archive 4,5,6
(`DEDICATED`), cluster node 7, engine 8; 0/9/10 are free, 12 is IRQ.
The combined archiving driver cannot carry the DPDK media; DPDK starts the
separate `deepmsg-driver` and `deepmsg-archive`.
