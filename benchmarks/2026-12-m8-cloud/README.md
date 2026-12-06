# 2026-12 M8 cloud campaign

Status: **prepared, not run.** This directory holds the pre-registration and
the result tree for the five-host campaign described by
`deploy/cloud-bench/`.

## What is being measured

- **Suite 1**: FIX 4.4 vs DeepOUCH/1.0, F -> O -> O -> F, each arm on the same
  gateway core, two discarded pre-arms, FIX/FIX noise floor.
- **Suite 2**: one-member cluster (quorum 1), Workload A and the 1:1 crossing
  Workload B, stepped ramp.
- **Suite 3**: three-member cluster, Workload B, stepped ramp, gateway and
  engine attribution.
- **Suite 4**: the M8 sink on node1 following node1's local recording while
  QuestDB 10.2.0 ingests on the Jumpbox: A1 / B / B2 / A2, the frozen-Quarkus
  cell, SIGKILL of the sink, SIGKILL of QuestDB, and the TCA queries.
- **Suite 5**: the same sink on node1 across a `kill -9` of node0: term 0 ->
  term 1, with the old leader's uncommitted tail excluded.

## Files

- `PREREG.md` — the gates, committed before the run.
- `PLAN.md` — the topology, workloads and command sequence.
- `records/README.md` — what every case directory must contain.
- `records/<run-id>/` — filled by `deploy/cloud-bench/campaign.sh`.

## Reproduce

```bash
# on the Jumpbox, after scripts/cloud-package.sh + cloud-upload.sh
cp deploy/cloud-bench/m8.env.example deploy/cloud-bench/m8.env   # edit addresses
deploy/cloud-bench/preflight.sh
deploy/cloud-bench/campaign.sh all
deploy/cloud-bench/artifacts.sh check --run-dir \
    benchmarks/2026-12-m8-cloud/records/<run-id>
```

The headline table lives in `records/<run-id>/summary.md`; the machine-readable
form is `summary.csv`. Archive recordings and QuestDB's data directory are not
committed; their sizes and hashes are in `RUN-INFO.md`.

## Boundaries

- All five hosts are spot; a result is pulled after each suite, and the
  Jumpbox is the only host that must survive the whole campaign.
- No real-time dashboard. The app hosts publish local `/metrics`; the
  controller snapshots them per case; charts are made after the run.
- The member lifecycle is `deploy/cluster-4host/run-cluster.sh`, unchanged.
- `questdb-sink --follow`, `ouch-bench --seats/--workload` and the gateway
  `/metrics` endpoint are P0.5 code; this campaign does not start until they
  are built and the preflight accepts them.
