# RUN-INFO

- run id: `<run-id>`
- date: `<ISO-8601>`
- operator: `<name>`
- deepbook commit: `<sha>`
- deepmsg pin: `<rev>` (must include #189/#190/#191)
- binary sha256: see `preflight/sha256.txt`
- package sha256: `<sha>`

## Topology

| host | role | image | kernel | cores | disk |
|---|---|---|---|---|---|
| node0 | leader/archive/engine | | | 16/16, SMT off | 200 GiB |
| node1 | follower + questdb-sink | | | 16/16, SMT off | 200 GiB |
| node2 | follower | | | 16/16, SMT off | 200 GiB |
| node3 | 4 gateways + 4 benches | | | 16/16, SMT off | 100 GiB |
| jumpbox | controller + QuestDB 10.2.0 | | | 16/16, SMT off | 300 GiB |

- AZ / vSwitch / deployment set: `<fill>`
- node0 -> node1 / node2 RTT: `<from preflight/rtt-*.txt>`
- node3 -> node0 RTT: `<fill>`

## QuestDB

- version: 10.2.0, Java 25
- data directory: `<path>`, filesystem `<type>`, free before/after: `<GiB>`
- measured ingestion ceiling (synthetic 6.1M rows): `<rows/s>`
- Suite 4 rate chosen: `<orders/s>` (<= 70% of the measured ceiling)

## Deviations

- `<time>` `<what changed>` `<why>`

## Not committed

| artifact | path | size | sha256 |
|---|---|---|---|
| archive recordings | `<memberN/archive>` | `<size>` | `<sha>` |
| QuestDB data directory | `<path>` | `<size>` | `<sha>` |
| package | `<file>` | `<size>` | `<sha>` |
