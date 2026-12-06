# deepmsg dependency

deepbook depends on deepmsg as infrastructure. deepmsg is **not** published to
crates.io, so the dependency is a git dependency pinned to a revision.

## Policy

- Pin a `rev`, never `branch = "main"`. deepmsg is under active development;
  a moving branch would make builds non-reproducible.
- Bump the pin deliberately, in its own commit, with a note in the commit
  message saying which deepmsg change is being taken.
- CI builds against the pinned rev. `.github/workflows/deepmsg-main.yml` also
  builds against deepmsg `main` nightly and on demand; it is advisory only and
  is not a required check.

## Current pin

Wired in the root `Cargo.toml` under `[workspace.dependencies]` at:

```
98f4ed0
```

The bump from `03a7797` takes three deepmsg batches (#189–#191) and changes
no API deepbook calls:

- `#189` (`6202dd8`) — the ingress image cleans to the reader's target, not one
  fixed 16 KiB step. At high rates the fixed step lagged the byte stream and
  could clear live frames on a reused term partition.
- `#190` (`fcdda82`) — the send batch setting is read, and its pair is checked
  at start.
- `#191` (`98f4ed0`) — the image cleaning runs on the conductor, as the
  reference has it, recovering the tail the #189 fix cost.

The four-host smoke and the cloud campaign's preflight must be rerun against
the new binaries; the deepmsg stamp (`target/release/deepbook-deps.txt`) moves
with them.

The bump from `654ece4` takes eight deepmsg batches (#181–#188) and changes
nothing in this repository's source: `cargo check --workspace`, `clippy` and
the workspace tests pass against the new pin unchanged. `#186` moves the
compatibility baseline to Aeron 1.54.2 — the pinned binaries now report
`1.54.2` (packed `79362`) in the system counters, which is a claim about the
contracts deepmsg implements, not a name deepbook reads. `#188` has a cluster
member reach its own archive on the local control stream; the deployment
scripts and harnesses here already pass
`aeron.archive.local.control.channel` and
`aeron.archive.local.control.stream.id` everywhere a member starts, so no
configuration moves. The rest is behaviour and tests: one bounds table in
front of every SBE decoder (#181), the receive side polling every queue the
device was given (#182), every fuzz target's corpus and the broadcast counter
the smoke found (#183), the media address read before the configuration
(#184), a snapshot slot the writer could not have written is refused (#185),
and the fuzz corpus surviving from one night to the next (#187).

The bump from `5ed87c1` takes five deepmsg batches (#176–#180) and one
**public name change** deepbook follows in this change. In the cluster
client, `AeronCluster` and `AeronClusterContext` are now `ClusterClient` and
`ClusterClientContext` (#179): the reference's class name was the last public
type in the workspace carrying the `Aeron` brand, and deepmsg's ADR-0005 now
says a mirrored class name drops it. The compile break is the whole of it —
no wire or configuration name moves (`aeron.dir`, `aeron.cluster.*`,
`aeron:ipc` are the driver's and the protocol's names, not deepmsg's).

The rest of the batch is behaviour and tests: the full receive blackout work
(#178, cluster-only), the route's client closes (#177), the bench batch
(#176) and the fuzz suite's nine boundary fixes (#180). `cargo check
--workspace` is clean with the rename.

The bump from `3dc783d` takes the first live four-host session's observability
fixes (#172, #173): the app-agent unit drops a condition systemd evaluates
before `EnvironmentFile=`, the overlay's memory limiter is 128 MiB, vmauth's
example route table gains `/select/logsql/hits` and
`/api/v1/label/node_id/values`, and the disk rule computes `used/(used+free)`
because the collector no longer publishes `system.filesystem.utilization`. No
crate source changes: the binaries are the same code; the deploy assets are
what moved.

The bump from `6bde4f7` takes one deepmsg change, in the cluster client:
`fix: a redirect is answered by the leader it names` (#171). A connect names
every member's ingress endpoint and offers to the first publication that
connects; a follower answers with a redirect naming the leader. The client
now offers the request to that leader, and carries the leader's pending
`registrationId` across the redirect as the reference does — before this, a
connect that started on a follower could spend its whole `messageTimeout`
being redirected to itself (each round re-examined every member, the same
follower connected first, and the leader never saw a byte). That is the
three-node failover's intermittent `cluster connect timeout`; `fix-gateway`
also retries the connect now, but this is the cause.

No signature this repository calls changes; `cargo check --workspace` passes
unchanged. The pin's own test is
`async_connect::tests::a_redirect_is_answered_by_the_leader_it_names`, and the
behavioural divergence it records is a row in deepmsg's `docs/compat.md`.

The bump from `b4844ca` takes eight deepmsg changes, the first one that also
adds a crate: `deepmsg-log` is now in `[workspace.dependencies]` (nothing uses it
yet; the application-side events arrive in a later change). `cargo check
--workspace` passes unchanged. That bump's stamp covered six binaries instead of
four: the two exporters joined `scripts/deepmsg-deps.sh`. The four that were
already there no longer hash the same as at `b4844ca`, because the cluster error
rescue and the CnC/driver read side the exporters need change code underneath
them — not a command-line surface deepbook calls.

- `The vocabulary opens to applications` — `deepmsg-log` grows `Name`,
  `event_named` and `Config::from_env_with`, so an application can log with its
  own event enum instead of asking deepmsg to add members to its built-in
  vocabulary. The crate is a dependency from this bump on; the wiring into
  deepbook's processes is a later commit.
- `The cluster rescues the error log it is about to clear` — adopting an old
  cluster mark file now writes `<TYPE>-<epoch_ms>-error.log` before clearing the
  error buffer, which is what the errorlog exporter tails; member
  `cluster.error` events stop being silent. `crates/cluster/common`,
  `crates/cnc`, `crates/driver` change with it.
- `The observability pipeline, from the counters exporter to the alert drills` —
  the log facade, the two exporters and the collector configuration. The driver
  and CnC changes in the diff above are the read side those exporters need; no
  client or service signature moves.
- `The agent takes an application's metrics through an overlay` — deployment
  side only: `agent/otelcol-app.yaml`, `deepmsg-app-agent.service` and
  `DEEPMSG_APP_METRICS_ENDPOINT`. No crate source changes.
- `The plan is the whole answer, and --list stops there`, `A cluster benchmark
  that says what happened in each cell`, `The cloud batches run from this tree`
  and `Two tests stop waiting on a ten-second driver timeout` are the harness,
  its scripts and two test fixes.

The bump from `f5d66c4` takes three deepmsg changes, all in the cluster client
and the consensus module's log path; `cargo check --workspace` passes unchanged:

- `An abort gives back one fragment, not the whole poll` — a controlled poll's
  `Abort` used to rewind to the last `Commit`, so every fragment the caller had
  already accepted in that batch was read again. Under a full log publication
  this turned one refusal into a duplicate append per round.
- `A closed image is not read, and the controlled answers are not dropped` —
  the read loop now consults the image's closed state at the same three points
  the reference does, and a closed image answers a bounded controlled poll
  instead of `None`.
- `A closed image answers the snapshot it was closed with` — the image's five
  facts are taken once, at close, and the cluster log adapter reads through an
  `ImageView` rather than re-reading a moving image.

None of the three changes a signature this repository calls; they change when
the client stops reading. The binaries shipped from `DEEPBOOK_DEEPMSG_DIR` must
be built from this revision — `scripts/deepmsg-deps.sh check` is what says so.

The bump from `4bddeef` takes two deepmsg commits — the four-arm
single-member cluster benchmark and a documentation pass — and changes no
crate source, so the linked API is unchanged and the four process binaries
hash identically.

The cluster checks in `crates/spike` consume those crates and run deepmsg's
**production binaries** from `DEEPBOOK_DEEPMSG_DIR` (default `../deepmsg`). The
spike strips every `DEEPMSG_*` and `AERON_*` variable from its children: deepmsg
lets `DEEPMSG_DIR` beat a `-D` argument, so a parent that sets it to locate the
binaries must not leak it into the driver process.

The bump from `d8eb6cf` takes twelve deepmsg commits, all in the archive,
consensus-module and driver internals; no client or service API changed:

- `A member keeps the append position it recovered` and `The extend waits for
  the recording it extends` — recovery positions;
- `The ingress abort is not swallowed`, `A publication that has drained is not
  shared` — publication lifecycle;
- `A module stops before the containers it waits on`, `A closing module does
  not wait for its own container` — shutdown ordering;
- the port bands moving out of the ephemeral range — the reason the process
  tests no longer race a random listener.

It contains the single-node cluster (consensus module, service container,
client, `echo` / `basic-auction` businesses), which is all the spike needs.
The service API now has `Cluster::client()`, `Cluster::context()`,
`SnapshotWriter::client()` (read-only, for the snapshot callback) and the
vectored/claim offers. Two gaps remain: `on_role_change` is handed no `Cluster`
and so cannot publish from the business's own publication, and there is no
all-in-one `ClusteredMediaDriver` launcher — `deepmsg-cluster-node` attaches to
a driver and archive somebody else runs. See ADR 0001.

## Local binaries

The cluster e2e, `crates/spike` and `deploy/bench.sh` start deepmsg's binaries
as processes, so cargo's pinned *crates* do not make those binaries pinned. One
command builds and records them:

```bash
just deps          # scripts/deepmsg-deps.sh build
just deps-check    # scripts/deepmsg-deps.sh check
```

`deps` builds the seven binaries (`deepmsg-archiving-media-driver`,
`deepmsg-cluster-node`, `deepmsg-clustered-service-container`,
`deepmsg-cluster-tool`, `cnc-dump`, and the two observability exporters
`deepmsg-counters-exporter` / `deepmsg-errorlog-exporter`) in
`DEEPBOOK_DEEPMSG_DIR` at `DEEPMSG_PROFILE`
(`release` by default) and writes `target/<profile>/deepbook-deps.txt`: the
revision, the profile, the compiler and the SHA-256 of each binary. Three of
them are not started by deepbook's tests: the two exporters are the processes
the cluster deployment installs next to the agents, and `cnc-dump` is what
`run-cluster.sh counters` and a `restart`'s catch-up read the CnC with — a host
without it fails the counters command, and makes `restart <member> --keep`
wait out its five-minute catch-up loop against an empty position and then
report `commit-pos ?`. All three are in the stamp so that all four hosts can be
checked against the same revision. `check`
fails when the stamp is missing, names another revision, or a binary no longer
matches its hash — that is what makes a benchmark number reproducible rather
than "whatever was last built". `bench.sh` and `just engine-e2e` run it by
themselves; `DEEPBOOK_SKIP_DEPS_CHECK=1` measures an unpinned stack on purpose.

The checkout itself must be at the pin. When it is a branch of your own, build
the pin in a worktree instead — the script prints the two commands:

```bash
git -C ~/data/trader/deepmsg worktree add --detach ~/data/trader/deepmsg-pin f5d66c4
DEEPBOOK_DEEPMSG_DIR=~/data/trader/deepmsg-pin just deps
```

CI uses the same script (`scripts/deepmsg-deps.sh build` and `check`) in the
`cluster-e2e` workflow.

## Cargo.toml shape

```toml
[workspace.dependencies]
deepmsg-client          = { git = "https://github.com/deepmsg/deepmsg", rev = "<sha>" }
deepmsg-cluster-client  = { git = "https://github.com/deepmsg/deepmsg", rev = "<sha>" }
deepmsg-cluster-service = { git = "https://github.com/deepmsg/deepmsg", rev = "<sha>" }
```

## Local co-development

When editing deepmsg and deepbook together, point Cargo at the local checkout
with `[patch]` in the **root** `Cargo.toml`:

```toml
[patch."https://github.com/deepmsg/deepmsg"]
deepmsg-client          = { path = "../deepmsg/crates/client" }
deepmsg-cluster-client  = { path = "../deepmsg/crates/cluster/client" }
deepmsg-cluster-service = { path = "../deepmsg/crates/cluster/service" }
```

Do not commit the patch. It is a local-development convenience; CI and release
builds use the pinned rev.
