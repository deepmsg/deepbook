default:
    @just --list

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

clippy:
    cargo clippy --workspace --all-targets -- -D warnings

test:
    cargo test --workspace

check: fmt-check clippy test

# Build the seven deepmsg binaries the process tests and the cluster
# deployment start, from the revision Cargo.toml pins, and stamp them
# (scripts/deepmsg-deps.sh).
deps:
    ./scripts/deepmsg-deps.sh build

# The deepbook dashboard's and alert rules' own config check: every metric
# they name is one the deployment publishes, the provider names the deepbook
# folder, the node variable reads the hosts that run the engine and the
# gateway, and every rule has a condition, a severity and an anchor in the
# runbook.
check-observability:
    python3 deploy/observability/check.py

# Fail unless those binaries are the pinned revision. bench.sh and engine-e2e
# run it themselves.
deps-check:
    ./scripts/deepmsg-deps.sh check

fix-conformance:
    ./tests/fix_conformance/run.sh

marketdata-loss:
    DEEPBOOK_DEEPMSG_DIR=../deepmsg cargo test -p deepbook-marketdata --test deepmsg_loss -- --nocapture

# M4c: driver + module + engine-container + fix-gateway, a snapshot, kill -9
# of the engine's host, recovery, and a continuation fill. Opt-in: it starts
# real processes and needs the deepmsg binaries.
engine-e2e: deps-check
    cargo build -p deepbook-engine-cluster --bin engine-container
    cargo test -p deepbook-gateway --test cluster_e2e -- --ignored --nocapture

# P1-3: three members, each running engine-container, with fix-gateway as the
# client; the leader's three processes are killed mid-session and the check
# drives FIX orders through the recovered session.
three-node:
    cargo build -p deepbook-engine-cluster --bin engine-container -p deepbook-gateway --bin fix-gateway
    cargo run -p deepbook-spike --bin cluster-spike -- failover

# M5: one member + engine-container + fix-gateway, measured by fix-bench.
# `just bench --rate 20000 --samples 50000` forwards the script's options.
bench *args:
    ./deploy/bench.sh {{args}}

# M5 backend comparison: epoll, uring, uring, epoll (ABBA).
compare:
    ./deploy/bench.sh --compare --rate 5000 --samples 20000 --warmup 2000

# M5 dashboard: stack + admin + WebSocket UI, then keep serving.
demo:
    ./deploy/bench.sh --admin --serve --rate 2000 --samples 5000 --warmup 500

# Grafana + Prometheus for the admin's /metrics (see deploy/docker-compose.monitoring.yml).
monitoring:
    docker compose -f deploy/docker-compose.monitoring.yml up -d

# Regenerate the engine snapshot SBE codec (ADR 0005). Needs a JDK.
gen-snapshot:
    ./scripts/gen-snapshot-sbe.sh

# M8: create the QuestDB tables (needs a running QuestDB on :9000).
questdb-schema:
    curl -G http://localhost:9000/exec --data-urlencode "query=$(cat deploy/questdb/schema.sql)"

# M8: replay a recorded cluster log into QuestDB. Without --questdb=... this is
# a dry run that encodes every row and sends nothing.
questdb-replay *args:
    cargo run -p deepbook-questdb-sink --bin questdb-sink -- {{args}}

# M8: create the tables, replay an archive, print the TCA answers.
questdb-demo *args:
    ./deploy/questdb/demo.sh {{args}}

# M8: kill the sink mid-projection and check the tables end bit-exact.
questdb-chaos *args:
    ./deploy/questdb/chaos.sh {{args}}

# --- cloud-bench: the five-host M8/capacity campaign (deploy/cloud-bench) ---
# Results live under benchmarks/2026-12-m8-cloud/records/<run-id>.
cloud-bench-preflight:
    ./deploy/cloud-bench/preflight.sh

cloud-bench-p1:
    ./deploy/cloud-bench/campaign.sh p1

cloud-bench-suite1:
    ./deploy/cloud-bench/campaign.sh suite1

cloud-bench-suite2:
    ./deploy/cloud-bench/campaign.sh suite2

cloud-bench-suite3:
    ./deploy/cloud-bench/campaign.sh suite3

cloud-bench-suite4:
    ./deploy/cloud-bench/campaign.sh suite4

cloud-bench-suite5:
    ./deploy/cloud-bench/campaign.sh suite5

cloud-bench-all:
    ./deploy/cloud-bench/campaign.sh all

cloud-bench-package *args:
    ./scripts/cloud-package.sh {{args}}

cloud-bench-upload *args:
    ./scripts/cloud-upload.sh {{args}}

cloud-bench-check RUN_DIR:
    ./deploy/cloud-bench/artifacts.sh check --run-dir {{RUN_DIR}}
