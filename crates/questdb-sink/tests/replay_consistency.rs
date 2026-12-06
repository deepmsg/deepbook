//! M8: a replay is deterministic, and the checkpoint suppresses a re-projection.
//!
//! This test consumes a **retained** cluster run: the archive driver must be
//! serving its recordings, and the run directory must hold `cluster/` and
//! `aeron-0/`. Produce one with the cluster e2e:
//!
//! ```text
//! DEEPBOOK_DEEPMSG_DIR=<deepmsg pinned to Cargo.toml> E2E_KEEP=1 \
//!   E2E_RUN_DIR=/tmp/m8-e2e E2E_BASE_PORT=32000 \
//!   cargo test -p deepbook-gateway --test cluster_e2e \
//!     a_recovered_engine_continues_the_book -- --ignored --nocapture
//! ```
//!
//! then restart the archive driver on the retained directory (it does not
//! delete the recordings), and run:
//!
//! ```text
//! DEEPBOOK_M8_RUN_DIR=/tmp/m8-e2e DEEPBOOK_M8_TO=1099511627776 \
//!   cargo test -p deepbook-questdb-sink --test replay_consistency -- --ignored
//! ```
//!
//! `DEEPBOOK_M8_TO` is the operator's commit bound for a single-member run
//! whose commit record the archive cannot see; the replay itself ends at the
//! recording's stop.

use std::path::{Path, PathBuf};

use deepbook_questdb_sink::config;
use deepbook_questdb_sink::sink;

fn run_dir() -> Option<PathBuf> {
    match std::env::var_os("DEEPBOOK_M8_RUN_DIR") {
        Some(dir) => Some(PathBuf::from(dir)),
        None => {
            eprintln!("SKIPPED: DEEPBOOK_M8_RUN_DIR is not set");
            None
        }
    }
}

fn bound() -> Option<String> {
    match std::env::var("DEEPBOOK_M8_TO") {
        Ok(to) => Some(to),
        Err(_) => {
            eprintln!("SKIPPED: DEEPBOOK_M8_TO is not set");
            None
        }
    }
}

fn config(run_dir: &Path, to: &str, checkpoint: Option<&Path>) -> config::SinkConfig {
    let mut args = vec![
        "--cluster-dir".to_owned(),
        run_dir.join("cluster").display().to_string(),
        "--aeron-dir".to_owned(),
        run_dir.join("aeron-0").display().to_string(),
        "--to".to_owned(),
        to.to_owned(),
        // The cluster e2e's container settings (cluster_e2e.rs:359-362); the
        // sink's engine must be the same engine or a BookFull reject can
        // differ.
        "-Ddeepbook.engine.symbol=1".to_owned(),
        "-Ddeepbook.engine.max-orders=1048576".to_owned(),
        "-Ddeepbook.engine.recent-window=1000000".to_owned(),
    ];
    if let Some(checkpoint) = checkpoint {
        args.push("--checkpoint".to_owned());
        args.push(checkpoint.display().to_string());
    }
    config::parse(args).expect("the sink configuration")
}

#[test]
#[ignore = "needs a retained cluster run and a live archive driver"]
fn a_replay_is_deterministic_and_the_checkpoint_suppresses_it() {
    let Some(run_dir) = run_dir() else { return };
    let Some(to) = bound() else { return };
    let checkpoint =
        std::env::temp_dir().join(format!("deepbook-m8-{}.checkpoint", std::process::id()));
    let _ = std::fs::remove_file(&checkpoint);

    let first = sink::run(config(&run_dir, &to, Some(&checkpoint))).expect("first run");
    assert!(first.messages > 0, "the retained log has no messages");
    assert!(first.rows > 0, "the retained log projected no rows");
    // The cluster e2e makes exactly two trades: 40 of the resting 100, then
    // the remaining 60 after the recovery.
    assert_eq!(2, first.fills, "the replay saw the e2e's two fills");

    let second = sink::run(config(&run_dir, &to, Some(&checkpoint))).expect("second run");
    assert_eq!(
        first.messages, second.messages,
        "the replay is deterministic"
    );
    assert_eq!(first.events, second.events, "the replay is deterministic");
    assert_eq!(second.rows, 0, "the checkpoint suppressed the second run");
    assert_eq!(first.log_pos, second.log_pos);
    assert_eq!(first.md_seq, second.md_seq);

    let third = sink::run(config(&run_dir, &to, None)).expect("third run");
    assert_eq!(first.rows, third.rows, "a fresh run writes the same rows");
    assert_eq!(first.log_pos, third.log_pos);
    assert_eq!(first.md_seq, third.md_seq);

    let _ = std::fs::remove_file(&checkpoint);
}

#[test]
#[ignore = "needs a retained cluster run and a live archive driver"]
fn the_replayed_engine_matches_the_container_snapshot() {
    let Some(run_dir) = run_dir() else { return };
    // The configuration only has to be valid; the position for the replay is
    // the snapshot's own log position, read below.
    let lookup = config(&run_dir, "1", None);
    let Some((bytes, position)) = sink::load_snapshot(&lookup).expect("the snapshot recording")
    else {
        eprintln!("SKIPPED: the run has no service snapshot");
        return;
    };
    let restored = deepbook_engine_cluster::EngineService::from_snapshot_with_market(
        lookup.engine,
        &bytes,
        lookup.recent_capacity,
    )
    .expect("the container snapshot restores");

    let to = position.to_string();
    let stats = sink::run(config(&run_dir, &to, None)).expect("replay to the snapshot");

    // The e2e container runs with `deepbook.marketdata.enabled=false`, so its
    // snapshot carries no `md_seq` and the restored mirror starts at 0. The
    // book hash is the engine-parity assertion; the sequence is only
    // comparable when the container was mirroring market data.
    assert_eq!(
        restored.book_hash(),
        stats.book_hash,
        "a replay to the snapshot position reproduces the container's engine"
    );
}
