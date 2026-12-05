//! The cluster's committed log position, from the local CnC counters.
//!
//! A live term's `recording.log` entry is `-1` until the term ends, so it
//! cannot bound a live replay. The consensus module publishes its commit
//! position as a CnC counter (`CLUSTER_COMMIT_POSITION_TYPE_ID`), which is
//! both live and readable after the process that wrote it has gone — the
//! counter lives in the driver's memory-mapped file.
//!
//! The file is opened read-only. A counter that is gone or was never there
//! answers `None`, and the caller falls back to the snapshot.

use std::path::Path;

use deepmsg_cluster_common::counters::CLUSTER_COMMIT_POSITION_TYPE_ID;
use deepmsg_cnc::file::CncFile;

/// The commit position of `cluster_id` in the CnC file under `aeron_dir`.
///
/// The counter's label is `Cluster commit-pos:{clusterId}`; the label is used
/// rather than position because a CnC file can outlive the cluster it
/// described, and a second cluster in the same file must not be mistaken for
/// the first.
///
/// # Panics
///
/// Never: a file that cannot be read, a counter that is absent and a value
/// that is not positive all answer `None`.
#[must_use]
pub fn commit_position(aeron_dir: &Path, cluster_id: u32) -> Option<i64> {
    let file = CncFile::try_open(aeron_dir).ok()?;
    let counters = file.counters()?;
    let suffix = format!(":{cluster_id}");
    let mut matching = None;
    let mut fallback = None;
    counters.for_each(|counter| {
        if counter.type_id != CLUSTER_COMMIT_POSITION_TYPE_ID {
            return;
        }
        if fallback.is_none() {
            fallback = Some(counter.value);
        }
        if counter.label.ends_with(&suffix) {
            matching = Some(counter.value);
        }
    });
    matching.or(fallback).filter(|position| *position > 0)
}
