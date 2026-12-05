//! M8: the QuestDB sink.
//!
//! A replay mirror of the cluster: it reads the recorded consensus log, runs
//! the same deterministic state machine (`deepbook-engine-cluster`) over the
//! same committed frames, and projects the engine's events to QuestDB. It
//! never touches the matching hot path; a frozen or absent QuestDB only stops
//! the projection.
#![forbid(unsafe_code)]

pub mod archive;
pub mod batcher;
pub mod checkpoint;
pub mod cnc;
pub mod config;
pub mod mapper;
pub mod recording_log;
pub mod replay;
pub mod sink;
