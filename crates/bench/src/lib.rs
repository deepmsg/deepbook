//! Open-loop FIX and DeepOUCH clients and the latency harness.
//!
//! `client` is the FIX path (M5); `ouch` is the DeepOUCH path (ADR 0012).
//! Both time an order from the moment it is handed to the socket buffer to
//! the first report decoded for it, and both schedule sends against absolute
//! deadlines so a client that cannot keep up shows the queueing as lateness
//! rather than silently lowering the offered rate.
#![forbid(unsafe_code)]

pub mod client;
mod idle;
pub mod obs;
pub mod ouch;
pub mod pacer;
pub mod report;
pub mod seats;

pub use client::{BenchConfig, ClientError, run};
pub use ouch::{OuchBenchConfig, OuchError, OuchReport, SeatTarget, Workload};
pub use report::Report;
