//! The deepbook engine's cluster service container.
//!
//! The counterpart of `deepmsg-clustered-service-container`, with
//! [`EngineService`] in place of the stock registry. It reads the usual
//! `aeron.cluster.*` properties and the engine and risk settings:
//!
//! | Property | Default |
//! |---|---|
//! | `deepbook.engine.symbol` | 1 |
//! | `deepbook.engine.max-orders` | 65536 |
//! | `deepbook.engine.recent-window` | 100000 |
//! | `deepbook.risk.max-order-qty` | unlimited |
//! | `deepbook.risk.max-notional` | unlimited |
//! | `deepbook.risk.price-band-ticks` | off |
//! | `deepbook.risk.fat-finger-ticks` | off |
//! | `deepbook.risk.reference-price` | off |
//! | `deepbook.risk.max-open-orders` | unlimited |
//! | `deepbook.risk.self-trade` | `none` |
//! | `deepbook.metrics.bind` | `127.0.0.1:26100` (`off` serves nothing) |
//! | `deepbook.seats` | off (legacy single peer) |
//!
//! With `deepbook.seats` the file must parse as `seats.toml` and
//! `deepbook.risk.max-open-orders` must be at most 4096.
//!
//! Every `deepbook.*` value is parsed strictly: a malformed limit stops the
//! container instead of silently falling back to "unlimited". The limits are
//! deployment configuration, not cluster state (ADR 0005), so every node must
//! start with the same values and changing one restarts the whole cluster.
//! The price band and the fat-finger check apply once the book has a last
//! trade, or from `deepbook.risk.reference-price` when one is set.
//!
//! Market data is published on the same driver by default
//! (`deepbook.marketdata.enabled=true`). The channels default to IPC and the
//! stream ids to 2001/2002; the admin process subscribes to the same names.
//!
//! The media driver and the archive are separate processes in the same
//! `aeron.dir`.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::{Duration, Instant};

use deepbook_engine_cluster::config::{engine_config, property, seat_registry};
use deepbook_engine_cluster::metrics as engine_metrics;
use deepbook_engine_cluster::obs::{self, COMPONENTS, Engine as EngineComponent};
use deepbook_engine_cluster::{EngineService, MarketDataConfig};
use deepbook_engine_core::{RiskConfig, SelfTradePrevention};
use deepbook_marketdata::{DeepmsgConfig, DeepmsgRecoveryResponder};
use deepbook_types::{Price, Qty};
use deepmsg_cluster_common::config::Properties;
use deepmsg_cluster_service::{ClusteredServiceAgent, ServiceContainerConfig};
use deepmsg_driver::idle::Strategy;
use deepmsg_driver::sys;
use deepmsg_log::Guard;

const NAME: &str = "engine-container";

/// How often the cumulative `engine.stats` line is written. The dashboard's
/// rates need something finer than a snapshot, and per-order events would put
/// the whole order flow into the log store; five seconds is the compromise.
const STATS_INTERVAL: Duration = Duration::from_secs(5);

const USAGE: &str = "\
Usage: engine-container [options] [properties file ...]

  -Dname=value   set one cluster or driver property (a file overrides it)
  -h, --help     print this message

The engine settings are deepbook.engine.symbol, deepbook.engine.max-orders and
deepbook.engine.recent-window. deepbook.apply.cpu, deepbook.metrics.cpu and
deepbook.marketdata.recovery.cpu pin those threads (unset keeps the process
mask); a bad CPU stops the container, and the launcher must give the process a
CPU set with the spare cores in it. deepbook.egress.batch offers a seat's ready
events as one frame (the gateway must be the matching build). The pre-trade
limits are deepbook.risk.max-order-qty, deepbook.risk.max-notional,
deepbook.risk.price-band-ticks, deepbook.risk.fat-finger-ticks,
deepbook.risk.reference-price, deepbook.risk.max-open-orders and
deepbook.risk.self-trade (none, cancel-resting or reject-taker). deepbook.seats names the shared seat registry; with it,
max-open-orders must be at most 4096. A malformed value is refused at startup. The media driver and
the archive are separate processes in the same -Daeron.dir.";

fn main() -> ExitCode {
    // Off unless DEEPMSG_LOG_DIR is set. A bad configuration stops the
    // container rather than quietly writing no lines (the launcher fixes it).
    // The pinner lets DEEPMSG_LOG_CPU move the log writer off the apply core.
    let _log = match Guard::from_env_with(
        EngineComponent,
        &COMPONENTS,
        Some(sys::set_current_thread_affinity),
    ) {
        Ok(guard) => guard,
        Err(error) => {
            eprintln!("{NAME}: the log configuration is refused: {error}");
            return ExitCode::FAILURE;
        }
    };
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{NAME}: {message}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<(), String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "-h" || arg == "--help") {
        println!("{USAGE}");
        return Ok(());
    }

    let mut properties = Properties::new();
    properties
        .apply_args(args.iter().filter(|arg| arg.starts_with("-D")).cloned())
        .map_err(|error| error.to_string())?;
    for arg in &args {
        if arg.starts_with("-D") {
            continue;
        }
        if arg.starts_with('-') {
            return Err(format!("unknown option '{arg}'\n\n{USAGE}"));
        }
        properties
            .load_file(Path::new(arg))
            .map_err(|error| error.to_string())?;
    }

    let config = ServiceContainerConfig::from_properties(&properties).map_err(|error| {
        format!(
            "the configuration is refused: {error} \
             (see `aeron.cluster.*` in deepmsg's `docs/compat.md`)"
        )
    })?;
    let apply_cpu = property_cpu(&properties, "deepbook.apply.cpu")?;
    let metrics_cpu = property_cpu(&properties, "deepbook.metrics.cpu")?;
    let recovery_cpu = property_cpu(&properties, "deepbook.marketdata.recovery.cpu")?;
    let engine_config = engine_config(&properties)?;
    println!("{NAME}: {}", describe_risk(&engine_config.risk));
    let seats = seat_registry(&properties)?;
    let service = if property(&properties, "deepbook.marketdata.enabled", true)? {
        // deepmsg's own `ServiceContainerConfig` still calls it `aeron_dir`;
        // the name is the dependency's, not this tree's.
        let driver_dir = config.aeron_dir.clone();
        let deepmsg = market_data_config(&properties, &driver_dir)?;
        let market = MarketDataConfig {
            deepmsg: deepmsg.clone(),
            recent_capacity: property(&properties, "deepbook.marketdata.recent-capacity", 10_000)?,
        };
        let service = EngineService::with_market_data(engine_config, market)
            .map_err(|error| error.to_string())?;
        // Recovery requests must be answered even when no command is arriving,
        // so a dashboard that starts on an idle cluster still gets a snapshot.
        // The responder owns the recovery channels; the service's publisher
        // only publishes incrementals.
        if let Some(cell) = service.market_snapshot_handle() {
            spawn_pinned("deepbook-md-recovery", recovery_cpu, move || {
                let mut responder = match DeepmsgRecoveryResponder::connect(&deepmsg) {
                    Ok(responder) => responder,
                    Err(error) => {
                        eprintln!("engine: market data recovery: {error}");
                        return;
                    }
                };
                loop {
                    let snapshot = match cell.lock() {
                        Ok(snapshot) => snapshot.clone(),
                        Err(_) => break,
                    };
                    if let Err(error) = responder.poll_snapshot(&snapshot) {
                        eprintln!("engine: market data recovery: {error}");
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            })?;
        }
        service
    } else {
        EngineService::new(engine_config)
    };
    let service = match seats {
        Some(registry) => service
            .with_seats(registry)
            .map_err(|error| error.to_string())?,
        None => service,
    };
    let service = service.with_egress_batch(property(&properties, "deepbook.egress.batch", false)?);

    sys::set_current_thread_name("deepbook-engine")
        .map_err(|error| format!("the thread cannot be named: {error}"))?;
    let metrics = service.metrics_handle();
    let metrics_bind = property_string(&properties, "deepbook.metrics.bind", "127.0.0.1:26100");
    if !metrics_bind.is_empty() && metrics_bind != "off" {
        let bind: SocketAddr = metrics_bind
            .parse()
            .map_err(|_| format!("deepbook.metrics.bind={metrics_bind} is not IP:port"))?;
        let page = Arc::clone(&metrics);
        deepbook_http::serve_metrics_with(
            bind,
            move || engine_metrics::prometheus(&page),
            move || match metrics_cpu {
                Some(cpu) => sys::set_current_thread_affinity(cpu),
                None => Ok(()),
            },
        )
        .map_err(|error| format!("cannot serve metrics on {bind}: {error}"))?;
        println!("{NAME}: metrics on {bind}");
    }
    let mut idle = Strategy::by_agrona_name(&config.idle_strategy).ok_or_else(|| {
        format!(
            "aeron.cluster.idle.strategy={} names no strategy this build has",
            config.idle_strategy
        )
    })?;

    let mut agent = ClusteredServiceAgent::launch(config, service).map_err(|e| e.to_string())?;
    // After the launch: a thread the agent spawns inherits its creator's mask,
    // so pinning the apply thread first would pin the log writer with it. The
    // launcher must give this process a CPU set that contains the spare cores
    // (a single-core `taskset` still confines every thread).
    if let Some(cpu) = apply_cpu {
        sys::set_current_thread_affinity(cpu)
            .map_err(|error| format!("deepbook.apply.cpu={cpu}: {error}"))?;
    }
    if let Err(error) = sys::install_stop_handler() {
        let _ = agent.close();
        return Err(format!("could not install the signal handler: {error}"));
    }

    println!("STARTED service=deepbook-engine");
    let mut last_stats = Instant::now();
    while sys::stop_signal().is_none() {
        match agent.do_work() {
            Ok(work) => {
                idle.idle(work);
                if last_stats.elapsed() >= STATS_INTERVAL {
                    obs::stats(&metrics);
                    last_stats = Instant::now();
                }
            }
            Err(error) if error.is_termination() => {
                return agent.close().map_err(|error| error.to_string());
            }
            Err(error) => {
                let close = agent.close();
                return Err(match close {
                    Ok(()) => error.to_string(),
                    Err(close_error) => format!("{error}; closing also failed: {close_error}"),
                });
            }
        }
    }
    agent.close().map_err(|error| error.to_string())
}

/// One line describing the effective limits, printed at startup.
fn describe_risk(risk: &RiskConfig) -> String {
    format!(
        "risk max-qty={} max-notional={} price-band={} fat-finger={} reference-price={} \
         max-open-orders={} self-trade={}",
        limit(risk.max_order_qty == Qty::MAX, risk.max_order_qty),
        limit(risk.max_notional == i128::MAX, risk.max_notional),
        ticks(risk.price_band_ticks),
        ticks(risk.fat_finger_ticks),
        ticks(risk.reference_price),
        limit(
            risk.max_open_orders_per_account == usize::MAX,
            risk.max_open_orders_per_account
        ),
        self_trade_name(risk.self_trade),
    )
}

fn limit<T: std::fmt::Display>(unlimited: bool, value: T) -> String {
    if unlimited {
        "unlimited".to_owned()
    } else {
        value.to_string()
    }
}

fn ticks(value: Option<Price>) -> String {
    value.map_or_else(|| "off".to_owned(), |ticks| ticks.to_string())
}

const fn self_trade_name(value: SelfTradePrevention) -> &'static str {
    match value {
        SelfTradePrevention::None => "none",
        SelfTradePrevention::CancelResting => "cancel-resting",
        SelfTradePrevention::RejectTaker => "reject-taker",
    }
}

/// A CPU number from a property: absent, empty and `none` mean "no pin".
fn property_cpu(properties: &Properties, name: &str) -> Result<Option<i32>, String> {
    let Some(value) = properties.get(name) else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("none") {
        return Ok(None);
    }
    let cpu: i32 = value
        .parse()
        .map_err(|_| format!("{name}={value} is not a CPU number"))?;
    if cpu < 0 {
        return Err(format!("{name}={value} is negative"));
    }
    Ok(Some(cpu))
}

/// Start a thread and wait until it has pinned itself (when it was asked to).
///
/// A bad CPU fails the container at startup instead of leaving the thread
/// silently on the apply core.
fn spawn_pinned<F>(
    name: &str,
    cpu: Option<i32>,
    body: F,
) -> Result<std::thread::JoinHandle<()>, String>
where
    F: FnOnce() + Send + 'static,
{
    let (ready, started) = std::sync::mpsc::sync_channel(1);
    let handle = std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(move || {
            let pinned = match cpu {
                Some(cpu) => sys::set_current_thread_affinity(cpu)
                    .map_err(|error| format!("deepbook CPU {cpu}: {error}")),
                None => Ok(()),
            };
            let _ = ready.send(pinned);
            body();
        })
        .map_err(|error| format!("cannot start {name}: {error}"))?;
    match started.recv() {
        Ok(Ok(())) => Ok(handle),
        Ok(Err(error)) => Err(format!("{name}: {error}")),
        Err(_) => Err(format!("{name} stopped before it started")),
    }
}

fn property_string(properties: &Properties, name: &str, default: &str) -> String {
    properties.get(name).unwrap_or(default).to_owned()
}

fn market_data_config(properties: &Properties, driver_dir: &Path) -> Result<DeepmsgConfig, String> {
    let incremental = property_string(
        properties,
        "deepbook.marketdata.incremental.channel",
        "aeron:ipc",
    );
    let incremental_subscription = property_string(
        properties,
        "deepbook.marketdata.incremental.subscription.channel",
        &incremental,
    );
    let request = property_string(
        properties,
        "deepbook.marketdata.recovery.request.channel",
        "aeron:ipc",
    );
    let request_subscription = property_string(
        properties,
        "deepbook.marketdata.recovery.request.subscription.channel",
        &request,
    );
    let response = property_string(
        properties,
        "deepbook.marketdata.recovery.response.channel",
        "aeron:ipc",
    );
    let response_subscription = property_string(
        properties,
        "deepbook.marketdata.recovery.response.subscription.channel",
        &response,
    );
    let driver_dir = properties
        .get("deepbook.marketdata.driver.dir")
        .map_or_else(|| driver_dir.to_path_buf(), PathBuf::from);
    let mut config = DeepmsgConfig::new(
        driver_dir,
        incremental,
        incremental_subscription,
        request,
        request_subscription,
        response,
        response_subscription,
    );
    config.incremental_stream_id = property(
        properties,
        "deepbook.marketdata.incremental.stream.id",
        config.incremental_stream_id,
    )?;
    config.recovery_stream_id = property(
        properties,
        "deepbook.marketdata.recovery.stream.id",
        config.recovery_stream_id,
    )?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use deepbook_engine_cluster::config::parse_self_trade;

    fn properties(pairs: &[(&str, &str)]) -> Properties {
        let mut properties = Properties::new();
        let args: Vec<String> = pairs
            .iter()
            .map(|(name, value)| format!("-D{name}={value}"))
            .collect();
        properties.apply_args(args).expect("applied");
        properties
    }

    #[test]
    fn absent_settings_leave_risk_disabled() {
        let config = engine_config(&properties(&[])).expect("parsed");
        assert_eq!(1, config.symbol);
        assert_eq!(65_536, config.max_orders);
        assert_eq!(100_000, config.recent_order_window);
        assert_eq!(Qty::MAX, config.risk.max_order_qty);
        assert_eq!(i128::MAX, config.risk.max_notional);
        assert_eq!(None, config.risk.price_band_ticks);
        assert_eq!(None, config.risk.fat_finger_ticks);
        assert_eq!(None, config.risk.reference_price);
        assert_eq!(usize::MAX, config.risk.max_open_orders_per_account);
        assert_eq!(SelfTradePrevention::None, config.risk.self_trade);
    }

    #[test]
    fn every_risk_setting_is_read() {
        let config = engine_config(&properties(&[
            ("deepbook.engine.symbol", "3"),
            ("deepbook.engine.max-orders", "128"),
            ("deepbook.engine.recent-window", "256"),
            ("deepbook.risk.max-order-qty", "500"),
            ("deepbook.risk.max-notional", "1000000"),
            ("deepbook.risk.price-band-ticks", "25"),
            ("deepbook.risk.fat-finger-ticks", "100"),
            ("deepbook.risk.reference-price", "10025"),
            ("deepbook.risk.max-open-orders", "10"),
            ("deepbook.risk.self-trade", "cancel-resting"),
        ]))
        .expect("parsed");
        assert_eq!(3, config.symbol);
        assert_eq!(128, config.max_orders);
        assert_eq!(256, config.recent_order_window);
        assert_eq!(500, config.risk.max_order_qty);
        assert_eq!(1_000_000, config.risk.max_notional);
        assert_eq!(Some(25), config.risk.price_band_ticks);
        assert_eq!(Some(100), config.risk.fat_finger_ticks);
        assert_eq!(Some(10_025), config.risk.reference_price);
        assert_eq!(10, config.risk.max_open_orders_per_account);
        assert_eq!(SelfTradePrevention::CancelResting, config.risk.self_trade);
    }

    #[test]
    fn the_self_trade_policies_all_parse() {
        assert_eq!(
            SelfTradePrevention::None,
            parse_self_trade("none").expect("parsed")
        );
        assert_eq!(
            SelfTradePrevention::RejectTaker,
            parse_self_trade("Reject-Taker").expect("parsed")
        );
        assert!(parse_self_trade("sometimes").is_err());
    }

    #[test]
    fn a_malformed_value_is_refused() {
        let error = engine_config(&properties(&[("deepbook.risk.max-order-qty", "ten")]))
            .expect_err("refused");
        assert!(error.contains("deepbook.risk.max-order-qty=ten"), "{error}");

        let error = engine_config(&properties(&[("deepbook.engine.max-orders", "lots")]))
            .expect_err("refused");
        assert!(error.contains("deepbook.engine.max-orders=lots"), "{error}");
    }

    #[test]
    fn a_limit_that_would_halt_trading_is_refused() {
        for (name, value) in [
            ("deepbook.risk.max-order-qty", "0"),
            ("deepbook.risk.max-order-qty", "-5"),
            ("deepbook.risk.max-notional", "0"),
            ("deepbook.risk.max-notional", "-1"),
            ("deepbook.risk.price-band-ticks", "-1"),
            ("deepbook.risk.fat-finger-ticks", "-1"),
            ("deepbook.risk.reference-price", "0"),
            ("deepbook.risk.reference-price", "-100"),
        ] {
            let result = engine_config(&properties(&[(name, value)]));
            assert!(result.is_err(), "{name}={value} was accepted");
        }
    }

    #[test]
    fn the_summary_says_what_is_off() {
        let summary = describe_risk(&RiskConfig::disabled());
        assert!(summary.contains("max-qty=unlimited"), "{summary}");
        assert!(summary.contains("price-band=off"), "{summary}");
        assert!(summary.contains("self-trade=none"), "{summary}");

        let risk = RiskConfig {
            max_order_qty: 500,
            max_notional: 1_000_000,
            price_band_ticks: Some(25),
            fat_finger_ticks: None,
            reference_price: Some(10_025),
            max_open_orders_per_account: 10,
            self_trade: SelfTradePrevention::RejectTaker,
        };
        let summary = describe_risk(&risk);
        assert!(summary.contains("max-qty=500"), "{summary}");
        assert!(summary.contains("price-band=25"), "{summary}");
        assert!(summary.contains("reference-price=10025"), "{summary}");
        assert!(summary.contains("max-open-orders=10"), "{summary}");
        assert!(summary.contains("self-trade=reject-taker"), "{summary}");
    }
}
