//! The deployment's engine settings, parsed from `deepbook.*` properties.
//!
//! Both the container and the M8 sink build their engine from this module, so
//! the two run the same configuration. A sink whose risk limits or slab
//! capacity differ from the cluster's would apply a different command sequence
//! and diverge silently.

use deepbook_engine_core::{
    DEFAULT_MIGRATE_BUCKETS, EngineConfig, MAX_MIGRATE_BUCKETS, RiskConfig, SelfTradePrevention,
};
use deepmsg_cluster_common::config::Properties;

use crate::seats::SeatRegistry;

/// `deepbook.engine.*` and `deepbook.risk.*`, as the container reads them.
///
/// # Errors
///
/// A malformed value, or a limit that would halt trading by accident.
pub fn engine_config(properties: &Properties) -> Result<EngineConfig, String> {
    let migrate_buckets: usize = property(
        properties,
        "deepbook.engine.migrate-buckets",
        DEFAULT_MIGRATE_BUCKETS,
    )?;
    if !(1..=MAX_MIGRATE_BUCKETS).contains(&migrate_buckets) {
        return Err(format!(
            "deepbook.engine.migrate-buckets={migrate_buckets} must be 1..={MAX_MIGRATE_BUCKETS}"
        ));
    }
    Ok(EngineConfig {
        symbol: property(properties, "deepbook.engine.symbol", 1)?,
        max_orders: property(properties, "deepbook.engine.max-orders", 65_536)?,
        recent_order_window: property(properties, "deepbook.engine.recent-window", 100_000)?,
        migrate_buckets,
        risk: risk_config(properties)?,
    })
}

/// `deepbook.risk.*`.
///
/// # Errors
///
/// A malformed value, or a limit that would reject every order.
pub fn risk_config(properties: &Properties) -> Result<RiskConfig, String> {
    let defaults = RiskConfig::disabled();
    let config = RiskConfig {
        max_order_qty: property(
            properties,
            "deepbook.risk.max-order-qty",
            defaults.max_order_qty,
        )?,
        max_notional: property(
            properties,
            "deepbook.risk.max-notional",
            defaults.max_notional,
        )?,
        price_band_ticks: optional(properties, "deepbook.risk.price-band-ticks")?,
        fat_finger_ticks: optional(properties, "deepbook.risk.fat-finger-ticks")?,
        reference_price: optional(properties, "deepbook.risk.reference-price")?,
        max_open_orders_per_account: property(
            properties,
            "deepbook.risk.max-open-orders",
            defaults.max_open_orders_per_account,
        )?,
        self_trade: match properties.get("deepbook.risk.self-trade") {
            None => SelfTradePrevention::None,
            Some(value) => parse_self_trade(value)?,
        },
    };
    // A limit that is valid but would reject every order is almost always a
    // typo; the kill switch is the deliberate way to stop the market.
    if config.max_order_qty <= 0 {
        return Err("deepbook.risk.max-order-qty must be positive".to_owned());
    }
    if config.max_notional <= 0 {
        return Err("deepbook.risk.max-notional must be positive".to_owned());
    }
    if config.price_band_ticks.is_some_and(|band| band < 0) {
        return Err("deepbook.risk.price-band-ticks must not be negative".to_owned());
    }
    if config.fat_finger_ticks.is_some_and(|ticks| ticks < 0) {
        return Err("deepbook.risk.fat-finger-ticks must not be negative".to_owned());
    }
    if config.reference_price.is_some_and(|price| price <= 0) {
        return Err("deepbook.risk.reference-price must be positive".to_owned());
    }
    Ok(config)
}

/// The seat registry named by `deepbook.seats`, when there is one.
///
/// # Errors
///
/// The file cannot be read, or it does not parse as `seats.toml`.
pub fn seat_registry(properties: &Properties) -> Result<Option<SeatRegistry>, String> {
    let path = properties.get("deepbook.seats").unwrap_or_default();
    if path.is_empty() {
        return Ok(None);
    }
    let text =
        std::fs::read_to_string(path).map_err(|error| format!("deepbook.seats={path}: {error}"))?;
    let registry =
        SeatRegistry::parse(&text).map_err(|error| format!("deepbook.seats={path}: {error}"))?;
    Ok(Some(registry))
}

pub fn parse_self_trade(value: &str) -> Result<SelfTradePrevention, String> {
    match value.to_ascii_lowercase().as_str() {
        "none" => Ok(SelfTradePrevention::None),
        "cancel-resting" => Ok(SelfTradePrevention::CancelResting),
        "reject-taker" => Ok(SelfTradePrevention::RejectTaker),
        _ => Err(format!(
            "deepbook.risk.self-trade={value} is not one of none, cancel-resting, reject-taker"
        )),
    }
}

/// A `deepbook.*` setting, or its default when it is absent.
///
/// # Errors
///
/// The value is present but does not parse as `T`.
pub fn property<T: std::str::FromStr>(
    properties: &Properties,
    name: &str,
    default: T,
) -> Result<T, String> {
    match properties.get(name) {
        None => Ok(default),
        Some(value) => value
            .parse()
            .map_err(|_| format!("{name}={value} is not a valid value")),
    }
}

/// An optional `deepbook.*` setting: absent means the check is off.
///
/// # Errors
///
/// The value is present but does not parse as `T`.
pub fn optional<T: std::str::FromStr>(
    properties: &Properties,
    name: &str,
) -> Result<Option<T>, String> {
    match properties.get(name) {
        None => Ok(None),
        Some(value) => value
            .parse()
            .map(Some)
            .map_err(|_| format!("{name}={value} is not a valid value")),
    }
}
