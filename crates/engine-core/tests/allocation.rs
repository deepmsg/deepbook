//! The counted-allocation check from M2's acceptance.
//!
//! After warmup, matching against an existing price level, canceling a
//! resting order and rolling the `(account, ClOrdID)` window over must not
//! allocate. The allocator counts only the test thread; the test harness runs
//! on that thread, but the measured loops touch no `Vec` or map that grows.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use deepbook_engine_core::{
    CancelOrder, ClientOrderId, Command, DEFAULT_MIGRATE_BUCKETS, Engine, EngineConfig, Event,
    EventSink, NewOrder, OrdType, RiskConfig, TimeInForce,
};
use deepbook_types::{AccountId, Price, Qty, Side};

thread_local! {
    static TRACKING: Cell<bool> = const { Cell::new(false) };
    static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

struct CountingAllocator;

// SAFETY: every method forwards its arguments unchanged to `System`; the
// counting wrapper adds no invariants and never changes the allocation.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the layout is forwarded unchanged to the system allocator.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the layout is forwarded unchanged to the system allocator.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count();
        // SAFETY: the pointer and layouts are forwarded unchanged.
        unsafe { System.realloc(pointer, layout, new_size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the pointer and layout are forwarded unchanged.
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn count() {
    let _ = TRACKING.try_with(|tracking| {
        if tracking.get() {
            let _ = ALLOCATIONS.try_with(|allocations| {
                allocations.set(allocations.get() + 1);
            });
        }
    });
}

#[derive(Default)]
struct NullSink;

impl EventSink for NullSink {
    fn emit(&mut self, _event: &Event) {}
}

fn client_order_id(index: u64) -> ClientOrderId {
    // Base-26 digits, no allocation.
    let mut bytes = [b'X'; ClientOrderId::LENGTH];
    let mut value = index;
    for slot in (1..17).rev() {
        bytes[slot] = b'a' + u8::try_from(value % 26).expect("digit");
        value /= 26;
    }
    ClientOrderId::new(&bytes).expect("client order id")
}

fn order(account: AccountId, cl: ClientOrderId, side: Side, price: Price, qty: Qty) -> Command {
    Command::NewOrder(NewOrder {
        symbol: 1,
        account,
        cl_ord_id: cl,
        side,
        price: Some(price),
        qty,
        ord_type: OrdType::Limit,
        time_in_force: TimeInForce::GoodTillCanceled,
        post_only: false,
    })
}

#[test]
fn matching_and_canceling_do_not_allocate_after_warmup() {
    const RESTING: u64 = 5_000;
    // More matches than `recent_order_window`, so the measured loop evicts
    // the oldest client ids (and rebuilds the window table) as it goes. A
    // window that never rolls over would hide an allocating rebuild.
    const MATCHES: u64 = 40_000;

    let mut engine = Engine::new(EngineConfig {
        symbol: 1,
        max_orders: 20_000,
        recent_order_window: 20_000,
        migrate_buckets: DEFAULT_MIGRATE_BUCKETS,
        risk: RiskConfig::disabled(),
    });
    let mut sink = NullSink;

    // Warmup: a deep resting sell at 100 and many resting buys at 90. Both
    // price levels, the slab and the id window are populated before counting.
    engine.on_command(
        &order(1, client_order_id(0), Side::Sell, 100, 1_000_000),
        1,
        &mut sink,
    );
    for index in 0..RESTING {
        engine.on_command(
            &order(2, client_order_id(index + 2), Side::Buy, 90, 1),
            index as i64 + 2,
            &mut sink,
        );
    }

    TRACKING.with(|tracking| tracking.set(true));
    ALLOCATIONS.with(|allocations| allocations.set(0));

    // Matching at the existing ask level: each buy takes one lot and leaves.
    // Past the first 20 000 orders this also evicts the oldest client id.
    for index in 0..MATCHES {
        engine.on_command(
            &order(3, client_order_id(20_000 + index), Side::Buy, 100, 1),
            index as i64 + 10_000,
            &mut sink,
        );
    }

    // Canceling the resting bids: existing level, existing slab slots.
    for index in 0..RESTING {
        engine.on_command(
            &Command::CancelOrder(CancelOrder {
                account: 2,
                cl_ord_id: client_order_id(40_000 + index),
                orig_cl_ord_id: client_order_id(index + 2),
            }),
            index as i64 + 20_000,
            &mut sink,
        );
    }

    let allocations = ALLOCATIONS.with(std::cell::Cell::get);
    TRACKING.with(|tracking| tracking.set(false));
    assert_eq!(0, allocations, "the warm paths allocated");
}

#[test]
fn a_first_order_at_a_brand_new_level_does_not_allocate() {
    // The MVP `BTreeMap` allocates when an order opens a price level that did
    // not exist. The band must make that free, and cancelling the level away
    // must stay free too.
    const LEVELS: u64 = 20_000;

    let mut engine = Engine::new(EngineConfig {
        symbol: 1,
        max_orders: 1_024,
        recent_order_window: 100_000,
        migrate_buckets: DEFAULT_MIGRATE_BUCKETS,
        risk: RiskConfig::disabled(),
    });
    let mut sink = NullSink;

    // The first limit order anchors the band on its own price; it stays
    // resting. Account 2 keeps one resting order throughout, so its entry in
    // the open-order map is created once here and never removed in the loop
    // (an insert into that map is a legitimate allocation this test is not
    // about).
    engine.on_command(
        &order(1, client_order_id(0), Side::Sell, 1_000_000, 1),
        1,
        &mut sink,
    );
    engine.on_command(
        &order(2, client_order_id(1), Side::Buy, 900_000, 1),
        2,
        &mut sink,
    );

    TRACKING.with(|tracking| tracking.set(true));
    ALLOCATIONS.with(|allocations| allocations.set(0));

    for index in 0..LEVELS {
        let price = 900_001 + i64::try_from(index).expect("fits");
        let cl = client_order_id(index + 10);
        let log = i64::try_from(index).expect("fits") * 2 + 3;
        engine.on_command(&order(2, cl, Side::Buy, price, 1), log, &mut sink);
        engine.on_command(
            &Command::CancelOrder(CancelOrder {
                account: 2,
                cl_ord_id: client_order_id(index + 100_000),
                orig_cl_ord_id: cl,
            }),
            log + 1,
            &mut sink,
        );
    }

    let allocations = ALLOCATIONS.with(std::cell::Cell::get);
    TRACKING.with(|tracking| tracking.set(false));
    assert_eq!(0, allocations, "a brand-new in-band level allocated");
}

#[test]
fn a_power_of_two_window_rolls_over_without_allocating() {
    // A window that is a power of two used to size its table to exactly the
    // window, leaving no spare slot: once full, every insert evicted and
    // rebuilt the table, allocating twice per order.
    const FILLS: u64 = 20_000;

    let mut engine = Engine::new(EngineConfig {
        symbol: 1,
        max_orders: 30_000,
        recent_order_window: 1_024,
        migrate_buckets: DEFAULT_MIGRATE_BUCKETS,
        risk: RiskConfig::disabled(),
    });
    let mut sink = NullSink;

    // Warmup: the resting sell the fills take liquidity from.
    engine.on_command(
        &order(
            1,
            client_order_id(0),
            Side::Sell,
            100,
            i64::try_from(FILLS).expect("fits"),
        ),
        1,
        &mut sink,
    );

    TRACKING.with(|tracking| tracking.set(true));
    ALLOCATIONS.with(|allocations| allocations.set(0));

    for index in 0..FILLS {
        engine.on_command(
            &order(3, client_order_id(index + 10), Side::Buy, 100, 1),
            index as i64 + 2,
            &mut sink,
        );
    }

    let allocations = ALLOCATIONS.with(std::cell::Cell::get);
    TRACKING.with(|tracking| tracking.set(false));
    assert_eq!(0, allocations, "rolling the window over allocated");
}
