//! The allocation gate for the service half of the apply path.
//!
//! `allocations.rs` covers the seat outbox and the frame encoder. This file
//! covers what `route_events` and `enforce_outbox_limits` do around them: a
//! steady stream of fills must not allocate once the scratch buffers, the
//! per-seat outboxes and the id window have reached their steady size.
//!
//! The harness encoding (`encode_command`, the ingress frames) allocates by
//! design and runs with the counter off; only the service calls are counted.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use deepbook_engine_cluster::EngineService;
use deepbook_engine_cluster::envelope::{AckSeat, BindSeat, Ingress, SeatCommand};
use deepbook_engine_core::wire::encode_command;
use deepbook_engine_core::{
    ClientOrderId, Command, EngineConfig, Event, NewOrder, OrdType, RiskConfig, TimeInForce,
};
use deepbook_types::{AccountId, Price, Qty, Side};
use deepmsg_cluster_service::SessionId;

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
        // SAFETY: the layout is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count();
        // SAFETY: the layout is forwarded unchanged.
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

fn client_order_id(index: u64) -> ClientOrderId {
    let mut bytes = [b'X'; ClientOrderId::LENGTH];
    let mut value = index;
    for slot in (1..17).rev() {
        bytes[slot] = b'a' + u8::try_from(value % 26).expect("digit");
        value /= 26;
    }
    ClientOrderId::new(&bytes).expect("client order id")
}

fn order(
    account: AccountId,
    cl_ord_id: ClientOrderId,
    side: Side,
    price: Price,
    qty: Qty,
) -> Command {
    Command::NewOrder(NewOrder {
        symbol: 1,
        account,
        cl_ord_id,
        side,
        price: Some(price),
        qty,
        ord_type: OrdType::Limit,
        time_in_force: TimeInForce::GoodTillCanceled,
        post_only: false,
    })
}

/// Encode one seat command for `seat_id` at `epoch`.
fn seat_frame(seat_id: u16, epoch: u64, command: &Command, frame: &mut Vec<u8>) {
    let payload = encode_command(command);
    *frame = Ingress::SeatCommand(SeatCommand {
        seat_id,
        epoch,
        command: &payload,
    })
    .encode()
    .expect("seat frame");
}

fn ack_frame(seat_id: u16, epoch: u64, frame: &mut Vec<u8>) {
    *frame = Ingress::AckSeat(AckSeat {
        seat_id,
        epoch,
        up_to_seq: u64::MAX,
    })
    .encode()
    .expect("ack frame");
}

fn bind(service: &mut EngineService, session: i64, seat_id: u16, account: AccountId) {
    let frame = Ingress::BindSeat(BindSeat {
        seat_id,
        account_id: account,
        last_journal_seq: 0,
    })
    .encode()
    .expect("bind frame");
    let mut events = Vec::new();
    service
        .replay_message(session, 1, &frame, &mut events)
        .expect("bind");
}

/// Replay one frame with the allocation counter armed for the whole call.
fn counted(
    service: &mut EngineService,
    session: i64,
    frame: &[u8],
    log_pos: i64,
    events: &mut Vec<Event>,
) -> usize {
    events.clear();
    TRACKING.with(|tracking| tracking.set(true));
    ALLOCATIONS.with(|allocations| allocations.set(0));
    service
        .replay_message(session, log_pos, frame, events)
        .expect("replay");
    TRACKING.with(|tracking| tracking.set(false));
    ALLOCATIONS.with(Cell::get)
}

#[test]
fn routing_a_fill_does_not_allocate_after_warmup() {
    const WARMUP: u64 = 2_000;
    const MEASURED: u64 = 10_000;

    let mut service = EngineService::new(EngineConfig {
        symbol: 1,
        max_orders: 64,
        recent_order_window: 64,
        risk: RiskConfig::disabled(),
    });
    service.replay_session_open(SessionId(1));
    service.replay_session_open(SessionId(2));
    bind(&mut service, 1, 1, 1);
    bind(&mut service, 2, 2, 2);

    // A deep resting sell on seat 1. Every buy on seat 2 fills one lot against
    // it, so the book's levels never grow or disappear after this point.
    let mut frame = Vec::new();
    let mut events = Vec::new();
    seat_frame(
        1,
        1,
        &order(1, client_order_id(0), Side::Sell, 100, 1_000_000),
        &mut frame,
    );
    counted(&mut service, 1, &frame, 2, &mut events);

    let mut measured = 0_usize;
    for index in 0..WARMUP + MEASURED {
        // Harness encoding: not part of the measurement.
        let buy = order(2, client_order_id(index + 2), Side::Buy, 100, 1);
        seat_frame(2, 1, &buy, &mut frame);
        let mut ack1 = Vec::new();
        let mut ack2 = Vec::new();
        ack_frame(1, 1, &mut ack1);
        ack_frame(2, 1, &mut ack2);

        let log_pos = i64::try_from(index).expect("position") * 3 + 3;
        let mut allocations = 0_usize;
        allocations += counted(&mut service, 2, &frame, log_pos, &mut events);
        allocations += counted(&mut service, 1, &ack1, log_pos, &mut events);
        allocations += counted(&mut service, 2, &ack2, log_pos, &mut events);
        if index >= WARMUP {
            measured += allocations;
        }
    }

    assert_eq!(
        0, measured,
        "routing allocated {measured} times over {MEASURED} fills"
    );
}
