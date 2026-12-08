//! The allocation gate for the seat path.
//!
//! Encoding an engine event and queueing it for a seat must not allocate once
//! the buffers have reached their steady size. Everything that runs on the
//! apply thread pays for every malloc/free pair it makes.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use deepbook_engine_cluster::envelope::{
    Egress, SeatEvent, SeatEventBatch, append_seat_event_entry,
};
use deepbook_engine_cluster::outbox::SeatOutbox;
use deepbook_engine_core::wire::{decode_event, encode_event_into};
use deepbook_engine_core::{ClientOrderId, Event, EventHeader, ExecType, ExecutionReportEvent};
use deepbook_types::{OrderState, Side};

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
    let mut bytes = [b'A'; ClientOrderId::LENGTH];
    let mut value = index;
    for slot in (0..16).rev() {
        bytes[slot] = b'a' + u8::try_from(value % 26).expect("digit");
        value /= 26;
    }
    ClientOrderId::new(&bytes).expect("client order id")
}

fn report(index: u64) -> Event {
    Event::ExecutionReport(ExecutionReportEvent {
        header: EventHeader {
            log_pos: i64::try_from(index).expect("position"),
            event_seq: 0,
        },
        order_id: u32::try_from(index % 100_000).expect("order id"),
        cl_ord_id: client_order_id(index),
        account: 11,
        symbol: 1,
        side: Side::Buy,
        exec_type: ExecType::New,
        state: OrderState::New,
        price: Some(100),
        order_qty: 10,
        last_qty: 0,
        last_px: None,
        leaves_qty: 10,
        cum_qty: 0,
        avg_px: 0,
        reason: None,
    })
}

#[test]
fn the_seat_path_does_not_allocate_after_warmup() {
    const WARMUP: u64 = 256;
    const MEASURED: u64 = 1_024;

    let mut seat = SeatOutbox::new(1, 11);
    // The buffers that the apply thread keeps across orders.
    let mut payload = Vec::new();
    let mut frame = Vec::new();

    let step = |seat: &mut SeatOutbox, payload: &mut Vec<u8>, frame: &mut Vec<u8>, index: u64| {
        // Two events per iteration: the single-event and the batched frame
        // both stay on the apply thread.
        encode_event_into(&report(index), payload);
        let first = seat.push_engine_event(0, false, None, payload);
        encode_event_into(&report(index | 1), payload);
        let second = seat.push_engine_event(0, false, None, payload);
        assert_ne!(first, second);
        let first_entry = seat.entry_at(first).expect("the entry is retained");
        let second_entry = seat.entry_at(second).expect("the entry is retained");
        assert!(decode_event(first_entry.payload()).is_ok());
        Egress::SeatEvent(SeatEvent {
            seat_id: 1,
            epoch: 1,
            generation: 1,
            seat_seq: first_entry.seat_seq,
            liquidity: first_entry.liquidity,
            payload_kind: first_entry.payload_kind,
            resync: false,
            replace_req_cl_ord_id: None,
            payload: first_entry.payload(),
        })
        .encode_into(frame)
        .expect("frame");
        assert!(!frame.is_empty());
        let mut body = std::mem::take(payload);
        body.clear();
        for entry in [first_entry, second_entry] {
            append_seat_event_entry(
                &mut body,
                &SeatEvent {
                    seat_id: 1,
                    epoch: 1,
                    generation: 1,
                    seat_seq: entry.seat_seq,
                    liquidity: entry.liquidity,
                    payload_kind: entry.payload_kind,
                    resync: false,
                    replace_req_cl_ord_id: None,
                    payload: entry.payload(),
                },
            )
            .expect("batch entry");
        }
        Egress::SeatEventBatch(SeatEventBatch {
            seat_id: 1,
            epoch: 1,
            generation: 1,
            count: 2,
            entries: &body,
        })
        .encode_into(frame)
        .expect("batch frame");
        *payload = body;
        seat.ack(u64::MAX);
    };

    for index in 0..WARMUP {
        step(&mut seat, &mut payload, &mut frame, index);
    }
    TRACKING.with(|tracking| tracking.set(true));
    let before = ALLOCATIONS.with(Cell::get);
    for index in WARMUP..WARMUP + MEASURED {
        step(&mut seat, &mut payload, &mut frame, index);
    }
    let after = ALLOCATIONS.with(Cell::get);
    TRACKING.with(|tracking| tracking.set(false));
    assert_eq!(
        0,
        after - before,
        "the seat path allocated {} times over {} orders",
        after - before,
        MEASURED
    );
}
