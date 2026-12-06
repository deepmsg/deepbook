//! Order ids, client order ids and the bounded idempotency window.
//!
//! A slab slot is reused after an order reaches a terminal state, so the bare
//! slot is not a stable FIX `OrderID` (review P0-3). An [`OrderId`] is
//! `generation << 24 | slot`; lookups verify the generation. The linked lists
//! inside a price level store the bare slot index, not the packed id.
//!
//! [`IdMap`] is a fixed-capacity, open-addressed table with tombstones. It
//! makes the duplicate-ClOrdID check allocation-free after construction: an
//! insert either finds an occupied slot, a tombstone or an empty one. When the
//! window is full the oldest key is evicted.
//!
//! The table is sized so the window can never fill it (at least one spare
//! slot), and a rebuild sorts into a pre-allocated spare table. Rolling the
//! window over therefore allocates nothing; only [`IdMap::new`] allocates.

use std::collections::VecDeque;
use std::fmt;
use std::time::{Duration, Instant};

use deepbook_types::{AccountId, EMPTY_ORDER_ID, OrderId, Price, Qty, Side, SymbolId};

use crate::snapshot::{SeenEntry, SnapshotError};

/// Bits of the slab index in an [`OrderId`].
pub const SLOT_BITS: u32 = 24;
/// Mask of the slab index.
pub const SLOT_MASK: u32 = (1 << SLOT_BITS) - 1;
/// Most slab slots the packed id can address.
pub const MAX_SLOTS: usize = 1 << SLOT_BITS;
/// Highest generation. 255 is reserved so a packed id never equals
/// [`EMPTY_ORDER_ID`].
pub const MAX_GENERATION: u8 = 254;

/// The slot sentinel used by the free list and the level links.
pub const EMPTY_SLOT: u32 = u32::MAX;

/// Pack a generation and a slot.
#[must_use]
pub const fn pack(generation: u8, slot: u32) -> OrderId {
    debug_assert!(generation <= MAX_GENERATION);
    debug_assert!(slot <= SLOT_MASK);
    (generation as u32) << SLOT_BITS | slot
}

/// The slot inside a packed id.
#[must_use]
pub const fn slot_of(id: OrderId) -> u32 {
    id & SLOT_MASK
}

/// The generation inside a packed id.
#[must_use]
pub const fn generation_of(id: OrderId) -> u8 {
    (id >> SLOT_BITS) as u8
}

/// The next generation for a reused slot, wrapping inside `1..=254`.
#[must_use]
pub const fn next_generation(previous: u8) -> u8 {
    let next = previous.wrapping_add(1);
    if next == 0 || next > MAX_GENERATION {
        1
    } else {
        next
    }
}

/// A client order id, fixed at 20 bytes by deepbook's snapshot schema.
///
/// FIX 4.4 does not impose a width on tag 11; 20 is a local convention (see
/// ADR 0003 and ADR 0005).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct ClientOrderId([u8; 20]);

impl ClientOrderId {
    /// The fixed width.
    pub const LENGTH: usize = 20;

    /// Build from bytes, NUL-padding to 20.
    ///
    /// # Errors
    ///
    /// The value is empty, longer than 20, or contains NUL.
    pub fn new(value: &[u8]) -> Result<Self, IdError> {
        if value.is_empty() {
            return Err(IdError::Empty);
        }
        if value.len() > Self::LENGTH {
            return Err(IdError::TooLong {
                length: value.len(),
            });
        }
        if value.contains(&0) {
            return Err(IdError::EmbeddedNul);
        }
        let mut bytes = [0_u8; Self::LENGTH];
        bytes[..value.len()].copy_from_slice(value);
        Ok(Self(bytes))
    }

    /// The raw padded bytes.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; Self::LENGTH] {
        &self.0
    }

    /// Rebuild from the 20 padded bytes of a snapshot or wire record.
    #[must_use]
    pub const fn from_padded_bytes(bytes: [u8; Self::LENGTH]) -> Self {
        Self(bytes)
    }

    /// The bytes before the NUL padding.
    #[must_use]
    pub fn as_slice(&self) -> &[u8] {
        let length = self
            .0
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(Self::LENGTH);
        &self.0[..length]
    }
}

impl std::str::FromStr for ClientOrderId {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value.as_bytes())
    }
}

impl fmt::Display for ClientOrderId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", String::from_utf8_lossy(self.as_slice()))
    }
}

impl fmt::Debug for ClientOrderId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", String::from_utf8_lossy(self.as_slice()))
    }
}

/// Why a client order id could not be built.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IdError {
    /// Empty.
    Empty,
    /// More than 20 bytes.
    TooLong {
        /// The length supplied.
        length: usize,
    },
    /// A NUL byte, which is the padding character.
    EmbeddedNul,
}

impl fmt::Display for IdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => write!(formatter, "client order id is empty"),
            Self::TooLong { length } => {
                write!(formatter, "client order id is {length} bytes, max 20")
            }
            Self::EmbeddedNul => write!(formatter, "client order id contains NUL"),
        }
    }
}

impl std::error::Error for IdError {}

/// The state the idempotency window remembers for a client order id.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeenState {
    /// The order is resting in the book.
    Active,
    /// Fully filled.
    Filled,
    /// Canceled (including an IOC's remainder).
    Canceled,
    /// Rejected before it rested.
    Rejected,
}

/// What the engine remembers after a client order id is used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seen {
    /// The packed order id.
    pub order_id: OrderId,
    /// The order's state.
    pub state: SeenState,
    /// The last known price (limit only).
    pub price: Option<Price>,
    /// The original quantity.
    pub qty: Qty,
    /// Filled quantity.
    pub filled: Qty,
    /// Filled notional, for the average price.
    pub notional: i128,
    /// Side.
    pub side: Side,
    /// Symbol.
    pub symbol: SymbolId,
}

impl Default for Seen {
    fn default() -> Self {
        Self {
            order_id: EMPTY_ORDER_ID,
            state: SeenState::Rejected,
            price: None,
            qty: 0,
            filled: 0,
            notional: 0,
            side: Side::Buy,
            symbol: 0,
        }
    }
}

impl Seen {
    /// Whether the order is terminal.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        !matches!(self.state, SeenState::Active)
    }
}

type Key = (AccountId, ClientOrderId);

#[derive(Clone, Copy, Default)]
struct Slot {
    key: Option<Key>,
    seen: Seen,
    occupied: bool,
    tombstone: bool,
}

/// The occupancy at which the window rebuilds, as a fraction: seven eighths.
///
/// Rebuilding only at a **full** table is a cliff, not a preference. Evicted
/// entries leave tombstones, and once live entries plus tombstones fill every
/// slot, a probe for a key that is not there scans the whole table before it
/// gives up. A run with more unique ids than the window (a day of trading, or
/// a replay of one) then degrades from microseconds to milliseconds per
/// command. Rebuilding at 7/8 keeps probes short; the rebuild itself is
/// O(window) and happens every `window / 8` inserts.
const MAX_OCCUPANCY_NUM: usize = 7;
const MAX_OCCUPANCY_DEN: usize = 8;

/// The default number of old-table buckets one insert scans while a migration
/// is in flight. The rebuild is O(window) in total; this bounds one command's
/// share of it.
///
/// Eight, not the 512 this was first written with nor the sixteen the first
/// fix used. A 2,097,152-bucket migration is ~59 ms of CPU. At 512 buckets
/// per insert it finished in ~4,096 inserts but charged ~14 µs to each; at
/// 160k–180k orders/s that turned the ~59 ms into an open-loop backlog
/// triangle (2,463–2,526 outstanding, p99.9 ≈32 ms). Sixteen charged
/// ~0.45 µs per insert and spread it over ~131,072 inserts: clean through
/// 360k, but at 400k/s the 2.17 + 0.45 µs per order leaves the engine at
/// ~382k/s, below the arrival rate, and the triangle returned (5,299
/// outstanding, p99.9 25 ms, measured 2026-12-06). Eight charges ~0.225 µs
/// per insert (~2.4 µs/order, ~417k/s) and simply stays in flight over
/// ~262,144 inserts (~0.7 s at 400k/s).
///
/// A deployment can override this with `deepbook.engine.migrate-buckets`.
pub const DEFAULT_MIGRATE_BUCKETS: usize = 8;
/// The largest migration step. A larger step concentrates the same ~59 ms
/// into fewer commands; 512 is the value this was originally written with.
pub const MAX_MIGRATE_BUCKETS: usize = 512;
/// A time bound on the same step: the bucket count alone is fine for the
/// normal slot size, but a slow machine should not let one command's share
/// grow past this. The check runs every 64 buckets, so when the step is
/// below that the bucket ceiling is the only bound.
const MIGRATE_BUDGET: Duration = Duration::from_micros(50);

/// The incremental rebuild of the table, driven by [`IdMap::insert`].
///
/// A blocking rebuild walks the window in one command's apply (measured at
/// 278 ms for a 1,000,000-entry window). The migration drains the old table a
/// bounded number of buckets per insert instead; lookups probe both tables
/// until it finishes.
struct Migration {
    /// The table being drained, bucket by bucket. Buckets are cleared as they
    /// are scanned, so the vector becomes the next `spare` with no extra pass.
    old: Vec<Slot>,
    /// The next old bucket to scan.
    cursor: usize,
}

/// The bounded `(account, ClOrdID)` window.
pub struct IdMap {
    slots: Vec<Slot>,
    /// The next table. Pre-filled at construction so a migration swaps tables
    /// instead of allocating, and so the first-touch page faults land at
    /// startup rather than in a command's apply.
    spare: Vec<Slot>,
    order: VecDeque<Key>,
    /// The old table while it is being drained. A transient representation,
    /// never snapshotted.
    migration: Option<Migration>,
    len: usize,
    tombstones: usize,
    max_entries: usize,
    /// How many old-table buckets one insert drains during a migration.
    migrate_buckets: usize,
}

impl IdMap {
    /// A table that remembers `capacity` client order ids, draining a
    /// rebuilding table at most `migrate_buckets` buckets per insert.
    ///
    /// The step is clamped to `1..=MAX_MIGRATE_BUCKETS`: zero would never
    /// finish the migration, and a value above the old constant would turn
    /// the rebuild back into a burst.
    #[must_use]
    pub fn new(capacity: usize, migrate_buckets: usize) -> Self {
        let capacity = capacity.max(2);
        // **Two** slots per window entry, rounded up, not one. The window's
        // live entries occupy at most half the table, which leaves the
        // tombstones eviction creates room before the rebuild threshold: a
        // table sized just above the window reaches the threshold on its live
        // entries alone and rebuilds on every insert (measured: a 1,000,000
        // entry window stalled at 917,000, the 7/8 point of its 1,048,576-slot
        // table).
        let slots_len = capacity
            .saturating_add(1)
            .saturating_mul(2)
            .next_power_of_two();
        Self {
            slots: vec![Slot::default(); slots_len],
            spare: vec![Slot::default(); slots_len],
            order: VecDeque::with_capacity(capacity),
            migration: None,
            len: 0,
            tombstones: 0,
            max_entries: capacity,
            migrate_buckets: migrate_buckets.clamp(1, MAX_MIGRATE_BUCKETS),
        }
    }

    /// How many entries are live.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Whether the window is empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Look up a client order id.
    ///
    /// A key lives in exactly one table; while a migration is in flight the
    /// new table is probed first and the old one second.
    #[must_use]
    pub fn get(&self, account: AccountId, cl_ord_id: ClientOrderId) -> Option<Seen> {
        let key = (account, cl_ord_id);
        let (found, _) = probe(&self.slots, &key);
        if let Some(index) = found {
            return Some(self.slots[index].seen);
        }
        if let Some(migration) = &self.migration {
            let (found, _) = probe(&migration.old, &key);
            if let Some(index) = found {
                return Some(migration.old[index].seen);
            }
        }
        None
    }

    /// Insert or replace an entry. Returns the previous value, if any.
    ///
    /// When the window is full, the oldest key is evicted first. Each call
    /// also advances an in-flight migration by a bounded chunk.
    pub fn insert(
        &mut self,
        account: AccountId,
        cl_ord_id: ClientOrderId,
        seen: Seen,
    ) -> Option<Seen> {
        let key = (account, cl_ord_id);
        let (found, mut index) = probe(&self.slots, &key);
        if let Some(found) = found {
            let previous = self.slots[found].seen;
            self.slots[found].seen = seen;
            self.migrate_step();
            return Some(previous);
        }
        if let Some(previous) = self.update_old(&key, seen) {
            self.migrate_step();
            return Some(previous);
        }

        if self.len >= self.max_entries {
            self.evict_oldest();
        }
        if self.migration.is_none()
            && (self.len + self.tombstones) * MAX_OCCUPANCY_DEN
                >= self.slots.len() * MAX_OCCUPANCY_NUM
        {
            self.begin_migration();
            let (_, fresh) = probe(&self.slots, &key);
            index = fresh;
        }

        if self.slots[index].tombstone {
            // The slot stops being a tombstone the moment it takes the key;
            // leaving it counted would make the table look fuller than it is
            // and drive a rebuild every time the window rolls over.
            self.tombstones -= 1;
        }
        self.slots[index] = Slot {
            key: Some(key),
            seen,
            occupied: true,
            tombstone: false,
        };
        self.len += 1;
        self.order.push_back(key);
        self.migrate_step();
        None
    }

    /// Update a key that is still in the old table. Returns the previous
    /// value when it was found there.
    fn update_old(&mut self, key: &Key, seen: Seen) -> Option<Seen> {
        let migration = self.migration.as_mut()?;
        let (found, _) = probe(&migration.old, key);
        let index = found?;
        let previous = migration.old[index].seen;
        migration.old[index].seen = seen;
        Some(previous)
    }

    /// Replace the remembered state of an existing key.
    pub fn set(&mut self, account: AccountId, cl_ord_id: ClientOrderId, seen: Seen) -> bool {
        let key = (account, cl_ord_id);
        let (found, _) = probe(&self.slots, &key);
        if let Some(index) = found {
            self.slots[index].seen = seen;
            return true;
        }
        if let Some(migration) = self.migration.as_mut() {
            let (found, _) = probe(&migration.old, &key);
            if let Some(index) = found {
                migration.old[index].seen = seen;
                return true;
            }
        }
        false
    }

    /// Mark one key terminal with its final snapshot.
    pub fn mark(&mut self, account: AccountId, cl_ord_id: ClientOrderId, seen: Seen) -> bool {
        self.set(account, cl_ord_id, seen)
    }

    /// The live entries, in insertion order.
    #[must_use]
    pub fn snapshot(&self) -> Vec<SeenEntry> {
        self.order
            .iter()
            .filter_map(|(account, cl_ord_id)| {
                self.get(*account, *cl_ord_id).map(|seen| SeenEntry {
                    account: *account,
                    cl_ord_id: *cl_ord_id,
                    seen,
                })
            })
            .collect()
    }

    /// Rebuild a window from snapshot entries.
    ///
    /// # Errors
    ///
    /// More entries than the configured capacity.
    pub fn restore(
        entries: &[SeenEntry],
        capacity: usize,
        migrate_buckets: usize,
    ) -> Result<Self, SnapshotError> {
        if entries.len() > capacity {
            return Err(SnapshotError::WindowTooSmall {
                entries: entries.len(),
                capacity,
            });
        }
        let mut map = Self::new(capacity, migrate_buckets);
        for entry in entries {
            map.insert(entry.account, entry.cl_ord_id, entry.seen);
        }
        Ok(map)
    }

    fn evict_oldest(&mut self) {
        while let Some(key) = self.order.pop_front() {
            let (found, _) = probe(&self.slots, &key);
            if let Some(index) = found {
                self.slots[index] = Slot {
                    key: None,
                    seen: Seen::default(),
                    occupied: false,
                    tombstone: true,
                };
                self.len -= 1;
                self.tombstones += 1;
                return;
            }
            if let Some(migration) = self.migration.as_mut() {
                let (found, _) = probe(&migration.old, &key);
                if let Some(index) = found {
                    // The old table is being discarded; its tombstones are not
                    // counted against the new table's occupancy.
                    migration.old[index] = Slot {
                        key: None,
                        seen: Seen::default(),
                        occupied: false,
                        tombstone: true,
                    };
                    self.len -= 1;
                    return;
                }
            }
        }
    }

    /// Start draining this table into the pre-filled spare.
    fn begin_migration(&mut self) {
        debug_assert!(self.migration.is_none());
        debug_assert_eq!(self.spare.len(), self.slots.len());
        let old = std::mem::take(&mut self.slots);
        self.slots = std::mem::take(&mut self.spare);
        // The new table starts empty, so only its own tombstones matter from
        // here on; the old table's are discarded with it.
        self.tombstones = 0;
        self.migration = Some(Migration { old, cursor: 0 });
    }

    /// Scan a bounded chunk of the old table into the new one.
    ///
    /// The bucket ceiling bounds the common case; the time budget catches a
    /// machine where a bucket is unusually expensive (a cold page, a slow
    /// probe). Both checks are per insert, so a 2M-bucket table migrates over
    /// ~262,144 inserts instead of pausing one.
    fn migrate_step(&mut self) {
        let Some(migration) = self.migration.as_mut() else {
            return;
        };
        let step_started = Instant::now();
        let mut scanned = 0_usize;
        let mut checkpoint = 64_usize;
        while migration.cursor < migration.old.len() && scanned < self.migrate_buckets {
            let index = migration.cursor;
            let slot = &migration.old[index];
            if slot.occupied
                && let Some(key) = slot.key
            {
                let seen = slot.seen;
                let (_, insert) = probe(&self.slots, &key);
                self.slots[insert] = Slot {
                    key: Some(key),
                    seen,
                    occupied: true,
                    tombstone: false,
                };
            }
            migration.old[index] = Slot::default();
            migration.cursor += 1;
            scanned += 1;
            if scanned >= checkpoint {
                if step_started.elapsed() >= MIGRATE_BUDGET {
                    break;
                }
                checkpoint += 64;
            }
        }
        let done = self
            .migration
            .as_ref()
            .is_some_and(|migration| migration.cursor >= migration.old.len());
        if done {
            let migration = self.migration.take().expect("a migration was running");
            // The old table was cleared bucket by bucket as it was scanned, so
            // it becomes the next spare without another pass.
            self.spare = migration.old;
        }
    }
}

fn probe(slots: &[Slot], key: &Key) -> (Option<usize>, usize) {
    let mask = slots.len() - 1;
    let mut index = hash(key) & mask;
    let mut first_tombstone = None;
    for _ in 0..slots.len() {
        let slot = &slots[index];
        if slot.occupied && slot.key == Some(*key) {
            return (Some(index), index);
        }
        if !slot.occupied && !slot.tombstone {
            return (None, first_tombstone.unwrap_or(index));
        }
        if slot.tombstone && first_tombstone.is_none() {
            first_tombstone = Some(index);
        }
        index = (index + 1) & mask;
    }
    (None, first_tombstone.unwrap_or(0))
}

fn hash(key: &Key) -> usize {
    // FNV-1a; deterministic and no randomized hasher in the state.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key.0.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    for byte in key.1.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    // FNV-1a's low bits are weak, and the table masks exactly those
    // (`hash & (len - 1)`). Sequential ids — `C-1`, `C-2`, or a day's
    // numeric ClOrdIDs — then land in a handful of clusters, and a full
    // window's probes walk them. One murmur-style finalizer mixes the high
    // bits down, and it stays deterministic: every member hashes the same
    // way.
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^= hash >> 33;
    usize::try_from(hash).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cl(value: &str) -> ClientOrderId {
        value.parse().expect("cl ord id")
    }

    #[test]
    fn a_client_order_id_pads_and_trims() {
        let id = cl("C-1");
        assert_eq!(20, id.as_bytes().len());
        assert_eq!(b"C-1", id.as_slice());
        assert_eq!(b"C-1", &id.as_bytes()[..3]);
        assert_eq!(0, id.as_bytes()[3]);
    }

    #[test]
    fn a_client_order_id_refuses_bad_input() {
        assert_eq!(Err(IdError::Empty), ClientOrderId::new(b""));
        assert!(matches!(
            ClientOrderId::new(&[b'x'; 21]),
            Err(IdError::TooLong { length: 21 })
        ));
        assert_eq!(Err(IdError::EmbeddedNul), ClientOrderId::new(b"A\0B"));
    }

    #[test]
    fn packing_keeps_the_generation_and_slot_apart() {
        let id = pack(7, 1234);
        assert_eq!(7, generation_of(id));
        assert_eq!(1234, slot_of(id));
        assert_ne!(EMPTY_ORDER_ID, pack(MAX_GENERATION, SLOT_MASK));
        assert_eq!(1, next_generation(0));
        assert_eq!(1, next_generation(MAX_GENERATION));
        assert_eq!(2, next_generation(1));
    }

    #[test]
    fn the_window_finds_and_updates_entries() {
        let mut map = IdMap::new(8, DEFAULT_MIGRATE_BUCKETS);
        let seen = Seen {
            order_id: pack(1, 3),
            state: SeenState::Active,
            price: Some(100),
            qty: 10,
            filled: 0,
            notional: 0,
            side: Side::Buy,
            symbol: 1,
        };
        assert!(map.insert(9, cl("C-1"), seen).is_none());
        assert_eq!(Some(seen), map.get(9, cl("C-1")));
        let mut terminal = seen;
        terminal.state = SeenState::Canceled;
        assert!(map.mark(9, cl("C-1"), terminal));
        assert_eq!(Some(terminal), map.get(9, cl("C-1")));
        assert_eq!(1, map.len());
    }

    #[test]
    fn the_window_evicts_the_oldest_key() {
        let mut map = IdMap::new(3, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..3 {
            let id = cl(&format!("C-{index}"));
            let seen = Seen {
                order_id: pack(1, index),
                state: SeenState::Active,
                ..Seen::default()
            };
            map.insert(1, id, seen);
        }
        assert_eq!(3, map.len());
        let fourth = Seen {
            order_id: pack(1, 3),
            state: SeenState::Active,
            ..Seen::default()
        };
        map.insert(1, cl("C-3"), fourth);
        assert_eq!(3, map.len());
        assert!(map.get(1, cl("C-0")).is_none());
        assert!(map.get(1, cl("C-3")).is_some());
    }

    #[test]
    fn the_window_rebuilds_before_the_table_fills() {
        let window = 4_096;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..(window * 8) {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                Seen {
                    state: SeenState::Active,
                    ..Seen::default()
                },
            );
            // Live entries plus tombstones must stay clear of a full table:
            // a probe that runs out of empty slots scans the whole table.
            assert!(
                (map.len + map.tombstones) * 8 < map.slots.len() * 7 + 16,
                "occupancy {} of {} after {index}",
                map.len + map.tombstones,
                map.slots.len()
            );
        }
        assert_eq!(window, map.len());
    }

    #[test]
    fn the_window_reuses_tombstones() {
        let mut map = IdMap::new(2, DEFAULT_MIGRATE_BUCKETS);
        let seen = Seen::default();
        map.insert(1, cl("A"), seen);
        map.insert(1, cl("B"), seen);
        map.insert(1, cl("C"), seen); // evicts A
        assert_eq!(2, map.len());
        assert!(map.get(1, cl("A")).is_none());
        assert!(map.get(1, cl("B")).is_some());
        assert!(map.get(1, cl("C")).is_some());
    }

    #[test]
    fn a_reused_tombstone_is_no_longer_counted() {
        let mut map = IdMap::new(8, DEFAULT_MIGRATE_BUCKETS);
        let key = (2, cl("REUSED"));
        let index = hash(&key) & (map.slots.len() - 1);
        // Plant a tombstone exactly where the key's probe starts, so the
        // insert must take it rather than an empty slot.
        map.slots[index] = Slot {
            key: None,
            seen: Seen::default(),
            occupied: false,
            tombstone: true,
        };
        map.tombstones = 1;

        map.insert(key.0, key.1, Seen::default());

        assert!(map.slots[index].occupied, "the tombstone took the key");
        assert_eq!(0, map.tombstones, "the reused tombstone is still counted");
    }

    #[test]
    fn a_migration_swaps_in_the_preallocated_spare() {
        let mut map = IdMap::new(3, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..3 {
            map.insert(1, cl(&format!("K-{index}")), Seen::default());
        }
        map.insert(1, cl("K-3"), Seen::default()); // evicts K-0

        let slots = map.slots.as_ptr();
        let spare = map.spare.as_ptr();
        assert_eq!(map.spare.len(), map.slots.len());

        map.begin_migration();
        assert_eq!(
            spare,
            map.slots.as_ptr(),
            "the pre-filled spare becomes the table"
        );
        assert_eq!(
            slots,
            map.migration.as_ref().expect("migration").old.as_ptr(),
            "the old table is the one being drained"
        );

        while map.migration.is_some() {
            map.migrate_step();
        }

        assert_eq!(
            slots,
            map.spare.as_ptr(),
            "the drained table becomes the spare"
        );
        assert_eq!(3, map.len());
        assert_eq!(3, map.order.len());
        assert_eq!(0, map.tombstones);
        assert!(
            map.spare
                .iter()
                .all(|slot| !slot.occupied && !slot.tombstone),
            "the drained table is clean"
        );
    }

    fn seen(order: u32, state: SeenState) -> Seen {
        Seen {
            order_id: pack(1, order),
            state,
            ..Seen::default()
        }
    }

    #[test]
    fn a_migration_preserves_lookups_updates_and_evictions() {
        let window = 1024;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..window as u32 {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Active),
            );
        }
        map.begin_migration();
        map.migrate_step();
        assert!(
            map.migration.is_some(),
            "one chunk must not finish a 2048-slot table"
        );

        // Every key is findable whichever table holds it.
        for index in 0..window as u32 {
            assert!(map.get(1, cl(&format!("K{index:019}"))).is_some());
        }

        // The oldest is evicted while the migration is in flight; the key may
        // still be in the old table.
        map.insert(1, cl("K-NEW"), seen(window as u32, SeenState::Active));
        assert!(map.get(1, cl("K0000000000000000000")).is_none());
        assert!(map.get(1, cl("K-NEW")).is_some());

        // Duplicates update in place, including in the old table.
        for index in 1..window as u32 {
            let previous = map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Canceled),
            );
            assert!(previous.is_some(), "duplicate {index} must be recognised");
        }

        while map.migration.is_some() {
            map.migrate_step();
        }
        assert_eq!(window, map.len());
        assert_eq!(map.len(), map.order.len());
        for index in 1..window as u32 {
            let got = map.get(1, cl(&format!("K{index:019}")));
            assert_eq!(Some(SeenState::Canceled), got.map(|entry| entry.state));
        }
        assert!(map.get(1, cl("K-NEW")).is_some());
    }

    #[test]
    fn a_snapshot_mid_migration_matches_the_finished_one() {
        let window = 1024;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..window as u32 {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Active),
            );
        }
        map.begin_migration();
        map.migrate_step();
        let midway = map.snapshot();
        while map.migration.is_some() {
            map.migrate_step();
        }
        let finished = map.snapshot();
        assert_eq!(midway, finished, "the migration is representation only");
    }

    #[test]
    fn the_migration_completes_and_the_spare_is_ready() {
        let window = 1024;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..window as u32 {
            map.insert(1, cl(&format!("K{index:019}")), Seen::default());
        }
        let slots = map.slots.as_ptr();
        map.begin_migration();
        while map.migration.is_some() {
            map.migrate_step();
        }
        assert_eq!(slots, map.spare.as_ptr());
        assert_eq!(map.spare.len(), map.slots.len());
        assert!(
            map.spare
                .iter()
                .all(|slot| !slot.occupied && !slot.tombstone)
        );
        assert_eq!(window, map.len());
        assert_eq!(map.len(), map.order.len());
    }

    #[test]
    fn a_migration_takes_the_buckets_in_bounded_steps() {
        let window = 1024;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        for index in 0..window as u32 {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Active),
            );
        }
        map.begin_migration();
        let steps = map.slots.len().div_ceil(map.migrate_buckets);
        assert!(steps > 1, "the test table must need more than one step");
        for step in 1..steps {
            map.migrate_step();
            assert!(
                map.migration.is_some(),
                "the migration finished after {step} of {steps} steps"
            );
        }
        map.migrate_step();
        assert!(
            map.migration.is_none(),
            "the migration did not finish in {steps} steps"
        );
    }

    #[test]
    fn a_migration_chunk_bounds_the_per_insert_work() {
        use std::time::Instant;

        let window = 20_000;
        let mut map = IdMap::new(window, DEFAULT_MIGRATE_BUCKETS);
        let mut max = std::time::Duration::ZERO;
        for index in 0..(window * 2) as u32 {
            let started = Instant::now();
            map.insert(1, cl(&format!("K{index:019}")), Seen::default());
            max = max.max(started.elapsed());
        }
        assert!(
            max < std::time::Duration::from_millis(10),
            "one insert took {max:?}; the migration chunk must bound it"
        );
    }
}
