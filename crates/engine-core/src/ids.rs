//! Order ids, client order ids and the bounded idempotency window.
//!
//! A slab slot is reused after an order reaches a terminal state, so the bare
//! slot is not a stable FIX `OrderID` (review P0-3). An [`OrderId`] is
//! `generation << 24 | slot`; lookups verify the generation. The linked lists
//! inside a price level store the bare slot index, not the packed id.
//!
//! [`IdMap`] is a fixed-capacity, open-addressed table with backward-shift
//! deletion. It makes the duplicate-ClOrdID check allocation-free after
//! construction: an insert either finds an occupied slot or an empty one.
//! When the window is full the oldest key is evicted; deletion closes the
//! probe chain by shifting the following entries that need the hole, so the
//! table has no tombstones and never rebuilds.
//!
//! The table is sized at twice the window, so it stays at or below half load.
//! The keys (24 bytes, no `Option` tag) and the remembered state are parallel
//! arrays, and occupancy lives in a side bitmap: a probe's empty-slot test
//! reads the bitmap (L2-resident) instead of the key array. [`IdMap::new`] is
//! the only allocation.

use std::collections::VecDeque;
use std::fmt;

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

/// A 24-byte map key: the account and the 20 padded client-order-id bytes.
///
/// The key carries no `Option` discriminator. Occupancy lives in a side
/// bitmap, so every 20-byte value is representable — including a key whose
/// first byte is zero, which `from_padded_bytes` at a deserialization point
/// could produce without going through [`ClientOrderId::new`].
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RawKey {
    account: AccountId,
    cl_ord_id: [u8; ClientOrderId::LENGTH],
}

impl RawKey {
    /// The bytes of an unoccupied slot. Never compared: the bitmap decides
    /// occupancy, not the key bytes.
    const ZERO: Self = Self {
        account: 0,
        cl_ord_id: [0; ClientOrderId::LENGTH],
    };

    #[must_use]
    const fn new(account: AccountId, cl_ord_id: ClientOrderId) -> Self {
        Self {
            account,
            cl_ord_id: cl_ord_id.0,
        }
    }

    #[must_use]
    const fn client_order_id(self) -> ClientOrderId {
        ClientOrderId::from_padded_bytes(self.cl_ord_id)
    }
}

/// The bounded `(account, ClOrdID)` window.
///
/// The keys and the remembered state live in parallel arrays. A probe reads
/// the occupancy bitmap first and the 24-byte key only when the slot is
/// occupied; the 64-byte `Seen` is read only after a hit.
pub struct IdMap {
    keys: Vec<RawKey>,
    /// Bit `i` set iff `keys[i]` is occupied. 2,097,152 slots need 256 KiB,
    /// which stays in L2, so the empty-slot test does not touch the 48 MiB
    /// key array.
    occupied: Vec<u64>,
    seens: Vec<Seen>,
    order: VecDeque<RawKey>,
    len: usize,
    max_entries: usize,
}

impl IdMap {
    /// A table that remembers `capacity` client order ids.
    ///
    /// The slot count is twice the window, rounded up to a power of two, so
    /// the table stays at or below half load. That leaves every probe short
    /// and makes backward-shift deletion terminate at the first empty slot.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(2);
        // **Two** slots per window entry, rounded up, not one. The window's
        // live entries occupy at most half the table, so linear probing stays
        // short and a deletion always has an empty slot to stop at.
        let slots_len = capacity
            .saturating_add(1)
            .saturating_mul(2)
            .next_power_of_two();
        let occupied = vec![0_u64; slots_len.div_ceil(64)];
        Self {
            keys: vec![RawKey::ZERO; slots_len],
            occupied,
            seens: vec![Seen::default(); slots_len],
            order: VecDeque::with_capacity(capacity),
            len: 0,
            max_entries: capacity,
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
    #[must_use]
    pub fn get(&self, account: AccountId, cl_ord_id: ClientOrderId) -> Option<Seen> {
        let key = RawKey::new(account, cl_ord_id);
        let hash = hash(&key);
        let (found, _) = probe(&self.keys, &self.occupied, &key, hash);
        found.map(|index| self.seens[index])
    }

    /// Insert or replace an entry. Returns the previous value, if any.
    ///
    /// When the window is full, the oldest key is evicted first.
    pub fn insert(
        &mut self,
        account: AccountId,
        cl_ord_id: ClientOrderId,
        seen: Seen,
    ) -> Option<Seen> {
        let key = RawKey::new(account, cl_ord_id);
        // One hash per insert: the failed probe, the eviction's re-probe and
        // the insertion point all use it.
        let hash = hash(&key);
        let (found, index) = probe(&self.keys, &self.occupied, &key, hash);
        if let Some(index) = found {
            let previous = self.seens[index];
            self.seens[index] = seen;
            return Some(previous);
        }

        // The eviction shifted keys into the hole, so the empty slot found
        // above may have moved; probe again for the insertion point. The hash
        // is unchanged. A table that is still filling keeps the first slot.
        let index = if self.len >= self.max_entries {
            self.evict_oldest();
            let (found, index) = probe(&self.keys, &self.occupied, &key, hash);
            debug_assert!(found.is_none(), "a key just missed must not appear");
            index
        } else {
            index
        };
        debug_assert!(
            !is_occupied(&self.occupied, index),
            "the table must keep a free slot"
        );
        self.keys[index] = key;
        mark_occupied(&mut self.occupied, index);
        self.seens[index] = seen;
        self.len += 1;
        self.order.push_back(key);
        None
    }

    /// Replace the remembered state of an existing key.
    pub fn set(&mut self, account: AccountId, cl_ord_id: ClientOrderId, seen: Seen) -> bool {
        let key = RawKey::new(account, cl_ord_id);
        let hash = hash(&key);
        let (found, _) = probe(&self.keys, &self.occupied, &key, hash);
        if let Some(index) = found {
            self.seens[index] = seen;
            true
        } else {
            false
        }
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
            .filter_map(|key| {
                let cl_ord_id = key.client_order_id();
                self.get(key.account, cl_ord_id).map(|seen| SeenEntry {
                    account: key.account,
                    cl_ord_id,
                    seen,
                })
            })
            .collect()
    }

    /// Rebuild a window from snapshot entries.
    ///
    /// # Errors
    ///
    /// More entries than the configured capacity, or a repeated key.
    pub fn restore(entries: &[SeenEntry], capacity: usize) -> Result<Self, SnapshotError> {
        if entries.len() > capacity {
            return Err(SnapshotError::WindowTooSmall {
                entries: entries.len(),
                capacity,
            });
        }
        let mut map = Self::new(capacity);
        for entry in entries {
            if map
                .insert(entry.account, entry.cl_ord_id, entry.seen)
                .is_some()
            {
                return Err(SnapshotError::Corrupt(format!(
                    "idempotency window repeats account {} / {}",
                    entry.account, entry.cl_ord_id
                )));
            }
        }
        Ok(map)
    }

    fn evict_oldest(&mut self) {
        let key = self.order.pop_front().expect("order tracks every live key");
        let hash = hash(&key);
        let (found, _) = probe(&self.keys, &self.occupied, &key, hash);
        let index = found.expect("a key in order is in the table");
        remove_at(&mut self.keys, &mut self.seens, &mut self.occupied, index);
        self.len -= 1;
    }
}

/// Delete the entry at `index` and close the probe chain behind it.
///
/// Open addressing cannot leave a hole: a later key whose probe path crosses
/// this slot would stop at the hole and look absent. Backward-shift deletion
/// moves each following entry whose natural bucket lies on the path into the
/// hole, so the chain stays contiguous and no tombstone is needed. The table
/// is at most half full, so the scan always reaches an empty slot.
fn remove_at(keys: &mut [RawKey], seens: &mut [Seen], occupied: &mut [u64], index: usize) {
    debug_assert_eq!(keys.len(), seens.len());
    let mask = keys.len() - 1;
    let mut hole = index;
    let mut next = (hole + 1) & mask;
    for _ in 0..keys.len() {
        if !is_occupied(occupied, next) {
            break;
        }
        let natural = hash(&keys[next]) & mask;
        // Does the probe path from `natural` to `next` pass through `hole`?
        // When the path wraps past the end of the array, `hole` is on it
        // exactly when `natural <= hole && natural > next`.
        let should_move = if next > hole {
            natural <= hole || natural > next
        } else {
            natural <= hole && natural > next
        };
        if should_move {
            keys[hole] = keys[next];
            seens[hole] = seens[next];
            mark_occupied(occupied, hole);
            hole = next;
        }
        next = (next + 1) & mask;
    }
    mark_empty(occupied, hole);
    keys[hole] = RawKey::ZERO;
    seens[hole] = Seen::default();
}

fn probe(keys: &[RawKey], occupied: &[u64], key: &RawKey, hash: usize) -> (Option<usize>, usize) {
    let mask = keys.len() - 1;
    let mut index = hash & mask;
    for _ in 0..keys.len() {
        if !is_occupied(occupied, index) {
            return (None, index);
        }
        if keys[index] == *key {
            return (Some(index), index);
        }
        index = (index + 1) & mask;
    }
    // The table is at most half full, so the loop always meets an empty slot.
    (None, 0)
}

#[inline(always)]
fn is_occupied(occupied: &[u64], index: usize) -> bool {
    (occupied[index >> 6] >> (index & 63)) & 1 != 0
}

#[inline(always)]
fn mark_occupied(occupied: &mut [u64], index: usize) {
    occupied[index >> 6] |= 1_u64 << (index & 63);
}

#[inline(always)]
fn mark_empty(occupied: &mut [u64], index: usize) {
    occupied[index >> 6] &= !(1_u64 << (index & 63));
}

/// Deterministic 64-bit mix of the 24 key bytes.
///
/// Three little-endian words (account low, then the id in two halves) run
/// through three multiply/xor-shift rounds. It replaces a 24-byte serial
/// FNV-1a (24 dependent multiplies plus a three-round finalizer) with eight
/// dependent multiplies, and stays a pure function of the bytes: every member
/// hashes the same way.
#[inline(always)]
fn hash(key: &RawKey) -> usize {
    let mut head = [0_u8; 8];
    head[..4].copy_from_slice(&key.account.to_le_bytes());
    head[4..].copy_from_slice(&key.cl_ord_id[..4]);
    let w0 = u64::from_le_bytes(head);
    let w1 = u64::from_le_bytes(key.cl_ord_id[4..12].try_into().expect("eight bytes"));
    let w2 = u64::from_le_bytes(key.cl_ord_id[12..20].try_into().expect("eight bytes"));

    let mut hash = w0.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    hash = (hash ^ w1).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ w2).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^= hash >> 30;
    hash = hash.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash ^= hash >> 27;
    hash = hash.wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^= hash >> 31;
    usize::try_from(hash).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn cl(value: &str) -> ClientOrderId {
        value.parse().expect("cl ord id")
    }

    fn seen(order: u32, state: SeenState) -> Seen {
        Seen {
            order_id: pack(1, order),
            state,
            ..Seen::default()
        }
    }

    /// `count` keys whose natural bucket is `bucket` in a table of
    /// `slots_len` slots.
    fn keys_at_bucket(slots_len: usize, bucket: usize, count: usize) -> Vec<ClientOrderId> {
        let mask = slots_len - 1;
        let mut keys = Vec::with_capacity(count);
        for index in 0..1_000_000 {
            let id = cl(&format!("K{index:019}"));
            if hash(&RawKey::new(1, id)) & mask == bucket {
                keys.push(id);
                if keys.len() == count {
                    return keys;
                }
            }
        }
        panic!("no {count} keys hash to bucket {bucket} of {slots_len}");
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
        assert_eq!(7, generation_of(pack(7, 1234)));
        assert_eq!(1234, slot_of(pack(7, 1234)));
        assert_ne!(EMPTY_ORDER_ID, pack(MAX_GENERATION, SLOT_MASK));
        assert_eq!(1, next_generation(0));
        assert_eq!(1, next_generation(MAX_GENERATION));
        assert_eq!(2, next_generation(1));
    }

    #[test]
    fn the_window_finds_and_updates_entries() {
        let mut map = IdMap::new(8);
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
        let mut map = IdMap::new(3);
        for index in 0..3 {
            let id = cl(&format!("C-{index}"));
            let seen = seen(index, SeenState::Active);
            map.insert(1, id, seen);
        }
        assert_eq!(3, map.len());
        map.insert(1, cl("C-3"), seen(3, SeenState::Active));
        assert_eq!(3, map.len());
        assert!(map.get(1, cl("C-0")).is_none());
        assert!(map.get(1, cl("C-3")).is_some());
    }

    #[test]
    fn the_window_never_exceeds_its_capacity() {
        let window = 64;
        let mut map = IdMap::new(window);
        for index in 0..(window * 10) {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index as u32, SeenState::Active),
            );
            assert!(map.len() <= window, "window grew past {window}");
        }
        assert_eq!(window, map.len());
        assert!(map.keys.len() >= window * 2, "the table keeps half-load");
    }

    #[test]
    fn a_duplicate_updates_in_place() {
        let mut map = IdMap::new(8);
        let first = seen(1, SeenState::Active);
        let second = seen(2, SeenState::Canceled);
        assert!(map.insert(1, cl("DUP"), first).is_none());
        assert_eq!(Some(first), map.insert(1, cl("DUP"), second));
        assert_eq!(1, map.len());
        assert_eq!(Some(second), map.get(1, cl("DUP")));
    }

    #[test]
    fn a_deleted_slot_does_not_hide_a_later_key() {
        // The migration this replaced cleared a scanned old-table slot to an
        // empty slot, so a colliding key further down the same cluster became
        // invisible. Backward-shift deletion must keep the chain contiguous.
        let mut map = IdMap::new(8);
        let slots_len = map.keys.len();
        let keys = keys_at_bucket(slots_len, 7, 2);
        assert!(map.insert(1, keys[0], seen(1, SeenState::Active)).is_none());
        assert!(map.insert(1, keys[1], seen(2, SeenState::Active)).is_none());
        assert_eq!(RawKey::new(1, keys[0]), map.keys[7]);
        assert_eq!(RawKey::new(1, keys[1]), map.keys[8]);

        // Fill the remaining six entries, then evict the first key.
        for index in 0..6 {
            map.insert(
                1,
                cl(&format!("F{index}")),
                seen(10 + index, SeenState::Active),
            );
        }
        assert_eq!(8, map.len());
        map.evict_oldest();
        assert_eq!(7, map.len());
        assert!(map.get(1, keys[0]).is_none());
        assert_eq!(Some(seen(2, SeenState::Active)), map.get(1, keys[1]));
    }

    #[test]
    fn backward_shift_wraps_at_the_end_of_the_table() {
        let mut map = IdMap::new(8);
        let slots_len = map.keys.len();
        let keys = keys_at_bucket(slots_len, slots_len - 1, 2);
        assert!(map.insert(1, keys[0], seen(1, SeenState::Active)).is_none());
        assert!(map.insert(1, keys[1], seen(2, SeenState::Active)).is_none());
        assert_eq!(RawKey::new(1, keys[0]), map.keys[slots_len - 1]);
        assert_eq!(RawKey::new(1, keys[1]), map.keys[0]);

        for index in 0..6 {
            map.insert(
                1,
                cl(&format!("F{index}")),
                seen(10 + index, SeenState::Active),
            );
        }
        map.evict_oldest();
        assert!(map.get(1, keys[1]).is_some(), "the wrapped key vanished");
    }

    #[test]
    fn evictions_match_a_reference_window() {
        let window = 100;
        let mut map = IdMap::new(window);
        let mut reference = HashMap::new();
        let mut order = VecDeque::new();
        for index in 0..5_000_u32 {
            let id = cl(&format!("K{index:019}"));
            let state = seen(index, SeenState::Active);
            map.insert(1, id, state);
            reference.insert(id, state);
            order.push_back(id);
            if order.len() > window {
                let evicted = order.pop_front().expect("evicted");
                reference.remove(&evicted);
                assert!(
                    map.get(1, evicted).is_none(),
                    "evicted {evicted} is still visible"
                );
            }
            assert_eq!(map.len(), reference.len());
            if index % 97 == 0 {
                for (id, state) in &reference {
                    assert_eq!(Some(*state), map.get(1, *id), "live key {id}");
                }
            }
        }
        for (id, state) in &reference {
            assert_eq!(Some(*state), map.get(1, *id), "live key {id}");
        }
    }

    #[test]
    fn the_snapshot_is_the_live_window_in_order() {
        let window = 64;
        let mut map = IdMap::new(window);
        let total = 200_u32;
        for index in 0..total {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Active),
            );
        }
        let snapshot = map.snapshot();
        assert_eq!(window, snapshot.len());
        let first = total - window as u32;
        for (offset, entry) in snapshot.iter().enumerate() {
            let index = first + offset as u32;
            assert_eq!(1, entry.account);
            assert_eq!(cl(&format!("K{index:019}")), entry.cl_ord_id);
            assert_eq!(seen(index, SeenState::Active), entry.seen);
        }
    }

    #[test]
    fn restore_rebuilds_the_window_and_refuses_a_repeated_key() {
        let entry = SeenEntry {
            account: 1,
            cl_ord_id: cl("DUP"),
            seen: seen(1, SeenState::Active),
        };
        let map = IdMap::restore(&[entry], 8).expect("restored");
        assert_eq!(Some(entry.seen), map.get(1, entry.cl_ord_id));

        let error = match IdMap::restore(&[entry, entry], 8) {
            Ok(_) => panic!("duplicate key was accepted"),
            Err(error) => error,
        };
        assert!(matches!(error, SnapshotError::Corrupt(_)));
    }

    #[test]
    fn a_zero_first_byte_is_a_key_like_any_other() {
        // `from_padded_bytes` bypasses `ClientOrderId::new` at four
        // deserialization points. A snapshot or a malformed frame can
        // therefore carry a zero first byte, and the map must not read that
        // as "empty": occupancy is the side bitmap's job.
        let zero = ClientOrderId::from_padded_bytes([0; ClientOrderId::LENGTH]);
        let mut map = IdMap::new(8);
        let first = seen(1, SeenState::Active);
        assert!(map.insert(7, zero, first).is_none());
        assert_eq!(Some(first), map.get(7, zero));
        assert_eq!(1, map.len());

        // A neighbour that differs only in its first byte hashes and probes
        // independently.
        let mut bytes = [0; ClientOrderId::LENGTH];
        bytes[0] = 1;
        let near = ClientOrderId::from_padded_bytes(bytes);
        assert!(map.get(7, near).is_none());
        assert!(map.insert(7, near, first).is_none());
        assert_eq!(Some(first), map.get(7, near));
        assert_eq!(Some(first), map.get(7, zero));
    }

    #[test]
    fn the_occupancy_bitmap_matches_the_live_entries() {
        let window = 64;
        let mut map = IdMap::new(window);
        for index in 0..1_000_u32 {
            map.insert(
                1,
                cl(&format!("K{index:019}")),
                seen(index, SeenState::Active),
            );
            let bits: u32 = map.occupied.iter().map(|word| word.count_ones()).sum();
            assert_eq!(map.len() as u32, bits, "bitmap and live count diverge");
        }
        for key in &map.order {
            let hash = hash(key);
            let (found, _) = probe(&map.keys, &map.occupied, key, hash);
            let index = found.expect("a live key is reachable");
            assert!(is_occupied(&map.occupied, index));
        }
    }
}
