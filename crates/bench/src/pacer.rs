//! The absolute send schedule shared by the bench clients.
//!
//! Each order has a deadline, `start + ordinal * interval`. A turn may find
//! several deadlines already past; the pacer hands them over together and
//! reports how late the first one was. A client that cannot keep up therefore
//! shows the queueing as `late_orders`, instead of silently lowering the
//! offered rate.

use std::time::{Duration, Instant};

/// How many orders a turn may hand over.
///
/// A long stall (a stopped process, a GC pause) must not turn into one
/// enormous burst that hides itself in the next sample.
pub const MAX_SENDS_PER_TURN: u64 = 4_096;

/// What one turn owes the sender.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Due {
    /// Orders whose deadline has passed (bounded by `MAX_SENDS_PER_TURN`).
    pub count: u64,
    /// How late the first of them is; zero when the schedule is ahead.
    pub lateness: Duration,
}

/// The open-loop schedule.
#[derive(Debug)]
pub struct Pacer {
    interval: Option<Duration>,
    next_due: Instant,
    total: u64,
    issued: u64,
    max_per_turn: u64,
    first_send: Option<Instant>,
    last_send: Option<Instant>,
}

impl Pacer {
    /// A pacer for `total` orders at `rate_per_second`; `0` means unlimited.
    #[must_use]
    pub fn new(rate_per_second: u64, total: u64, start: Instant) -> Self {
        Self {
            interval: (rate_per_second > 0)
                .then(|| Duration::from_nanos(1_000_000_000_u64 / rate_per_second)),
            next_due: start,
            total,
            issued: 0,
            max_per_turn: MAX_SENDS_PER_TURN,
            first_send: None,
            last_send: None,
        }
    }

    /// Replace the per-turn cap (tests and unusual clients only).
    pub fn set_max_per_turn(&mut self, count: u64) {
        self.max_per_turn = count.max(1);
    }

    /// The orders due at `now`, and how late the first is.
    ///
    /// The pacer counts them as issued. The caller must queue exactly
    /// `due.count` orders: an order is "sent" when it is handed to the socket
    /// buffer, which is the same point the RTT clock starts.
    pub fn due(&mut self, now: Instant) -> Due {
        if self.issued >= self.total {
            return Due::default();
        }
        let Some(interval) = self.interval else {
            let count = (self.total - self.issued).min(self.max_per_turn);
            self.note_issued(count, now);
            return Due {
                count,
                lateness: Duration::ZERO,
            };
        };

        let lateness = now.saturating_duration_since(self.next_due);
        let mut count = 0_u64;
        while count < self.max_per_turn && self.issued + count < self.total && self.next_due <= now
        {
            count += 1;
            self.next_due += interval;
        }
        if count > 0 {
            self.note_issued(count, now);
        }
        Due {
            count,
            lateness: if count > 0 { lateness } else { Duration::ZERO },
        }
    }

    fn note_issued(&mut self, count: u64, now: Instant) {
        if count == 0 {
            return;
        }
        self.issued = self.issued.saturating_add(count);
        if self.first_send.is_none() {
            self.first_send = Some(now);
        }
        self.last_send = Some(now);
    }

    /// Orders handed out so far.
    #[must_use]
    pub const fn issued(&self) -> u64 {
        self.issued
    }

    /// Whether every order has been handed out.
    #[must_use]
    pub const fn finished(&self) -> bool {
        self.issued >= self.total
    }

    /// The first and last send times, when anything was sent.
    #[must_use]
    pub fn window(&self) -> Option<(Instant, Instant)> {
        Some((self.first_send?, self.last_send?))
    }

    /// The send interval, when the rate is finite.
    #[must_use]
    pub const fn interval(&self) -> Option<Duration> {
        self.interval
    }

    /// How long until the next deadline, when finite; `None` when unlimited.
    #[must_use]
    pub fn time_to_next(&self, now: Instant) -> Option<Duration> {
        self.interval?;
        Some(self.next_due.saturating_duration_since(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_turn_issues_every_deadline_that_has_passed() {
        let start = Instant::now();
        let mut pacer = Pacer::new(1_000, 100, start);
        assert_eq!(1, pacer.due(start).count);
        let due = pacer.due(start + Duration::from_millis(3) + Duration::from_micros(500));
        assert_eq!(3, due.count);
        // The first order of this turn was due at 1 ms, so it is 2.5 ms late.
        assert_eq!(Duration::from_micros(2_500), due.lateness);
        assert_eq!(4, pacer.issued());
    }

    #[test]
    fn the_per_turn_cap_keeps_late_orders_late() {
        let start = Instant::now();
        let mut pacer = Pacer::new(1_000_000, 10_000, start);
        pacer.set_max_per_turn(4);
        let due = pacer.due(start + Duration::from_millis(10));
        assert_eq!(4, due.count);
        assert!(due.lateness > Duration::ZERO);
        assert_eq!(4, pacer.issued());
        // The rest stay due; the next turn does not rewind the schedule.
        assert_eq!(4, pacer.due(start + Duration::from_millis(10)).count);
    }

    #[test]
    fn unlimited_hands_out_a_bounded_batch_without_lateness() {
        let start = Instant::now();
        let mut pacer = Pacer::new(0, 10, start);
        pacer.set_max_per_turn(4);
        let due = pacer.due(start);
        assert_eq!(4, due.count);
        assert_eq!(Duration::ZERO, due.lateness);
        assert_eq!(4, pacer.due(start).count);
        assert_eq!(2, pacer.due(start).count);
        assert!(pacer.finished());
    }

    #[test]
    fn the_window_is_the_sends_not_the_drain() {
        let start = Instant::now();
        let mut pacer = Pacer::new(1_000, 3, start);
        pacer.due(start);
        pacer.due(start + Duration::from_millis(2));
        let (first, last) = pacer.window().expect("window");
        assert_eq!(start, first);
        assert_eq!(start + Duration::from_millis(2), last);
    }
}
