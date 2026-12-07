//! go-dep-file: golang.org/x/time@v0.15.0 rate/rate.go
//!
//! Package rate provides a rate limiter: the token bucket `Limiter` of `golang.org/x/time/rate`
//! as TiDB uses it (`variable.GlobalSlowLogRateLimiter`, the slow log rate limit
//! `tidb_slow_log_max_per_sec`, D14.2). Only the methods TiDB reaches are ported: `NewLimiter`,
//! `Limit`, `Burst`, `Allow` / `AllowN`, `SetLimit(At)`, `SetBurst(At)` and the bucket
//! arithmetic behind them (`reserveN`, `advance`, `durationFromTokens`, `tokensFromDuration`).
//! `Wait`, `Reserve` and `Reservation.Cancel` have no caller in TiDB.
//!
//! Times are monotonic instants ([`Instant`], Go's monotonic reading of `time.Now()`); Go's
//! zero `time.Time` (the `last` / `lastEvent` of a new limiter) is `None`, and `t.Sub(zero)`
//! saturates at the maximum `Duration` as Go's does.

// Go names for the package-level values (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::time::Instant;

use parking_lot::Mutex;

use crate::gostd::time::{Duration, SECOND, duration_seconds};

/// Limit defines the maximum frequency of some events.
/// Limit is represented as number of events per second.
/// A zero Limit allows no events.
pub type Limit = f64;

/// Inf is the infinite rate limit; it allows all events (even if burst is zero).
pub const Inf: Limit = f64::MAX;

/// InfDuration is the duration returned by Delay when a Reservation is not OK.
pub const InfDuration: Duration = i64::MAX;

/// The mutable state of a [`Limiter`] (the fields `mu` guards).
// glue: the fields of Limiter behind its mutex
#[derive(Debug)]
struct LimiterState {
    limit: Limit,
    burst: i64,
    tokens: f64,
    /// last is the last time the limiter's tokens field was updated
    last: Option<Instant>,
    /// lastEvent is the latest time of a rate-limited event (past or future)
    last_event: Option<Instant>,
}

/// A Limiter controls how frequently events are allowed to happen.
/// It implements a "token bucket" of size b, initially full and refilled
/// at rate r tokens per second.
/// Informally, in any large enough time interval, the Limiter limits the
/// rate to r tokens per second, with a maximum burst size of b events.
/// As a special case, if r == Inf (the infinite rate), b is ignored.
///
/// The zero value is a valid Limiter, but it will reject all events.
/// Use NewLimiter to create non-zero Limiters.
///
/// Limiter has three main methods, Allow, Reserve, and Wait.
/// Most callers should use Wait.
///
/// Each of the three methods consumes a single token.
/// They differ in their behavior when no token is available.
/// If no token is available, Allow returns false.
#[derive(Debug)]
pub struct Limiter {
    mu: Mutex<LimiterState>,
}

/// A Reservation holds information about events that are permitted by a Limiter to happen
/// after a delay. (Only what `AllowN` reads: no caller cancels a reservation.)
#[derive(Debug)]
struct Reservation {
    ok: bool,
    #[allow(dead_code)]
    tokens: i64,
    #[allow(dead_code)]
    time_to_act: Option<Instant>,
    /// This is the Limit at reservation time, it can change later.
    #[allow(dead_code)]
    limit: Limit,
}

/// NewLimiter returns a new Limiter that allows events up to rate r and permits
/// bursts of at most b tokens.
// go-dep: golang.org/x/time/rate.NewLimiter L1 (Go int is i64, M-INT)
pub fn new_limiter(r: Limit, b: i64) -> Limiter {
    Limiter {
        mu: Mutex::new(LimiterState {
            limit: r,
            burst: b,
            tokens: b as f64,
            last: None,
            last_event: None,
        }),
    }
}

impl Limiter {
    /// Limit returns the maximum overall event rate.
    // go-dep: golang.org/x/time/rate.Limiter.Limit L1
    pub fn limit(&self) -> Limit {
        self.mu.lock().limit
    }

    /// Burst returns the maximum burst size. Burst is the maximum number of tokens
    /// that can be consumed in a single call to Allow, Reserve, or Wait, so higher
    /// Burst values allow more events to happen at once.
    /// A zero Burst allows no events, unless limit == Inf.
    // go-dep: golang.org/x/time/rate.Limiter.Burst L1
    pub fn burst(&self) -> i64 {
        self.mu.lock().burst
    }

    /// Allow reports whether an event may happen now.
    // go-dep: golang.org/x/time/rate.Limiter.Allow L1
    pub fn allow(&self) -> bool {
        self.allow_n(Instant::now(), 1)
    }

    /// AllowN reports whether n events may happen at time t.
    /// Use this method if you intend to drop / skip events that exceed the rate limit.
    /// Otherwise use Reserve or Wait.
    // go-dep: golang.org/x/time/rate.Limiter.AllowN L1
    pub fn allow_n(&self, t: Instant, n: i64) -> bool {
        self.reserve_n(t, n, 0).ok
    }

    /// SetLimit is shorthand for SetLimitAt(time.Now(), newLimit).
    // go-dep: golang.org/x/time/rate.Limiter.SetLimit L1
    pub fn set_limit(&self, new_limit: Limit) {
        self.set_limit_at(Instant::now(), new_limit);
    }

    /// SetLimitAt sets a new Limit for the limiter. The new Limit, and Burst, may be violated
    /// or underutilized by those which reserved (using Reserve or Wait) but did not yet act
    /// before SetLimitAt was called.
    // go-dep: golang.org/x/time/rate.Limiter.SetLimitAt L1
    pub fn set_limit_at(&self, t: Instant, new_limit: Limit) {
        let mut lim = self.mu.lock();

        let tokens = lim.advance(t);

        lim.last = Some(t);
        lim.tokens = tokens;
        lim.limit = new_limit;
    }

    /// SetBurst is shorthand for SetBurstAt(time.Now(), newBurst).
    // go-dep: golang.org/x/time/rate.Limiter.SetBurst L1
    pub fn set_burst(&self, new_burst: i64) {
        self.set_burst_at(Instant::now(), new_burst);
    }

    /// SetBurstAt sets a new burst size for the limiter.
    // go-dep: golang.org/x/time/rate.Limiter.SetBurstAt L1
    pub fn set_burst_at(&self, t: Instant, new_burst: i64) {
        let mut lim = self.mu.lock();

        let tokens = lim.advance(t);

        lim.last = Some(t);
        lim.tokens = tokens;
        lim.burst = new_burst;
    }

    /// reserveN is a helper method for AllowN, ReserveN, and WaitN.
    /// maxFutureReserve specifies the maximum reservation wait duration allowed.
    /// reserveN returns Reservation, not *Reservation, to avoid allocation in AllowN and WaitN.
    // go-dep: golang.org/x/time/rate.Limiter.reserveN L1
    fn reserve_n(&self, t: Instant, n: i64, max_future_reserve: Duration) -> Reservation {
        let mut lim = self.mu.lock();

        if lim.limit == Inf {
            return Reservation {
                ok: true,
                tokens: n,
                time_to_act: Some(t),
                limit: 0.0,
            };
        }

        let mut tokens = lim.advance(t);

        // Calculate the remaining number of tokens resulting from the request.
        tokens -= n as f64;

        // Calculate the wait duration
        let mut wait_duration: Duration = 0;
        if tokens < 0.0 {
            wait_duration = duration_from_tokens(lim.limit, -tokens);
        }

        // Decide result
        let ok = n <= lim.burst && wait_duration <= max_future_reserve;

        // Prepare reservation
        let mut r = Reservation {
            ok,
            tokens: 0,
            time_to_act: None,
            limit: lim.limit,
        };
        if ok {
            r.tokens = n;
            // `t.Add(waitDuration)`: an instant beyond the clock's range is not
            // representable; no caller reserves into the future (AllowN waits 0).
            r.time_to_act = t.checked_add(std::time::Duration::from_nanos(wait_duration as u64));

            // Update state
            lim.last = Some(t);
            lim.tokens = tokens;
            lim.last_event = r.time_to_act;
        }

        r
    }
}

impl LimiterState {
    /// advance calculates and returns an updated number of tokens for lim
    /// resulting from the passage of time.
    /// lim is not changed.
    /// advance requires that lim.mu is held.
    // go-dep: golang.org/x/time/rate.Limiter.advance L1
    fn advance(&self, t: Instant) -> f64 {
        // `last := lim.last; if t.Before(last) { last = t }; elapsed := t.Sub(last)`: the
        // zero time is before every instant, so the elapsed time saturates.
        let elapsed: Duration = match self.last {
            None => i64::MAX,
            Some(last) => {
                let d = t.saturating_duration_since(last);
                i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
            }
        };
        // Calculate the new number of tokens, due to time that passed.
        let delta = tokens_from_duration(self.limit, elapsed);
        let mut tokens = self.tokens + delta;
        let burst = self.burst as f64;
        if tokens > burst {
            tokens = burst;
        }
        tokens
    }
}

/// durationFromTokens is a unit conversion function from the number of tokens to the duration
/// of time it takes to accumulate them at a rate of limit tokens per second.
// go-dep: golang.org/x/time/rate.Limit.durationFromTokens L1
fn duration_from_tokens(limit: Limit, tokens: f64) -> Duration {
    if limit <= 0.0 {
        return InfDuration;
    }

    let duration = (tokens / limit) * SECOND as f64;

    // Cap the duration to the maximum representable int64 value, to avoid overflow.
    if duration > i64::MAX as f64 {
        return InfDuration;
    }

    // `time.Duration(duration)`: a float conversion of an in-range value.
    duration as Duration
}

/// tokensFromDuration is a unit conversion function from a time duration to the number of
/// tokens which could be accumulated during that duration at a rate of limit tokens per second.
// go-dep: golang.org/x/time/rate.Limit.tokensFromDuration L1
fn tokens_from_duration(limit: Limit, d: Duration) -> f64 {
    if limit <= 0.0 {
        return 0.0;
    }
    duration_seconds(d) * limit
}

#[cfg(test)]
mod tests {
    use std::time::Duration as StdDuration;

    use super::*;

    /// `TestSlowLogMaxPerSec`'s limiter part (`pkg/executor/adapter_test.go`): after the
    /// clamped `1000000`, `SET GLOBAL tidb_slow_log_max_per_sec = 2` (`SetLimit(2)`,
    /// `SetBurst(2)`) allows two events at once, then none; with `Inf` every event.
    #[test]
    fn limiter_allows_burst_then_rejects() {
        let lim = new_limiter(Inf, 1);
        let t0 = Instant::now();
        lim.set_limit_at(t0, 1_000_000.0);
        lim.set_burst_at(t0, 1_000_000);
        let t = t0 + StdDuration::from_millis(10);
        lim.set_limit_at(t, 2.0);
        lim.set_burst_at(t, 2);
        assert!(lim.allow_n(t, 1));
        assert!(lim.allow_n(t, 1));
        assert!(!lim.allow_n(t, 1));
        assert_eq!(lim.limit(), 2.0);
        assert_eq!(lim.burst(), 2);
        let t0 = t;
        // Half a second later one token is back.
        let t1 = t0 + StdDuration::from_millis(500);
        assert!(lim.allow_n(t1, 1));
        assert!(!lim.allow_n(t1, 1));
        lim.set_limit_at(t1, Inf);
        for _ in 0..3 {
            assert!(lim.allow_n(t1, 1));
        }
    }

    /// Cases of x/time's `TestLimiterBurst1` / `TestSimultaneousRequests` shape: a limit of
    /// 10 per second with a burst of 1 allows one event per 100 ms; more than the burst is
    /// never allowed; a zero limit allows the burst and nothing after.
    #[test]
    fn limiter_refills_at_its_rate() {
        let t0 = Instant::now();
        let lim = new_limiter(10.0, 1);
        assert!(lim.allow_n(t0, 1));
        assert!(!lim.allow_n(t0 + StdDuration::from_millis(50), 1));
        assert!(lim.allow_n(t0 + StdDuration::from_millis(100), 1));
        assert!(!lim.allow_n(t0 + StdDuration::from_millis(100), 2));

        let zero = new_limiter(0.0, 1);
        assert!(zero.allow_n(t0, 1));
        assert!(!zero.allow_n(t0 + StdDuration::from_secs(10), 1));

        let inf = new_limiter(Inf, 0);
        assert!(inf.allow_n(t0, 5));

        // From the initial `NewLimiter(Inf, 1)`, SetLimit(2) and SetBurst(2) keep one token:
        // the bucket is advanced (and capped at the old burst) before the burst changes.
        let lim = new_limiter(Inf, 1);
        lim.set_limit_at(t0, 2.0);
        lim.set_burst_at(t0, 2);
        assert!(lim.allow_n(t0, 1));
        assert!(!lim.allow_n(t0, 1));
    }

    /// An instant before the limiter's last update does not add tokens (`t.Before(last)`).
    #[test]
    fn limiter_time_going_back_adds_nothing() {
        let t0 = Instant::now() + StdDuration::from_secs(1);
        let lim = new_limiter(1.0, 1);
        assert!(lim.allow_n(t0, 1));
        assert!(!lim.allow_n(t0 - StdDuration::from_millis(500), 1));
    }
}
