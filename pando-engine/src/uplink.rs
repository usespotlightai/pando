//! Bounds how many segment uploads of one store run at once on this host, and adapts the bound
//! to the link: it grows while uploads that fill it finish within [`TARGET`] for a full segment, and halves
//! when one takes longer or fails. A slow link so settles at a few uploads that each finish
//! well within the store's request timeout, and a fast one at as many as it carries. Uploads
//! for a branch that someone waits on go first.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;

use crate::packer::SEG_MAX;

/// The uploads at once before any finished.
pub(crate) const START: usize = 8;
/// The fewest uploads at once the bound falls to.
pub(crate) const MIN: usize = 4;
/// The most uploads at once the bound grows to.
pub(crate) const MAX: usize = 128;
/// How long the upload of a full segment may take before the bound halves.
pub(crate) const TARGET: Duration = Duration::from_secs(20);
/// How long an upload of any size may take before the bound halves.
const TARGET_FLOOR: Duration = Duration::from_secs(5);
/// How often a waiter that let another go first looks again while a slot is free: whether a
/// waiter is urgent changes with no wake-up, so waiters may each have seen another first.
const RECHECK: Duration = Duration::from_millis(100);

/// Whether someone waits on the upload now.
pub(crate) type Urgency = Arc<dyn Fn() -> bool + Send + Sync>;

struct State {
    limit: usize,
    busy: usize,
    grown: usize,
    halved: Option<Instant>,
    filled: u64,
    next: u64,
    waiting: Vec<(u64, Urgency)>,
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State")
            .field("limit", &self.limit)
            .field("busy", &self.busy)
            .field("waiting", &self.waiting.len())
            .finish_non_exhaustive()
    }
}

/// The segment uploads of one store on this host.
#[derive(Debug)]
pub(crate) struct Uplink {
    state: Mutex<State>,
    changed: Notify,
}

/// One admitted upload; dropping it lets the next one in.
#[derive(Debug)]
pub(crate) struct Slot {
    uplink: Arc<Uplink>,
    started: Instant,
    filled: u64,
}

struct Waiting<'a> {
    uplink: &'a Uplink,
    token: u64,
}

impl Default for Uplink {
    fn default() -> Uplink {
        Uplink {
            state: Mutex::new(State {
                limit: START,
                busy: 0,
                grown: 0,
                halved: None,
                filled: 0,
                next: 0,
                waiting: Vec::new(),
            }),
            changed: Notify::new(),
        }
    }
}

impl Uplink {
    /// Waits for a free upload. While `urgent` answers true, this one goes before every
    /// waiting upload for which it answers false; among uploads alike, the one that waited
    /// longest goes first.
    pub(crate) async fn enter(self: &Arc<Self>, urgent: Urgency) -> Slot {
        let token = {
            let mut s = self.state.lock();
            s.next += 1;
            let token = s.next;
            s.waiting.push((token, Arc::clone(&urgent)));
            token
        };
        let _waiting = Waiting { uplink: self, token };
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let deferred = {
                let mut s = self.state.lock();
                let mine = urgent();
                let ahead = |(t, u): &(u64, Urgency)| {
                    *t != token && {
                        let theirs = u();
                        (theirs && !mine) || (theirs == mine && *t < token)
                    }
                };
                if s.busy < s.limit && !s.waiting.iter().any(ahead) {
                    s.busy += 1;
                    let at = s.filled;
                    if s.busy >= s.limit {
                        s.filled += 1;
                    }
                    return Slot {
                        uplink: Arc::clone(self),
                        started: Instant::now(),
                        filled: at,
                    };
                }
                s.busy < s.limit
            };
            if deferred {
                tokio::select! {
                    () = changed => {}
                    () = tokio::time::sleep(RECHECK) => {}
                }
            } else {
                changed.await;
            }
        }
    }

    /// The uploads at once it admits now.
    pub(crate) fn limit(&self) -> usize {
        self.state.lock().limit
    }
}

impl Slot {
    /// Records that the upload of `bytes` finished, or failed, and lets the next one in. Only
    /// an upload during which the bound was full counts towards growing it: one that only ran
    /// beside fewer says nothing of what the link carries.
    pub(crate) fn done(self, bytes: usize, ok: bool) {
        let took = self.started.elapsed();
        let scaled = TARGET.as_nanos() * bytes as u128 / SEG_MAX as u128;
        let allowed = Duration::from_nanos(u64::try_from(scaled).unwrap_or(u64::MAX)).max(TARGET_FLOOR);
        let mut s = self.uplink.state.lock();
        if ok && took <= allowed {
            if s.filled == self.filled {
                return;
            }
            s.grown += 1;
            if s.grown >= s.limit {
                s.grown = 0;
                s.limit = (s.limit + 1).min(MAX);
            }
        } else if s.halved.is_none_or(|t| self.started >= t) {
            s.limit = (s.limit / 2).max(MIN);
            s.grown = 0;
            s.halved = Some(Instant::now());
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.uplink.state.lock().busy -= 1;
        self.uplink.changed.notify_waiters();
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.uplink.state.lock().waiting.retain(|(t, _)| *t != self.token);
        self.uplink.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    fn never() -> Urgency {
        Arc::new(|| false)
    }

    async fn upload(u: &Arc<Uplink>, bytes: usize, took: Duration, ok: bool) {
        let slot = u.enter(never()).await;
        tokio::time::sleep(took).await;
        slot.done(bytes, ok);
    }

    async fn hold_all(u: &Arc<Uplink>) -> Vec<Slot> {
        let mut held = Vec::new();
        for _ in 0..u.limit() {
            held.push(u.enter(never()).await);
        }
        held
    }

    async fn full_round(u: &Arc<Uplink>, took: Duration) {
        let held = hold_all(u).await;
        tokio::time::sleep(took).await;
        for s in held {
            s.done(SEG_MAX, true);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_bound_grows_while_uploads_that_fill_it_go_up_within_the_target() {
        let u = Arc::new(Uplink::default());
        full_round(&u, TARGET / 2).await;
        assert_eq!(u.limit(), START + 1);
        while u.limit() < MAX {
            full_round(&u, TARGET / 2).await;
        }
        full_round(&u, TARGET / 2).await;
        assert_eq!(u.limit(), MAX);
    }

    #[tokio::test(start_paused = true)]
    async fn uploads_that_never_fill_the_bound_do_not_grow_it() {
        let u = Arc::new(Uplink::default());
        for _ in 0..1000 {
            upload(&u, SEG_MAX, TARGET / 2, true).await;
        }
        assert_eq!(u.limit(), START);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_or_failed_upload_halves_the_bound_down_to_the_least() {
        let u = Arc::new(Uplink::default());
        while u.limit() < 4 * START {
            full_round(&u, TARGET / 2).await;
        }
        upload(&u, SEG_MAX, TARGET * 2, true).await;
        assert_eq!(u.limit(), 2 * START);
        upload(&u, SEG_MAX, Duration::from_secs(1), false).await;
        assert_eq!(
            u.limit(),
            START,
            "an upload that started after a halving halves again"
        );
        upload(&u, SEG_MAX, TARGET * 2, true).await;
        upload(&u, SEG_MAX, TARGET * 2, true).await;
        assert_eq!(u.limit(), MIN);
    }

    #[tokio::test(start_paused = true)]
    async fn a_small_upload_is_not_slow_for_its_latency_alone() {
        let u = Arc::new(Uplink::default());
        upload(&u, 4096, TARGET_FLOOR / 2, true).await;
        assert_eq!(u.limit(), START);
        upload(&u, 4096, TARGET_FLOOR * 2, true).await;
        assert_eq!(u.limit(), START / 2);
    }

    #[tokio::test(start_paused = true)]
    async fn uploads_that_started_before_a_halving_do_not_halve_it_again() {
        let u = Arc::new(Uplink::default());
        let held = hold_all(&u).await;
        tokio::time::sleep(TARGET * 2).await;
        for s in held {
            s.done(SEG_MAX, true);
        }
        assert_eq!(u.limit(), START / 2, "one slow round halves the bound once");
    }

    async fn order_of(u: &Arc<Uplink>, hurry_after_waiting: bool) -> Vec<&'static str> {
        let held = hold_all(u).await;
        let hurry = Arc::new(AtomicBool::new(!hurry_after_waiting));
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        let h = Arc::clone(&hurry);
        let checkpoint: Urgency = Arc::new(move || h.load(Ordering::SeqCst));
        for (name, urgent) in [("background", never()), ("checkpoint", checkpoint)] {
            let (u, order) = (Arc::clone(u), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let slot = u.enter(urgent).await;
                order.lock().push(name);
                tokio::time::sleep(Duration::from_secs(1)).await;
                drop(slot);
            }));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        hurry.store(true, Ordering::SeqCst);
        let mut held = held.into_iter();
        drop(held.next());
        tokio::time::sleep(Duration::from_secs(5)).await;
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        order.lock().clone()
    }

    #[tokio::test(start_paused = true)]
    async fn an_urgent_upload_goes_before_one_that_waited_longer() {
        let u = Arc::new(Uplink::default());
        assert_eq!(order_of(&u, false).await, ["checkpoint", "background"]);
    }

    #[tokio::test(start_paused = true)]
    async fn uploads_alike_go_in_the_order_they_came() {
        let u = Arc::new(Uplink::default());
        let held = hold_all(&u).await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        for n in 0..4 {
            let (u, order) = (Arc::clone(&u), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let slot = u.enter(never()).await;
                order.lock().push(n);
                tokio::time::sleep(Duration::from_secs(1)).await;
                drop(slot);
            }));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut held = held.into_iter();
        drop(held.next());
        tokio::time::sleep(Duration::from_secs(10)).await;
        drop(held);
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(*order.lock(), [0, 1, 2, 3]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_upload_that_becomes_urgent_while_it_waits_goes_first() {
        let u = Arc::new(Uplink::default());
        assert_eq!(order_of(&u, true).await, ["checkpoint", "background"]);
    }
}
