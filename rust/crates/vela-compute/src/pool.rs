//! Work on many units with several threads, and take the results in order.
//!
//! How many threads are worth it depends on the machine, on its load and on the
//! work, so it is measured. `n` threads need `r / n` for what takes one thread
//! `r`, and another one saves `r / (n * (n + 1))` of it. It starts once that is
//! twice what starting a thread has cost lately, which includes the caches that
//! it begins without. A busy machine takes longer to start one and gets fewer. Threads take one unit after the other, so that slow
//! cores get fewer of them.

use std::collections::{BTreeMap, VecDeque};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

/// An average that follows what was measured last.
struct Average(AtomicU64);
impl Average {
    /// Threads may lose the value of another one, which does not matter.
    fn add(&self, x: u64) {
        let old = self.0.load(Relaxed);
        self.0.store(old - old / 4 + x / 4, Relaxed);
    }
    fn get(&self) -> u64 {
        self.0.load(Relaxed)
    }
}
fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

/// What a thread costs until it is as fast as the others, in nanoseconds.
static START: Average = Average(AtomicU64::new(100_000));

/// How long one kind of work takes in this process.
pub struct Speed(Average);
impl Speed {
    const SCALE: u64 = 1024;
    /// `nanos` is a first guess for `SCALE` units of weight.
    #[must_use]
    pub const fn new(nanos: u64) -> Self {
        Self(Average(AtomicU64::new(nanos)))
    }
    fn time(&self, weight: u64) -> u64 {
        self.0.get().saturating_mul(weight) / Self::SCALE
    }
    fn add(&self, weight: u64, nanos: u64) {
        if let Some(x) = nanos.saturating_mul(Self::SCALE).checked_div(weight) {
            self.0.add(x);
        }
    }
}

struct Unit<U> {
    number: u64,
    weight: u64,
    work: U,
}
struct State<U, T> {
    todo: VecDeque<Unit<U>>,
    /// The weight of `todo`.
    weight: u64,
    done: BTreeMap<u64, T>,
    idle: usize,
    /// Threads that have not taken a unit yet.
    starting: usize,
    closed: bool,
    failed: bool,
}
impl<U, T> State<U, T> {
    fn take(&mut self) -> Option<Unit<U>> {
        let unit = self.todo.pop_front()?;
        self.weight -= unit.weight;
        Some(unit)
    }
}

struct Shared<'s, U, T> {
    state: Mutex<State<U, T>>,
    todo: Condvar,
    done: Condvar,
    speed: &'s Speed,
}

impl<U, T> Shared<'_, U, T> {
    fn lock(&self) -> MutexGuard<'_, State<U, T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn run(&self, unit: Unit<U>, work: impl FnOnce(U) -> T) -> (u64, T) {
        let start = Instant::now();
        let result = work(unit.work);
        self.speed.add(unit.weight, nanos(start.elapsed()));
        (unit.number, result)
    }

    /// What a thread does that was started at `spawned`.
    fn serve(&self, spawned: Instant, mut work: impl FnMut(U) -> T) {
        struct Failed<'a, 's, U, T>(&'a Shared<'s, U, T>);
        impl<U, T> Drop for Failed<'_, '_, U, T> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    self.0.lock().failed = true;
                    self.0.done.notify_all();
                }
            }
        }
        let _failed = Failed(self);
        let mut first = true;
        let mut state = self.lock();
        while !state.closed {
            if let Some(unit) = state.take() {
                if first {
                    state.starting -= 1;
                }
                drop(state);
                let (number, result) = if std::mem::take(&mut first) {
                    let expected = self.speed.time(unit.weight);
                    let result = work(unit.work);
                    let cost = nanos(spawned.elapsed()).saturating_sub(expected);
                    // One unit that takes long says little about threads.
                    START.add(cost.clamp(10_000, 4 * START.get().max(10_000)));
                    (unit.number, result)
                } else {
                    self.run(unit, &mut work)
                };
                state = self.lock();
                state.done.insert(number, result);
                self.done.notify_one();
            } else {
                if std::mem::take(&mut first) {
                    state.starting -= 1;
                }
                state.idle += 1;
                state = self
                    .todo
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                state.idle -= 1;
            }
        }
    }
}

/// Run `body`, which hands units to the pool. At most `threads` work on them,
/// including the calling one, and at most `window` units are worked on or wait
/// to be accepted. Every thread gets its own state from `start`.
pub fn with_pool<U: Send, T: Send, S, R>(
    threads: usize,
    window: usize,
    speed: &Speed,
    start: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, U) -> T + Sync,
    body: impl FnOnce(&mut Pool<'_, U, T>) -> R,
) -> R {
    let shared = Shared {
        state: Mutex::new(State {
            todo: VecDeque::new(),
            weight: 0,
            done: BTreeMap::new(),
            idle: 0,
            starting: 0,
            closed: false,
            failed: false,
        }),
        todo: Condvar::new(),
        done: Condvar::new(),
        speed,
    };
    std::thread::scope(|scope| {
        let mut own = None;
        let mut spawn = || {
            let spawned = Instant::now();
            let (shared, start, work) = (&shared, &start, &work);
            scope.spawn(move || {
                let mut state = start();
                shared.serve(spawned, |unit| work(&mut state, unit));
            });
        };
        let mut work_here = |unit| work(own.get_or_insert_with(&start), unit);
        let mut pool = Pool {
            shared: &shared,
            spawn: &mut spawn,
            work: &mut work_here,
            threads: 1,
            max: threads.max(1),
            window: if threads < 2 { 1 } else { window.max(1) },
            next: 0,
            head: 0,
            begun: Instant::now(),
            more: true,
            expected: 0,
        };
        body(&mut pool)
    })
}

pub struct Pool<'p, U, T> {
    shared: &'p Shared<'p, U, T>,
    spawn: &'p mut dyn FnMut(),
    work: &'p mut dyn FnMut(U) -> T,
    /// The number of threads so far, and the most there can be.
    threads: usize,
    max: usize,
    window: usize,
    next: u64,
    /// The unit whose result is accepted next.
    head: u64,
    begun: Instant,
    /// Whether other units may follow, and what is known about their weight.
    more: bool,
    expected: u64,
}

impl<U, T> Pool<'_, U, T> {
    /// Units of this weight will follow. Without it, a pool has to find out how
    /// much there is to do.
    pub fn expect(&mut self, weight: u64) {
        self.expected = weight;
    }

    /// Add a unit. First accepts results if there are too many units already.
    /// `weight` is about proportional to the work.
    pub fn push(
        &mut self,
        weight: u64,
        unit: U,
        accept: &mut dyn FnMut(T) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        if self.window == 1 {
            return accept((self.work)(unit));
        }
        while self.next - self.head >= self.window as u64 {
            self.advance(accept)?;
        }
        self.more = true;
        self.expected = self.expected.saturating_sub(weight);
        let mut state = self.shared.lock();
        state.todo.push_back(Unit {
            number: self.next,
            weight,
            work: unit,
        });
        state.weight += weight;
        self.next += 1;
        if state.todo.len() > 1 && state.idle > 0 {
            self.shared.todo.notify_one();
        }
        let ready = state.done.contains_key(&self.head);
        self.grow(state);
        if ready {
            self.advance(accept)?;
        }
        ControlFlow::Continue(())
    }

    /// Start threads for what is left to do if they save more than they cost.
    fn grow(&mut self, mut state: MutexGuard<'_, State<U, T>>) {
        let mut left = self
            .shared
            .speed
            .time(state.weight.saturating_add(self.expected));
        // Nobody knows how many units are still to come. Expect as much work as
        // there was so far.
        if self.more {
            let so_far = nanos(self.begun.elapsed()).saturating_mul(self.threads as u64);
            left = left.max(so_far);
        }
        let mut more = 0;
        // This thread takes a unit when it has to wait.
        while state.idle == 0
            && state.starting + 1 < state.todo.len()
            && self.threads < self.max
            && left / (self.threads * (self.threads + 1)) as u64 > 2 * START.get()
        {
            state.starting += 1;
            self.threads += 1;
            more += 1;
        }
        drop(state);
        for _ in 0..more {
            (self.spawn)();
        }
    }

    /// Accept the results of all units so far.
    pub fn finish(&mut self, accept: &mut dyn FnMut(T) -> ControlFlow<()>) -> ControlFlow<()> {
        (self.more, self.expected) = (false, 0);
        while self.head < self.next {
            self.advance(accept)?;
        }
        ControlFlow::Continue(())
    }

    /// Accept one result, and work on units until it is there.
    fn advance(&mut self, accept: &mut dyn FnMut(T) -> ControlFlow<()>) -> ControlFlow<()> {
        let mut state = self.shared.lock();
        loop {
            if let Some(result) = state.done.remove(&self.head) {
                drop(state);
                self.head += 1;
                return accept(result);
            }
            assert!(!state.failed, "a reading thread panicked");
            if let Some(unit) = state.take() {
                drop(state);
                let (number, result) = self.shared.run(unit, &mut self.work);
                state = self.shared.lock();
                state.done.insert(number, result);
                // The speed is better known now.
                self.grow(state);
                state = self.shared.lock();
            } else {
                state = self
                    .shared
                    .done
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
        }
    }
}

impl<U, T> Drop for Pool<'_, U, T> {
    fn drop(&mut self) {
        self.shared.lock().closed = true;
        self.shared.todo.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[test]
    fn results_come_in_order_and_within_the_window() {
        for threads in [1, 2, 5] {
            let open = AtomicUsize::new(0);
            let most = AtomicUsize::new(0);
            let mut seen = Vec::new();
            with_pool(
                threads,
                7,
                &Speed::new(1 << 30),
                || 0_u64,
                |calls, unit: u64| {
                    *calls += 1;
                    most.fetch_max(open.fetch_add(1, SeqCst) + 1, SeqCst);
                    if unit.is_multiple_of(3) {
                        std::thread::sleep(std::time::Duration::from_micros(200));
                    }
                    unit * 2
                },
                |pool| {
                    let mut accept = |result| {
                        open.fetch_sub(1, SeqCst);
                        seen.push(result);
                        ControlFlow::Continue(())
                    };
                    for unit in 0..500 {
                        assert!(pool.push(1, unit, &mut accept).is_continue());
                    }
                    assert!(pool.finish(&mut accept).is_continue());
                },
            );
            assert_eq!(seen, (0..1000).step_by(2).collect::<Vec<_>>());
            assert!(most.load(SeqCst) <= 7);
        }
    }

    #[test]
    fn an_early_end_or_a_panic_does_not_hang() {
        let mut seen = 0;
        with_pool(
            4,
            16,
            &Speed::new(1 << 30),
            || (),
            |(), unit: u32| unit,
            |pool| {
                let mut accept = |_| {
                    seen += 1;
                    if seen == 10 {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                };
                for unit in 0..1000 {
                    if pool.push(1, unit, &mut accept).is_break() {
                        return;
                    }
                }
            },
        );
        assert_eq!(seen, 10);

        let panicked = std::panic::catch_unwind(|| {
            with_pool(
                4,
                16,
                &Speed::new(1 << 30),
                || (),
                |(), unit: u32| assert!(unit != 40),
                |pool| {
                    let mut accept = |()| ControlFlow::Continue(());
                    for unit in 0..100 {
                        let _ = pool.push(1, unit, &mut accept);
                    }
                    let _ = pool.finish(&mut accept);
                },
            );
        });
        assert!(panicked.is_err());
    }
}
