//! Work on many units with several threads, and take the results in order.

use std::collections::{BTreeMap, VecDeque};
use std::ops::ControlFlow;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

struct State<U, T> {
    todo: VecDeque<(u64, U)>,
    done: BTreeMap<u64, T>,
    idle: usize,
    closed: bool,
    failed: bool,
}

struct Shared<U, T> {
    state: Mutex<State<U, T>>,
    todo: Condvar,
    done: Condvar,
}

impl<U, T> Shared<U, T> {
    fn lock(&self) -> MutexGuard<'_, State<U, T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn serve(&self, mut work: impl FnMut(U) -> T) {
        struct Failed<'a, U, T>(&'a Shared<U, T>);
        impl<U, T> Drop for Failed<'_, U, T> {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    self.0.lock().failed = true;
                    self.0.done.notify_all();
                }
            }
        }
        let _failed = Failed(self);
        let mut state = self.lock();
        while !state.closed {
            if let Some((number, unit)) = state.todo.pop_front() {
                drop(state);
                let result = work(unit);
                state = self.lock();
                state.done.insert(number, result);
                self.done.notify_one();
            } else {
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

/// Run `body`, which hands units to the pool. `threads` includes the calling
/// thread, and at most `window` units are worked on or wait to be accepted.
/// Every thread gets its own state from `start`. Threads start when there is
/// work for them.
pub(crate) fn with_pool<U: Send, T: Send, S, R>(
    threads: usize,
    window: usize,
    start: impl Fn() -> S + Sync,
    work: impl Fn(&mut S, U) -> T + Sync,
    body: impl FnOnce(&mut Pool<'_, U, T>) -> R,
) -> R {
    let shared = Shared {
        state: Mutex::new(State {
            todo: VecDeque::new(),
            done: BTreeMap::new(),
            idle: 0,
            closed: false,
            failed: false,
        }),
        todo: Condvar::new(),
        done: Condvar::new(),
    };
    std::thread::scope(|scope| {
        let mut own = None;
        let mut spawn = || {
            scope.spawn(|| {
                let mut state = start();
                shared.serve(|unit| work(&mut state, unit));
            });
        };
        let mut work_here = |unit| work(own.get_or_insert_with(&start), unit);
        let mut pool = Pool {
            shared: &shared,
            spawn: &mut spawn,
            work: &mut work_here,
            spare: threads.saturating_sub(1),
            window: if threads < 2 { 1 } else { window.max(1) },
            next: 0,
            head: 0,
        };
        body(&mut pool)
    })
}

pub(crate) struct Pool<'p, U, T> {
    shared: &'p Shared<U, T>,
    spawn: &'p mut dyn FnMut(),
    work: &'p mut dyn FnMut(U) -> T,
    /// Threads that may still be started.
    spare: usize,
    window: usize,
    next: u64,
    /// The unit whose result is accepted next.
    head: u64,
}

impl<U, T> Pool<'_, U, T> {
    /// Add a unit. First accepts results if there are too many units already.
    pub(crate) fn push(
        &mut self,
        unit: U,
        accept: &mut dyn FnMut(T) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        if self.window == 1 {
            return accept((self.work)(unit));
        }
        while self.next - self.head >= self.window as u64 {
            self.advance(accept)?;
        }
        let mut state = self.shared.lock();
        state.todo.push_back((self.next, unit));
        self.next += 1;
        // This thread takes one when it has to wait.
        if state.todo.len() > 1 {
            if state.idle > 0 {
                self.shared.todo.notify_one();
            } else if self.spare > 0 {
                self.spare -= 1;
                (self.spawn)();
            }
        }
        let ready = state.done.contains_key(&self.head);
        drop(state);
        if ready {
            self.advance(accept)?;
        }
        ControlFlow::Continue(())
    }

    /// Accept the results of all units so far.
    pub(crate) fn finish(
        &mut self,
        accept: &mut dyn FnMut(T) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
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
            if let Some((number, unit)) = state.todo.pop_front() {
                drop(state);
                let result = (self.work)(unit);
                state = self.shared.lock();
                state.done.insert(number, result);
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
                        assert!(pool.push(unit, &mut accept).is_continue());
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
                    if pool.push(unit, &mut accept).is_break() {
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
                || (),
                |(), unit: u32| assert!(unit != 40),
                |pool| {
                    let mut accept = |()| ControlFlow::Continue(());
                    for unit in 0..100 {
                        let _ = pool.push(unit, &mut accept);
                    }
                    let _ = pool.finish(&mut accept);
                },
            );
        });
        assert!(panicked.is_err());
    }
}
