//! Only outside arrivals, idle transitions and batch boundaries need this
//! lock. A producer publishes and claims under the same lock as the final
//! empty check and sleep registration. A claim carries a Tokio park permit.

use super::{Lane, Runnable, WorkerSet, WorkerState, SAMPLE};
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

const UNKNOWN: u32 = 250_000;
const WAKE: u32 = UNKNOWN / 8;
const DRIVER: u32 = WAKE * 3;
const BATCH: usize = 16;

pub(super) struct Board {
    queue: Mutex<Queue>,
    len: AtomicUsize,
    cursor: AtomicUsize,
    first: AtomicUsize,
}

struct Arrival {
    task: Runnable,
    driver: bool,
    address: Option<usize>,
    posted: Instant,
}

struct Queue {
    arrivals: VecDeque<Arrival>,
    idle: Vec<(usize, usize)>,
    positions: Box<[Option<usize>]>,
    // Time-ordered sets let us expire commitments without scanning all
    // owners on each post. Only busy owners have promises.
    seekers: BTreeSet<(Instant, usize)>,
    promises: BTreeSet<(Instant, usize)>,
    slots: Box<[Commitment]>,
    cost: Cost,
    pulls: usize,
    #[cfg(test)]
    claims: usize,
}

#[derive(Clone, Copy)]
enum Commitment {
    None,
    Coming(Instant),
    Serving(Instant),
}

#[derive(Clone, Copy)]
enum Trigger {
    Post(bool),
    Relay,
    Hedge,
}

struct Cost {
    ns: u32,
    wary: u8,
}

impl Cost {
    fn slow(&mut self) {
        self.ns = UNKNOWN;
        self.wary = 32;
    }

    fn sample(&mut self, elapsed: Duration, count: usize) {
        let ns = (elapsed.as_nanos() / count as u128).clamp(1, UNKNOWN as u128) as u32;
        if ns == UNKNOWN {
            self.slow();
        } else {
            self.ns = if ns > self.ns {
                ns
            } else {
                self.ns - (self.ns - ns) / 4
            };
            self.wary = self.wary.saturating_sub(1);
        }
    }

    fn needs_help(&self, len: usize, driver: bool, coming: usize, serving: usize) -> bool {
        let budget = if driver { DRIVER } else { WAKE };
        let each = self.ns.min(budget);
        let serving = if self.wary > 0 { 0 } else { serving };
        len as u128 * each as u128
            > coming as u128 * budget as u128 + serving as u128 * (budget - each) as u128
    }

    fn batch(&self, driver_run: usize) -> usize {
        let ordinary = (WAKE / self.ns).max(1) as usize;
        if self.ns >= WAKE {
            return 1;
        }
        ordinary
            .max(driver_run.min(4).min((DRIVER / self.ns) as usize))
            .min(BATCH)
    }
}

impl Queue {
    fn clear(&mut self, id: usize) {
        match std::mem::replace(&mut self.slots[id], Commitment::None) {
            Commitment::Coming(at) => {
                self.seekers.remove(&(at, id));
            }
            Commitment::Serving(until) => {
                self.promises.remove(&(until, id));
            }
            Commitment::None => {}
        }
        if let Some(index) = self.positions[id].take() {
            self.idle.swap_remove(index);
            if let Some(&(other, _)) = self.idle.get(index) {
                self.positions[other] = Some(index);
            }
        }
    }

    fn late(&self, now: Instant) -> bool {
        self.seekers
            .first()
            .map_or(self.idle.is_empty(), |&(at, _)| {
                now.saturating_duration_since(at) >= SAMPLE
            })
    }

    fn needs_help(&self, trigger: Trigger) -> bool {
        let driver = match trigger {
            Trigger::Post(driver) => driver,
            Trigger::Relay => self.arrivals.front().is_some_and(|item| item.driver),
            Trigger::Hedge => return true,
        };
        self.cost.needs_help(
            self.arrivals.len(),
            driver,
            self.seekers.len(),
            self.promises.len(),
        )
    }

    fn summon(
        &mut self,
        now: Instant,
        trigger: Trigger,
        state: impl Fn(usize) -> WorkerState,
        wake: &mut Vec<usize>,
    ) {
        if self.arrivals.is_empty() || self.idle.is_empty() {
            return;
        }
        while let Some(&(until, id)) = self.promises.first() {
            if until > now {
                break;
            }
            self.clear(id);
        }
        if !self.needs_help(trigger) {
            return;
        }
        while let Some((id, worker)) = self.idle.pop() {
            #[cfg(test)]
            {
                self.claims += 1;
            }
            self.positions[id] = None;
            // Even a skipped callback gets a permit. When the callback
            // returns Tokio parks before consulting the policy again.
            wake.push(worker);
            if state(worker) == WorkerState::Callback {
                continue;
            }
            if matches!(trigger, Trigger::Hedge) {
                self.cost.slow();
            }
            self.slots[id] = Commitment::Coming(now);
            self.seekers.insert((now, id));
            break;
        }
    }

    fn accept(&mut self, id: usize, lane: &mut Lane, now: Instant) {
        let empty = lane.ready.len() == 0;
        if empty {
            if let Some((start, count)) = lane.batch.take() {
                self.cost
                    .sample(now.saturating_duration_since(start), count);
            }
        }
        let Some(front) = self.arrivals.front() else {
            return;
        };
        if empty {
            let driver_run = self
                .arrivals
                .iter()
                .take(4)
                .take_while(|item| item.driver)
                .count();
            let count = self.cost.batch(driver_run).min(self.arrivals.len());
            for item in self.arrivals.drain(..count) {
                lane.ready.fifo.push_back(item.task);
            }
            lane.batch = Some((now, count));
            let grace =
                Duration::from_nanos(2 * count as u64 * u64::from(self.cost.ns)).min(SAMPLE);
            let until = now + grace;
            self.slots[id] = Commitment::Serving(until);
            self.promises.insert((until, id));
        } else {
            if !lane.ready.deferred.is_empty() && !front.driver && lane.batch.take().is_some() {
                self.cost.slow();
            }
            if lane.ready.defer_due() || !lane.due() {
                return;
            }
            let take = self.cost.ns <= UNKNOWN / 2
                || match front.address {
                    Some(owner) => {
                        owner == id || now.saturating_duration_since(front.posted) >= SAMPLE
                    }
                    None => self.late(now),
                };
            let index = if take {
                0
            } else if let Some(index) = self
                .arrivals
                .iter()
                .take(64)
                .position(|a| a.address == Some(id))
            {
                index
            } else {
                return;
            };
            let arrival = self.arrivals.remove(index).unwrap();
            lane.ready.fifo.push_back(arrival.task);
            if let Some((_, count)) = &mut lane.batch {
                *count = count.saturating_add(1);
            }
        }
        self.pulls = self.pulls.wrapping_add(1);
    }
}

impl Board {
    pub(super) fn new(owners: usize) -> Self {
        Self {
            queue: Mutex::new(Queue {
                arrivals: VecDeque::new(),
                idle: Vec::with_capacity(owners),
                positions: vec![None; owners].into_boxed_slice(),
                slots: vec![Commitment::None; owners].into_boxed_slice(),
                seekers: BTreeSet::new(),
                promises: BTreeSet::new(),
                cost: Cost {
                    ns: UNKNOWN,
                    wary: 0,
                },
                pulls: 0,
                #[cfg(test)]
                claims: 0,
            }),
            len: AtomicUsize::new(0),
            first: AtomicUsize::new(usize::MAX),
            cursor: AtomicUsize::new(0),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len.load(Relaxed)
    }

    pub(super) fn rotate(&self, owners: usize) -> usize {
        self.cursor.fetch_add(1, Relaxed) % owners
    }

    pub(super) fn first(&self, id: usize) -> bool {
        self.first.load(Relaxed) == id
    }

    fn publish(&self, q: &Queue) {
        self.len.store(q.arrivals.len(), Relaxed);
        let first = if q.arrivals.is_empty() && q.promises.is_empty() && q.seekers.is_empty() {
            q.idle.last().map(|&(id, _)| id)
        } else {
            None
        };
        self.first.store(first.unwrap_or(usize::MAX), Relaxed);
    }

    fn enter(&self, submission: bool) -> MutexGuard<'_, Queue> {
        for _ in 0..if submission { 2 } else { 256 } {
            if let Ok(q) = self.queue.try_lock() {
                return q;
            }
            std::hint::spin_loop();
        }
        if submission {
            // Never back off with an owner lock held.
            for shift in (1..=9).rev() {
                let delay = Duration::from_nanos(u64::from(WAKE >> shift));
                let start = Instant::now();
                while start.elapsed() < delay {
                    std::hint::spin_loop();
                }
                if let Ok(q) = self.queue.try_lock() {
                    return q;
                }
            }
        }
        self.queue.lock().unwrap()
    }

    pub(super) fn post(
        &self,
        task: Runnable,
        home: Option<usize>,
        driver: bool,
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        let mut q = self.enter(home.is_none());
        let now = Instant::now();
        let address = if driver {
            None
        } else {
            home.or_else(|| q.idle.is_empty().then(|| self.rotate(q.slots.len())))
        };
        q.arrivals.push_back(Arrival {
            task,
            driver,
            address,
            posted: now,
        });
        q.summon(now, Trigger::Post(driver), |w| workers.state(w), wake);
        self.publish(&q);
    }

    // A selected worker may enter a callback before consuming its
    // permit. Compare actual pulls at two samples, independent of the
    // callback hint and of arrivals concurrently extending the queue.
    pub(super) fn sample(
        &self,
        previous: &mut Option<usize>,
        now: Instant,
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        if self.len() == 0 {
            *previous = None;
            return;
        }
        let Ok(mut q) = self.queue.try_lock() else {
            return;
        };
        if q.arrivals.is_empty() {
            *previous = None;
            return;
        }
        if previous.replace(q.pulls) == Some(q.pulls) {
            q.summon(now, Trigger::Hedge, |w| workers.state(w), wake);
            self.publish(&q);
        }
    }

    pub(super) fn candidates(&self, out: &mut [usize]) -> usize {
        let Ok(queue) = self.queue.try_lock() else {
            return 0;
        };
        let count = out.len().min(queue.idle.len());
        for (slot, &(id, _)) in out.iter_mut().zip(queue.idle.iter().rev()) {
            *slot = id;
        }
        count
    }

    pub(super) fn leave(&self, id: usize) {
        let mut q = self.enter(false);
        q.clear(id);
        self.publish(&q);
    }

    pub(super) fn visit(
        &self,
        id: usize,
        lane: &mut Lane,
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        let mut q = self.enter(false);
        let now = Instant::now();
        if lane.idle
            || lane.ready.len() == 0
            || (!lane.ready.deferred.is_empty() && q.arrivals.front().is_some_and(|a| !a.driver))
        {
            q.clear(id);
        }
        q.accept(id, lane, now);
        lane.idle = lane.ready.len() == 0;
        if lane.idle {
            q.positions[id] = Some(q.idle.len());
            q.idle.push((id, lane.driver));
        }
        q.summon(now, Trigger::Relay, |w| workers.state(w), wake);
        self.publish(&q);
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
