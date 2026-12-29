//! Queue locks protect both ready entries and the right to consume them.
//! Order: one owner, optional second owner by try_lock, then the board.
//! No callbacks, notifications, or disposal of runnables under these locks.

use super::{NextTask, Runnable, ScheduleKind, ScheduleSource, Scheduler, WorkerSet, WorkerState};
use crate::util::cacheline::CachePadded;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod balance;
mod board;
mod peer;
mod siblings;

use balance::Watch;
use board::Board;

const SAMPLE: Duration = Duration::from_micros(250);
const DELAY: Duration = Duration::from_micros(500);
const LEASE: Duration = Duration::from_millis(1);
const HOT: u8 = 3;
const DEFER: u8 = 64;

/// An opt-in owner-based scheduler for a multi-thread runtime.
///
/// Each owner normally runs its own descendants. Free owners take new work
/// from a shared dispatch board. Spare workers can take over an owner's
/// queue when a poll stalls. No policy can preempt a poll or guarantee
/// progress when all workers are blocked.
///
/// Use one fresh policy per runtime. Cloning its [metrics](Self::metrics)
/// retains only counters, so queued tasks are released at shutdown.
///
/// ```
/// use tokio::runtime::{Builder, Unslow};
///
/// let policy = Unslow::new(4, 2);
/// let metrics = policy.metrics();
/// let rt = Builder::new_multi_thread()
///     .worker_threads(4)
///     .enable_all()
///     .build_with_scheduler(move |_| policy)
///     .unwrap();
/// let task = rt.spawn(async { 42 });
/// assert_eq!(rt.block_on(task).unwrap(), 42);
/// assert!(metrics.selections() > 0);
/// ```
pub struct Unslow {
    lanes: Box<[CachePadded<Mutex<Lane>>]>,
    board: Board,
    watch: Watch,
    metrics: UnslowMetrics,
    immediate: bool,
}

/// A queue-independent view of one [`Unslow`] instance.
#[derive(Clone)]
pub struct UnslowMetrics {
    counts: Arc<[CachePadded<AtomicUsize>]>,
    owners: usize,
}

impl fmt::Debug for UnslowMetrics {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnslowMetrics")
            .field("workers", &self.workers())
            .field("owners", &self.owners())
            .field("selections", &self.selections())
            .finish()
    }
}

impl UnslowMetrics {
    /// Number of logical owners.
    pub fn owners(&self) -> usize {
        self.owners
    }

    /// Total number of worker slots including reserves.
    pub fn workers(&self) -> usize {
        self.counts.len()
    }

    /// Number of native notifications selected, including cancellations.
    /// This is a non-atomic snapshot and may wrap.
    pub fn selections(&self) -> usize {
        self.counts
            .iter()
            .fold(0usize, |sum, n| sum.wrapping_add(n.load(Relaxed)))
    }

    /// Selections on one worker, or `None` for an invalid worker index.
    pub fn worker_selections(&self, worker: usize) -> Option<usize> {
        self.counts.get(worker).map(|n| n.load(Relaxed))
    }
}

impl fmt::Debug for Unslow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unslow")
            .field("workers", &self.metrics.workers())
            .field("owners", &self.metrics.owners())
            .field("immediate_dispatch", &self.immediate)
            .finish_non_exhaustive()
    }
}

struct Lane {
    driver: usize,
    // Only a worker returning for another selection clears its busy bit.
    // A handoff leaves the former driver busy until its old poll returns.
    busy: Box<[bool]>,
    idle: bool,
    ready: Ready,
    turns: usize,
    parks: usize,
    batch: Option<(Instant, usize)>,
    movement: Option<balance::Movement>,
    current: Option<crate::task::Id>,
    exchange: Option<peer::Exchange>,
    siblings: siblings::Siblings,
}

#[derive(Default)]
struct Ready {
    fifo: VecDeque<Runnable>,
    hot: Option<Runnable>,
    deferred: VecDeque<Runnable>,
    streak: u8,
    skipped: u8,
}

impl Ready {
    fn len(&self) -> usize {
        self.fifo.len() + usize::from(self.hot.is_some()) + self.deferred.len()
    }

    fn defer_due(&self) -> bool {
        !self.deferred.is_empty() && self.skipped >= DEFER
    }

    fn push(&mut self, item: Runnable, kind: ScheduleKind, immediate: bool) {
        if matches!(kind, ScheduleKind::Yield | ScheduleKind::Reschedule) {
            // At a forced FIFO turn, an older hot task must precede
            // a newly yielded task even when the FIFO was empty.
            if self.streak >= HOT && self.fifo.is_empty() {
                self.fifo.extend(self.hot.take());
            }
            if immediate {
                self.deferred.push_back(item);
            } else {
                self.fifo.push_back(item);
            }
        } else if let Some(previous) = self.hot.replace(item) {
            self.fifo.push_back(previous);
        }
    }

    fn pop(&mut self) -> Option<Runnable> {
        if !self.deferred.is_empty() {
            // Stop admission after 64 turns, but allow a second window
            // for ready peers already on this owner to finish.
            if self.skipped >= 2 * DEFER || (self.fifo.is_empty() && self.hot.is_none()) {
                self.skipped = 0;
                self.streak = 0;
                return self.deferred.pop_front();
            }
            self.skipped += 1;
        }
        if self.hot.is_some() && (self.streak < HOT || self.fifo.is_empty()) {
            self.streak = self.streak.saturating_add(1);
            self.hot.take()
        } else {
            self.streak = 0;
            self.fifo.pop_front()
        }
    }
}

impl Lane {
    fn due(&self) -> bool {
        self.ready.hot.is_none() && self.ready.fifo.is_empty()
            || self.ready.streak >= HOT
            || self.turns % 16 == 0
    }
}

impl Unslow {
    /// Creates a policy for exactly `workers` Tokio workers and `owners` queues.
    /// Pass the same worker count to [`super::Builder::worker_threads`].
    /// Worker `i` belongs to owner `i % owners`. The first `owners` workers
    /// start as drivers, and the rest start as reserves.
    ///
    /// # Panics
    ///
    /// Panics unless `1 <= owners <= workers`.
    pub fn new(workers: usize, owners: usize) -> Self {
        assert!(owners > 0 && owners <= workers);
        Self {
            lanes: (0..owners)
                .map(|id| {
                    CachePadded::new(Mutex::new(Lane {
                        driver: id,
                        busy: vec![false; (workers - id).div_ceil(owners)].into_boxed_slice(),
                        idle: false,
                        ready: Ready::default(),
                        turns: 0,
                        parks: 0,
                        batch: None,
                        movement: None,
                        current: None,
                        exchange: None,
                        siblings: siblings::Siblings::default(),
                    }))
                })
                .collect(),
            board: Board::new(owners),
            watch: Watch::new(owners),
            metrics: UnslowMetrics {
                counts: (0..workers)
                    .map(|_| CachePadded::new(AtomicUsize::new(0)))
                    .collect(),
                owners,
            },
            immediate: owners > 1,
        }
    }

    /// Enables the board for outside submissions and wakes (the default
    /// with multiple owners). Disable for diagnostic round-robin placement.
    pub fn immediate_dispatch(mut self, enabled: bool) -> Self {
        self.immediate = enabled && self.lanes.len() > 1;
        self
    }

    /// Returns a handle to this policy's counters.
    pub fn metrics(&self) -> UnslowMetrics {
        self.metrics.clone()
    }

    fn owner(&self, worker: usize) -> usize {
        worker % self.lanes.len()
    }

    fn activate(&self, id: usize, lane: &mut Lane, wake: &mut Vec<usize>) {
        if lane.idle {
            lane.idle = false;
            if self.immediate {
                self.board.leave(id);
            }
            wake.push(lane.driver);
        }
    }
}

impl Scheduler for Unslow {
    fn schedule(
        &self,
        task: Runnable,
        kind: ScheduleKind,
        source: ScheduleSource,
        workers: &WorkerSet<'_>,
    ) {
        let home = task.last_worker().map(|w| self.owner(w));
        let mut wake = Vec::new();
        let local = match source {
            ScheduleSource::Worker(w) => Some(self.owner(w)),
            _ => None,
        };
        let task = match (kind, source, home) {
            (ScheduleKind::Wake, ScheduleSource::Worker(w), Some(other))
                if self.owner(w) != other =>
            {
                match self.rejoin(w, other, task) {
                    Ok(()) => return,
                    Err(task) => task,
                }
            }
            _ => task,
        };
        let outside = self.immediate && local.is_none() && !task.is_cancelled();
        let target = home
            .or(local)
            .or_else(|| (!outside).then(|| self.board.rotate(self.lanes.len())));
        let driver = source == ScheduleSource::Driver;
        if let Some(id) = target {
            if !outside || !driver || self.board.first(id) {
                let mut lane = self.lanes[id].lock().unwrap();
                if !outside || (lane.idle && workers.state(lane.driver) != WorkerState::Callback) {
                    lane.reply(local, &task, kind);
                    if local.is_none() && kind == ScheduleKind::Spawn {
                        lane.ready.fifo.push_back(task);
                    } else {
                        lane.ready.push(task, kind, self.immediate);
                    }
                    if self.immediate
                        && kind == ScheduleKind::Spawn
                        && source == ScheduleSource::Worker(lane.driver)
                    {
                        self.child(id, &mut lane, workers, &mut wake);
                    }
                    self.activate(id, &mut lane, &mut wake);
                    drop(lane);
                    for worker in wake {
                        workers.notify(worker);
                    }
                    return;
                }
            }
        }
        self.board.post(task, home, driver, workers, &mut wake);
        for worker in wake {
            workers.notify(worker);
        }
    }

    fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask {
        let n = self.lanes.len();
        let id = self.owner(worker);
        let count = &self.metrics.counts[worker];
        let turns = count.load(Relaxed);
        let mut wake = Vec::new();
        let mut lane = self.lanes[id].lock().unwrap();
        lane.busy[worker / n] = false;
        let mut task = None;
        if lane.driver == worker {
            let was_idle = lane.idle;
            if self.immediate {
                self.siblings(id, &mut lane, workers, &mut wake);
            }
            if !self.immediate {
                lane.idle = lane.ready.len() == 0;
            } else if lane.idle || lane.ready.len() == 0 || (self.board.len() != 0 && lane.due()) {
                self.board.visit(id, &mut lane, workers, &mut wake);
            }
            if lane.idle && !was_idle {
                lane.parks = lane.parks.wrapping_add(1);
            }
            let before = lane.ready.fifo.len();
            task = lane.ready.pop();
            if let Some(selected) = &task {
                if before != lane.ready.fifo.len() {
                    lane.consumed();
                }
                lane.selected(selected.id());
                lane.busy[worker / n] = true;
                lane.turns = lane.turns.wrapping_add(1);
                count.store(turns.wrapping_add(1), Relaxed);
            }
        }
        drop(lane);
        // Avoid reading the clock on every local poll. Check before
        // parking too, so the last active worker can organize a rescue.
        if self.metrics.workers() > 1 && (task.is_none() || turns % 16 == 0) {
            self.balance(worker, workers, &mut wake);
        }
        for index in wake {
            workers.notify(index);
        }
        match task {
            Some(task) => {
                self.watch.running(worker);
                NextTask::Run(task)
            }
            None => self.watch.park(worker, self.metrics.workers()),
        }
    }

    fn queue_depth(&self, worker: Option<usize>) -> usize {
        match worker {
            None => self.board.len(),
            Some(w) => {
                let lane = self.lanes[self.owner(w)].lock().unwrap();
                if lane.driver == w {
                    lane.ready.len()
                } else {
                    0
                }
            }
        }
    }
}
