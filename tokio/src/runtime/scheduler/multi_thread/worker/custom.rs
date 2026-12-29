//! Queue policy for the native multi-thread executor. Workers own the policy.
//! The handle must never own it strongly: queued tasks keep their handles alive.

use super::{with_current, Context, Core, Handle, Notified, Parker, Unparker, Worker};
use crate::loom::sync::atomic::AtomicUsize;
use crate::runtime::context::Scoped;
use crate::task::Id;
use std::cell::RefCell;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release};
use std::sync::{OnceLock, Weak};
use std::time::Duration;

/// A persistent queue and dispatch policy for one multi-thread runtime.
///
/// Tokio calls [schedule](Self::schedule) concurrently from arbitrary threads.
/// Publish each notification exactly once, then [notify](WorkerSet::notify) a worker
/// that can take it. Omitting a notification is safe only if another check is
/// guaranteed. Dropping a [`Runnable`] requests cancellation and can run
/// user destructors. Drop outside locks. Tokio owns polling, cooperative
/// budgets, wake coalescing, cancellation and task destruction.
///
/// [`next_task`](Self::next_task) can select any queued task from this runtime,
/// including one previously assigned to another worker. Worker indices are
/// stable when blocking moves a worker to another OS thread. Give every ready task
/// eventual service and keep callbacks short. Do not block, call back into
/// Tokio under a queue lock, or panic. A panic in dispatch shuts down the pool.
///
/// Workers hold the scheduler alive. After shutdown, the last worker or
/// in-flight callback drops it, releasing queued notifications. Store queues
/// in the scheduler itself. Keeping them alive separately can retain tasks.
/// Submissions may overlap shutdown. No final poll is guaranteed.
///
/// Enabling `rt-custom-scheduler` adds one word to each task trailer and
/// a policy check to multi-thread dispatch, including for ordinary runtimes.
/// With the feature off, these fields and checks compile out.
///
/// # Example
///
/// A single FIFO with round-robin wakeups. Queue ownership stays with the
/// runtime. Tokio polls tasks after the scheduler releases the queue lock.
///
/// ```
/// use std::collections::VecDeque;
/// use std::sync::Mutex;
/// use std::sync::atomic::{AtomicUsize, Ordering};
/// use tokio::runtime::{Builder, NextTask, Runnable, ScheduleKind,
///                      ScheduleSource, Scheduler, WorkerSet};
///
/// struct Fifo {
///     ready: Mutex<VecDeque<Runnable>>,
///     cursor: AtomicUsize,
///     workers: usize,
/// }
///
/// impl Scheduler for Fifo {
///     fn schedule(&self, task: Runnable, _: ScheduleKind, _: ScheduleSource,
///                 workers: &WorkerSet<'_>) {
///         self.ready.lock().unwrap().push_back(task);
///         workers.notify(self.cursor.fetch_add(1, Ordering::Relaxed) % self.workers);
///     }
///
///     fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
///         self.ready.lock().unwrap().pop_front()
///             .map_or(NextTask::Park(None), NextTask::Run)
///     }
/// }
///
/// let rt = Builder::new_multi_thread().worker_threads(2)
///     .build_with_scheduler(|workers| Fifo {
///         ready: Mutex::default(), cursor: AtomicUsize::new(0), workers,
///     }).unwrap();
/// rt.block_on(async {
///     assert_eq!(tokio::spawn(async { 42 }).await.unwrap(), 42);
/// });
/// ```
pub trait Scheduler: Send + Sync + 'static {
    /// Queues a native task. The source describes the scheduling context.
    fn schedule(
        &self,
        task: Runnable,
        kind: ScheduleKind,
        source: ScheduleSource,
        workers: &WorkerSet<'_>,
    );

    /// Chooses the next action for this worker. Called again after each park,
    /// including spurious wakeups. Only one caller selects for an index at a time.
    fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask;

    /// Approximate queue length for runtime metrics. `None` identifies global
    /// work, `Some(i)` identifies worker i. Defaults to zero if unreported.
    fn queue_depth(&self, _worker: Option<usize>) -> usize {
        0
    }
}

/// One move-only notification. Only the originating runtime can poll it.
///
/// Dropping a notification before dispatch requests cancellation. The
/// outermost drop drains cancellations synchronously. Nested drops on the
/// same thread enqueue cancellation and return before it runs. Never wait
/// for a nested cancellation from a destructor or scheduler callback.
///
/// Cancellation may run the future's destructor, wake a joiner and invoke termination
/// hooks on the dropping thread, including on the resource driver or outside
/// any runtime context. These operations can reenter the scheduler. Release
/// policy locks before dropping a notification or invoking user code. When
/// cancellation cannot run safely in the caller, transfer the notification
/// to a worker instead.
#[must_use]
pub struct Runnable {
    task: Option<Notified>,
    // The task owns an Arc to this handle, so its address cannot be reused
    // while this notification exists. OwnedTasks IDs alone can wrap.
    owner: usize,
}

// A rejected child can wake its joiner, which may itself be rejected.
// Keep the drain on the stack and borrow it only to push/pop, never across
// shutdown. Scoped resets the pointer on unwind and needs no TLS destructor.
tokio_thread_local! {
    static REJECTIONS: Scoped<RefCell<Vec<Notified>>> = const { Scoped::new() };
}

impl Drop for Runnable {
    fn drop(&mut self) {
        let Some(task) = self.task.take() else { return };
        REJECTIONS.with(|slot| {
            slot.with(|current| {
                if let Some(queue) = current {
                    queue.borrow_mut().push(task);
                    return;
                }

                let queue = RefCell::new(Vec::new());
                slot.set(&queue, || {
                    // Only Send tasks bound to a multi-thread runtime can
                    // reach this boundary. OwnedTasks may race us at shutdown.
                    let mut next = Some(task);
                    while let Some(task) = next {
                        task.into_task().shutdown();
                        next = queue.borrow_mut().pop();
                    }
                });
            });
        });
    }
}

impl Runnable {
    pub(super) fn into_notified(mut self) -> Notified {
        self.task.take().unwrap()
    }

    /// Native task ID, stable across wakeups.
    pub fn id(&self) -> Id {
        self.task.as_ref().unwrap().task_id()
    }

    /// Last worker that took this task, or `None` before its first dispatch.
    pub fn last_worker(&self) -> Option<usize> {
        let index = self.task.as_ref().unwrap().last_worker().load(Relaxed);
        (index != usize::MAX).then_some(index)
    }

    /// Snapshot of the cancellation flag. Cancelled tasks still need dispatch.
    pub fn is_cancelled(&self) -> bool {
        self.task.as_ref().unwrap().is_cancelled()
    }
}

impl fmt::Debug for Runnable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Runnable").field(&self.id()).finish()
    }
}

/// Why Tokio is scheduling the task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ScheduleKind {
    /// Initial submission.
    Spawn,
    /// Notification while idle, including an abort.
    Wake,
    /// One or more wakes during a poll, including a self-wake. The poller
    /// performs this reschedule. The original waking thread is unknown.
    Reschedule,
    /// A deferred wake such as [`yield_now`](crate::task::yield_now).
    Yield,
}

/// Where the scheduling operation is running.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ScheduleSource {
    /// A worker currently holding its core.
    Worker(usize),
    /// This runtime's resource driver.
    Driver,
    /// Any other caller, including a worker that gave up its core.
    External,
}

/// A worker's next action.
#[derive(Debug)]
pub enum NextTask {
    /// Give this notification back to Tokio for one poll.
    Run(Runnable),
    /// Sleep until notified or woken spuriously. A timeout also allows
    /// reevaluating assignments while other workers are busy. Tokio runs
    /// the before-park callback after this decision. Submissions during
    /// that callback also require a notification or bounded timeout.
    Park(Option<Duration>),
}

/// Advisory worker status. Never rely on a snapshot to skip a notification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum WorkerState {
    /// Starting, selecting work or doing maintenance.
    Active,
    /// Executing a task or its poll hooks.
    Polling,
    /// Invoking a park or unpark callback.
    Callback,
    /// Waiting for work or about to sleep.
    Idle,
    /// Handing off the core for a blocking section.
    Blocking,
    /// Shutting down.
    Shutdown,
}

/// Access to the workers of this runtime during a scheduler callback.
pub struct WorkerSet<'a>(&'a Handle);

impl fmt::Debug for WorkerSet<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerSet")
            .field("len", &self.0.num_workers())
            .finish()
    }
}

impl WorkerSet<'_> {
    /// Wake the specified worker. A notification before park is remembered.
    /// Multiple notifications can coalesce. Panics for an invalid index.
    pub fn notify(&self, worker: usize) {
        self.0.shared.remotes[worker].unpark.unpark(&self.0.driver);
    }

    /// Snapshot of a worker's state. Panics for an invalid index.
    pub fn state(&self, worker: usize) -> WorkerState {
        use WorkerState::*;
        let state = self.0.shared.remotes[worker].status.load(Relaxed);
        [Active, Polling, Callback, Idle, Blocking, Shutdown][state]
    }
}

pub(super) struct Custom {
    pub(super) scheduler: Weak<dyn Scheduler>,
    pub(super) closed: crate::loom::sync::atomic::AtomicBool,
    pub(super) driver: Option<DedicatedDriver>,
    pub(super) driver_id: OnceLock<std::thread::ThreadId>,
}

impl Custom {
    pub(super) fn close(&self) {
        self.closed.store(true, Release);
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed.load(Acquire)
    }
}

// Pool closure stops new polls. Only the last core may request resource
// shutdown, after every existing poll and OwnedTasks shutdown has finished.
// The driver owns cleanup while running. If it never starts or unwinds,
// ownership falls back to the last core. There is no join under a pool lock.
pub(super) struct DedicatedDriver {
    unpark: Unparker,
    state: AtomicUsize,
}

const STARTING: usize = 0;
const RUNNING: usize = 1;
const FAILED: usize = 2;
const WORKERS_DONE: usize = 3;

impl DedicatedDriver {
    pub(super) fn new(park: &Parker) -> Self {
        Self {
            unpark: park.unpark(),
            state: AtomicUsize::new(STARTING),
        }
    }

    fn start(&self) -> bool {
        self.state
            .compare_exchange(STARTING, RUNNING, AcqRel, Acquire)
            .is_ok()
    }

    pub(super) fn run(&self, mut park: Parker, handle: &Handle) {
        if !self.start() {
            // The last core already took responsibility before launch.
            return;
        }

        let result = catch_unwind(AssertUnwindSafe(|| {
            while self.state.load(Acquire) == RUNNING {
                park.park(&handle.driver);
            }
        }));
        if result.is_err() {
            // The blocking pool captures panics and the driver has no joiner.
            // Stop scheduling, then hand cleanup back unless the workers have
            // already exited. The parker's driver lock has unwound by now.
            handle.close();
            if self
                .state
                .compare_exchange(RUNNING, FAILED, AcqRel, Acquire)
                .is_ok()
            {
                return;
            }
        }
        park.shutdown(&handle.driver);
    }

    pub(super) fn workers_done(&self, park: &mut Parker, handle: &crate::runtime::driver::Handle) {
        match self.state.swap(WORKERS_DONE, AcqRel) {
            RUNNING => self.unpark.unpark(handle),
            STARTING | FAILED => park.shutdown(handle),
            // The final worker drains every core. Only the first owns
            // the handoff, as the parkers all share one resource driver.
            WORKERS_DONE => {}
            _ => unreachable!(),
        }
    }
}

impl Handle {
    pub(super) fn submit(&self, custom: &Custom, task: Notified, mut kind: ScheduleKind) {
        if custom.is_closed() {
            // OwnedTasks handles all tasks bound before close.
            return;
        }
        let Some(scheduler) = custom.scheduler.upgrade() else {
            // The last worker has already shut down all owned tasks.
            return;
        };
        let local = with_current(|cx| {
            let cx = cx.filter(|cx| self.ptr_eq(&cx.worker.handle))?;
            let mut core = cx.core.borrow_mut();
            core.as_mut()?.stats.inc_local_schedule_count();
            if kind == ScheduleKind::Wake
                && cx
                    .yielding
                    .with(|waker| waker.is_some_and(|w| task.will_wake(w)))
            {
                kind = ScheduleKind::Yield;
            }
            Some(cx.worker.index)
        });
        let source = if let Some(index) = local {
            ScheduleSource::Worker(index)
        } else {
            self.shared.scheduler_metrics.inc_remote_schedule_count();
            if custom
                .driver_id
                .get()
                .is_some_and(|id| *id == std::thread::current().id())
            {
                ScheduleSource::Driver
            } else {
                ScheduleSource::External
            }
        };
        if catch_unwind(AssertUnwindSafe(|| {
            let runnable = Runnable {
                task: Some(task),
                owner: self as *const Handle as usize,
            };
            scheduler.schedule(runnable, kind, source, &WorkerSet(self))
        }))
        .is_err()
        {
            self.close();
        }
    }
}

impl Worker {
    pub(super) fn set_state(&self, status: WorkerState) {
        self.handle.shared.remotes[self.index]
            .status
            .store(status as usize, Relaxed);
    }

    pub(super) fn select(&self, scheduler: &dyn Scheduler) -> NextTask {
        let result = catch_unwind(AssertUnwindSafe(|| {
            scheduler.next_task(self.index, &WorkerSet(&self.handle))
        }));
        match result {
            Ok(NextTask::Run(task)) if task.owner == &*self.handle as *const Handle as usize => {
                task.task
                    .as_ref()
                    .unwrap()
                    .last_worker()
                    .store(self.index, Relaxed);
                NextTask::Run(task)
            }
            Ok(park @ NextTask::Park(_)) => park,
            // A foreign notification must never reach OwnedTasks::assert_owner,
            // even in builds without debug assertions.
            _ => {
                self.handle.close();
                NextTask::Park(Some(Duration::ZERO))
            }
        }
    }
}

impl Context {
    pub(super) fn park_custom(&self, mut core: Box<Core>, timeout: Option<Duration>) -> Box<Core> {
        let worker = &self.worker;
        let shared = &worker.handle.shared;
        core.stats.end_processing_scheduled_tasks();
        if self.defer.is_empty() {
            if let Some(f) = &shared.config.before_park {
                worker.set_state(WorkerState::Callback);
                f();
            }
            core.stats.about_to_park();
            core.stats.submit(&shared.worker_metrics[worker.index]);
            worker.set_state(WorkerState::Idle);
            // A targeted unpark carries a permit across the select-to-park
            // gap. Always ask the policy again after consuming that permit.
            core.park.as_mut().unwrap().park_worker(timeout);
            worker.set_state(WorkerState::Active);
            core.stats.unparked();
            if let Some(f) = &shared.config.after_unpark {
                worker.set_state(WorkerState::Callback);
                f();
                worker.set_state(WorkerState::Active);
            }
        } else {
            core = self.park_yield(core);
        }
        core.maintenance(worker);
        core.stats.start_processing_scheduled_tasks();
        core
    }
}

// Model a failed blocking-pool submission by never starting the dedicated
// parker. A late start must lose to cleanup through the worker's parker.
#[cfg(all(test, not(loom), feature = "time"))]
#[test]
fn last_core_shuts_down_unstarted_driver() {
    use crate::runtime::{driver, TimerFlavor};

    let (driver, handle) = driver::Driver::new(driver::Cfg {
        enable_io: false,
        enable_time: true,
        enable_pause_time: false,
        start_paused: false,
        nevents: 1024,
        nevents_busy: None,
        timer_flavor: TimerFlavor::Traditional,
    })
    .unwrap();
    let parker = Parker::new(driver);
    let dedicated = DedicatedDriver::new(&parker);
    let mut worker = parker.clone();
    assert!(!handle.time().is_shutdown());
    dedicated.workers_done(&mut worker, &handle);
    assert!(handle.time().is_shutdown());
    assert!(!dedicated.start());
}
