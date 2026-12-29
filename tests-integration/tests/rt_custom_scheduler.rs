//! Exercise the public scheduler boundary from outside the Tokio crate.
#![cfg(not(target_family = "wasm"))]

use std::collections::VecDeque;
use std::future::poll_fn;
use std::sync::{mpsc, Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use tokio::runtime::{
    worker_index, Builder, NextTask, Runnable, ScheduleKind, ScheduleSource, Scheduler, WorkerSet,
    WorkerState,
};
use tokio::task::{self, Id};
use tokio_util::task::JoinQueue;

const LIMIT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq)]
enum Event {
    Submit(Id, ScheduleKind, ScheduleSource, Option<usize>),
    Take(Id, usize),
}

type Log = Arc<Mutex<Vec<Event>>>;

// New work stays local when possible. Move subsequent polls to the next
// worker. No work stealing or global run queue.
struct Ring {
    queues: Vec<Mutex<VecDeque<Runnable>>>,
    log: Log,
}

impl Ring {
    fn new(n: usize, log: Log) -> Self {
        Self {
            queues: (0..n).map(|_| Mutex::default()).collect(),
            log,
        }
    }
}

impl Scheduler for Ring {
    fn schedule(
        &self,
        task: Runnable,
        kind: ScheduleKind,
        source: ScheduleSource,
        workers: &WorkerSet<'_>,
    ) {
        let last = task.last_worker();
        self.log
            .lock()
            .unwrap()
            .push(Event::Submit(task.id(), kind, source, last));
        let target = match (last, source) {
            (Some(w), _) => (w + 1) % self.queues.len(),
            (_, ScheduleSource::Worker(w)) => w,
            _ if workers.state(0) == WorkerState::Callback => 1 % self.queues.len(),
            _ => 0,
        };
        self.queues[target].lock().unwrap().push_back(task);
        workers.notify(target);
    }

    fn next_task(&self, worker: usize, _: &WorkerSet<'_>) -> NextTask {
        let Some(task) = self.queues[worker].lock().unwrap().pop_front() else {
            return NextTask::Park(None);
        };
        self.log
            .lock()
            .unwrap()
            .push(Event::Take(task.id(), worker));
        NextTask::Run(task)
    }
}

#[test]
fn dependency_spawns_follow_the_runtime() {
    let log = Log::default();
    let mut builder = Builder::new_multi_thread();
    builder.worker_threads(2);
    let rt = builder
        .build_with_scheduler(|n| Ring::new(n, log.clone()))
        .unwrap();
    let stock = builder.build().unwrap();
    let spawn = || async {
        // JoinQueue lives in tokio-util and calls tokio::spawn directly.
        let mut queue = JoinQueue::new();
        let abort = queue.spawn(async {
            let id = task::id();
            task::yield_now().await;
            id
        });
        let (joined, inside) = queue.join_next_with_id().await.unwrap().unwrap();
        assert_eq!(abort.id(), joined);
        // CI also type-checks tokio-util against a separate registry Tokio.
        // Keep that crate's ID on its side of the dependency boundary. Match
        // the native child ID directly against the policy events below.
        assert_eq!(joined.to_string(), inside.to_string());
        inside
    };
    let id = rt.block_on(spawn());
    stock.block_on(spawn());
    assert_eq!(
        *log.lock().unwrap(),
        [
            Event::Submit(id, ScheduleKind::Spawn, ScheduleSource::External, None),
            Event::Take(id, 0),
            Event::Submit(id, ScheduleKind::Yield, ScheduleSource::Worker(0), Some(0)),
            Event::Take(id, 1),
        ]
    );
}

#[test]
fn nested_spawn_and_in_poll_wake() {
    let log = Log::default();
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build_with_scheduler(|n| Ring::new(n, log.clone()))
        .unwrap();
    let parent = rt.spawn(async {
        let mut first = true;
        let child = tokio::spawn(poll_fn(move |cx| {
            if first {
                first = false;
                cx.waker().wake_by_ref();
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready((task::id(), worker_index()))
            }
        }));
        child.await.unwrap()
    });
    let (id, worker) = rt.block_on(parent).unwrap();
    assert_eq!(worker, Some(1));
    let log = log.lock().unwrap();
    assert!(log.contains(&Event::Submit(
        id,
        ScheduleKind::Spawn,
        ScheduleSource::Worker(0),
        None
    )));
    assert!(log.contains(&Event::Submit(
        id,
        ScheduleKind::Reschedule,
        ScheduleSource::Worker(0),
        Some(0)
    )));
}

fn callback_race(n: usize) {
    let (entered, wait) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(Some(gate));
    let rt = Builder::new_multi_thread()
        .worker_threads(n)
        .on_thread_park(move || {
            if worker_index() == Some(0) {
                if let Some(gate) = gate.lock().unwrap().take() {
                    entered.send(()).unwrap();
                    gate.recv_timeout(LIMIT).ok();
                }
            }
        })
        .build_with_scheduler(|size| Ring::new(size, Log::default()))
        .unwrap();
    wait.recv_timeout(LIMIT).unwrap();
    let (send, recv) = mpsc::channel();
    rt.spawn(async move { send.send(worker_index()).unwrap() });
    if n == 1 {
        // No further submissions to rescue a lost permit.
        release.send(()).unwrap();
    }
    assert_eq!(recv.recv_timeout(LIMIT).unwrap(), Some(n - 1));
    if n > 1 {
        release.send(()).unwrap();
    }
}

#[test]
fn final_submission_between_select_and_park() {
    callback_race(1);
}

#[test]
fn bypass_unavailable_worker_in_park_callback() {
    callback_race(2);
}

#[test]
fn driver_progress_and_blocking_capacity() {
    let log = Log::default();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build_with_scheduler(|n| Ring::new(n, log.clone()))
        .unwrap();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    // FIFO order ensures accept has returned Pending before the only
    // worker enters the next task. No client can connect before then.
    let accept = rt.spawn(async move { listener.accept().await.unwrap() });
    let id = accept.id();
    let (entered, wait) = mpsc::channel();
    let (send, release) = mpsc::channel();
    let stalled = rt.spawn(async move {
        entered.send(()).unwrap();
        release.recv_timeout(LIMIT).unwrap();
    });
    wait.recv_timeout(LIMIT).unwrap();
    let (done, completed) = mpsc::channel();
    let handle = rt.handle().clone();
    let client = std::thread::spawn(move || {
        handle.block_on(async {
            task::spawn_blocking(move || std::net::TcpStream::connect(addr).unwrap())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
            done.send(()).unwrap();
        });
    });
    // Wall-clock watchdog independent of the runtime under test.
    completed.recv_timeout(LIMIT).unwrap();
    client.join().unwrap();
    send.send(()).unwrap();
    rt.block_on(stalled).unwrap();
    rt.block_on(accept).unwrap();
    assert!(log.lock().unwrap().contains(&Event::Submit(
        id,
        ScheduleKind::Wake,
        ScheduleSource::Driver,
        Some(0)
    )));
}

#[test]
fn blocking_handoff_is_not_a_local_submission() {
    let log = Log::default();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .build_with_scheduler(|n| Ring::new(n, log.clone()))
        .unwrap();
    let parent = rt.spawn(async {
        let child = task::block_in_place(|| {
            let (send, recv) = mpsc::channel();
            let child = tokio::spawn(async move { send.send(task::id()).unwrap() });
            assert_eq!(recv.recv_timeout(LIMIT).unwrap(), child.id());
            child
        });
        let id = child.id();
        child.await.unwrap();
        id
    });
    let id = rt.block_on(parent).unwrap();
    assert!(log.lock().unwrap().contains(&Event::Submit(
        id,
        ScheduleKind::Spawn,
        ScheduleSource::External,
        None
    )));
}

// A mailbox gives the test precise control over the publication boundary.
// With no receiver a notification is rejected. A second instance may
// deliberately return another runtime's notification.
struct Mailbox {
    send: mpsc::Sender<Runnable>,
    take: Mutex<Option<Runnable>>,
}

impl Scheduler for Mailbox {
    fn schedule(&self, task: Runnable, _: ScheduleKind, _: ScheduleSource, _: &WorkerSet<'_>) {
        let _ = self.send.send(task);
    }

    fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
        self.take
            .lock()
            .unwrap()
            .take()
            .map_or(NextTask::Park(None), NextTask::Run)
    }
}

fn mailbox(take: Option<Runnable>) -> (tokio::runtime::Runtime, mpsc::Receiver<Runnable>) {
    let (send, recv) = mpsc::channel();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .build_with_scheduler(|_| Mailbox {
            send,
            take: Mutex::new(take),
        })
        .unwrap();
    (rt, recv)
}

#[test]
fn rejected_runnable_cancels_task() {
    let (rt, recv) = mailbox(None);
    drop(recv);
    let join = rt.spawn(async { unreachable!() });
    assert!(join.is_finished());
    assert!(rt.block_on(join).unwrap_err().is_cancelled());
    assert_eq!(rt.metrics().num_alive_tasks(), 0);
}

#[test]
fn foreign_runnable_never_runs() {
    let (owner, recv) = mailbox(None);
    let (drop_tx, drop_rx) = mpsc::channel();
    let join = owner.spawn(async move { drop_tx.send(()).unwrap() });
    let task = recv.recv_timeout(LIMIT).unwrap();
    let (other, _) = mailbox(Some(task));
    assert_eq!(
        drop_rx.recv_timeout(LIMIT),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    assert!(owner.block_on(join).unwrap_err().is_cancelled());
    drop(other);
}

#[test]
fn submission_overlaps_shutdown() {
    struct Paused(mpsc::SyncSender<Runnable>, mpsc::Sender<()>);
    impl Scheduler for Paused {
        fn schedule(
            &self,
            task: Runnable,
            _: ScheduleKind,
            _: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            // Hold the publishing thread across shutdown. A late notify must
            // not need a live worker or a live driver.
            self.1.send(()).unwrap();
            self.0.send(task).unwrap();
            workers.notify(0);
        }
        fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
            NextTask::Park(None)
        }
    }
    let (send, recv) = mpsc::sync_channel(0);
    let (started, wait) = mpsc::channel();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build_with_scheduler(|_| Paused(send, started))
        .unwrap();
    let handle = rt.handle().clone();
    let sender = std::thread::spawn(move || handle.spawn(async { unreachable!() }));
    wait.recv_timeout(LIMIT).unwrap();
    drop(rt);
    let retained = recv.recv_timeout(LIMIT).unwrap();
    let join = sender.join().unwrap();
    assert!(join.is_finished());
    assert!(retained.is_cancelled());
    drop(retained);
    assert!(recv.recv_timeout(LIMIT).is_err());
}

// Pause at the real dispatch and poll boundaries. Each receipt represents
// one linearized step, so the test does not need a clock to order actors.
mod lifecycle {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
    use std::task::Waker;

    enum Step {
        Selected(mpsc::Sender<()>),
        Poll(Waker, mpsc::Sender<bool>),
        Returned,
    }

    struct Controlled {
        ready: Mutex<VecDeque<Runnable>>,
        events: mpsc::Sender<Step>,
        ran: AtomicBool,
    }

    impl Scheduler for Controlled {
        fn schedule(
            &self,
            task: Runnable,
            _: ScheduleKind,
            _: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            self.ready.lock().unwrap().push_back(task);
            workers.notify(0);
        }

        fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
            if self.ran.swap(false, SeqCst) {
                let _ = self.events.send(Step::Returned);
            }
            let Some(task) = self.ready.lock().unwrap().pop_front() else {
                return NextTask::Park(None);
            };
            let (send, wait) = mpsc::channel();
            let _ = self.events.send(Step::Selected(send));
            let _ = wait.recv_timeout(LIMIT);
            self.ran.store(true, SeqCst);
            NextTask::Run(task)
        }
    }

    struct CountDrop(Arc<AtomicUsize>);
    impl Drop for CountDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Abort {
        Never,
        Queued,
        Running,
        Idle,
        Requeued,
    }

    #[test]
    fn replay_lifecycle() {
        use Abort::*;
        for abort in [Never, Queued, Running, Idle, Requeued] {
            for during_poll in [false, true] {
                if abort == Idle && during_poll {
                    continue;
                }
                for detach in [false, true] {
                    replay(abort, during_poll, detach);
                }
            }
        }
    }

    fn replay(abort: Abort, during_poll: bool, detach: bool) {
        use Abort::*;
        let (events, steps) = mpsc::channel();
        let next = || steps.recv_timeout(LIMIT).unwrap();
        let select = || match next() {
            Step::Selected(permit) => permit,
            _ => panic!("unexpected dispatch for {abort:?}"),
        };
        let rt = Builder::new_multi_thread()
            .worker_threads(1)
            .build_with_scheduler(|_| Controlled {
                ready: Mutex::default(),
                events: events.clone(),
                ran: AtomicBool::new(false),
            })
            .unwrap();
        let drops = Arc::new(AtomicUsize::new(0));
        let guard = CountDrop(drops.clone());
        let join = rt.spawn(poll_fn(move |cx| {
            let _ = &guard;
            let (resume, wait) = mpsc::channel();
            events.send(Step::Poll(cx.waker().clone(), resume)).unwrap();
            if wait.recv_timeout(LIMIT).unwrap() {
                Poll::Ready(42)
            } else {
                Poll::Pending
            }
        }));
        let cancel = join.abort_handle();
        let join = (!detach).then_some(join);
        let first = select();
        if abort == Queued {
            cancel.abort();
        }
        first.send(()).unwrap();
        let mut retained = None;
        // Cancellation dominates any subsequent poll. Repeated notifications
        // before a dispatch entitle the future to exactly one additional poll.
        if abort != Queued {
            let Step::Poll(waker, resume) = next() else {
                panic!("first poll")
            };
            if during_poll {
                waker.wake_by_ref();
                waker.wake_by_ref();
            }
            if abort == Running {
                cancel.abort();
            }
            resume.send(false).unwrap();
            assert!(matches!(next(), Step::Returned));
            if abort != Running {
                assert_eq!(drops.load(SeqCst), 0);
                if abort == Idle {
                    cancel.abort();
                }
                waker.wake_by_ref();
                waker.wake_by_ref();
                let second = select();
                if abort == Requeued {
                    cancel.abort();
                }
                second.send(()).unwrap();
                if abort == Never {
                    let Step::Poll(_, resume) = next() else {
                        panic!("second poll")
                    };
                    resume.send(true).unwrap();
                }
            }
            retained = Some(waker);
        }
        if abort != Running {
            assert!(matches!(next(), Step::Returned));
        }
        assert_eq!(drops.load(SeqCst), 1);
        assert!(cancel.is_finished());
        assert_eq!(rt.metrics().num_alive_tasks(), 0);
        if let Some(join) = join {
            let result = rt.block_on(join);
            if abort == Never {
                assert_eq!(result.unwrap(), 42);
            } else {
                assert!(result.unwrap_err().is_cancelled());
            }
        }
        cancel.abort();
        drop(rt);
        if let Some(waker) = retained {
            waker.wake();
        }
        assert!(matches!(
            steps.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        assert_eq!(drops.load(SeqCst), 1);
    }
}

#[test]
fn rejection_from_driver_reenters_scheduler() {
    struct RejectDriver(Ring);
    impl Scheduler for RejectDriver {
        fn schedule(
            &self,
            task: Runnable,
            kind: ScheduleKind,
            source: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            if kind == ScheduleKind::Wake
                && source == ScheduleSource::Driver
                && task.last_worker() == Some(0)
            {
                // Only the child belongs to worker zero. The parent is moved
                // to worker one before awaiting it.
                drop(task);
            } else {
                self.0.schedule(task, kind, source, workers);
            }
        }

        fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask {
            self.0.next_task(worker, workers)
        }
    }

    struct Reenter(tokio::runtime::Handle, mpsc::Sender<()>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            let send = self.1.clone();
            self.0.spawn(async move { send.send(()).unwrap() });
        }
    }

    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build_with_scheduler(|n| RejectDriver(Ring::new(n, Log::default())))
        .unwrap();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let (send, reentered) = mpsc::channel();
    let guard = Reenter(rt.handle().clone(), send);
    let child = rt.spawn(async move {
        let _guard = guard;
        listener.accept().await.unwrap()
    });
    let (send, waiting) = mpsc::channel();
    let (finish, joined) = mpsc::channel();
    let parent = rt.spawn(async move {
        // The single FIFO for worker zero has already polled the child.
        task::yield_now().await;
        let mut child = child;
        poll_fn(|cx| {
            use std::future::Future;
            use std::pin::Pin;
            let poll = Pin::new(&mut child).poll(cx);
            if poll.is_pending() {
                send.send(()).unwrap();
            }
            poll
        })
        .await
        .unwrap_err()
        .is_cancelled()
    });
    waiting.recv_timeout(LIMIT).unwrap();
    // Fence the parent returning Pending with another dispatch on worker one.
    rt.spawn(async move {
        task::yield_now().await;
        finish.send(()).unwrap();
    });
    joined.recv_timeout(LIMIT).unwrap();
    let _socket = std::net::TcpStream::connect(addr).unwrap();
    reentered.recv_timeout(LIMIT).unwrap();
    assert!(rt.block_on(parent).unwrap());
}

#[test]
fn yield_reaches_policy_before_next_selection() {
    let log = Log::default();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .event_interval(u32::MAX)
        .build_with_scheduler(|n| Ring::new(n, log.clone()))
        .unwrap();
    let join = rt.spawn(async {
        let next = tokio::spawn(async {});
        task::yield_now().await;
        next.await.unwrap();
    });
    let id = join.id();
    rt.block_on(join).unwrap();
    let log = log.lock().unwrap();
    let yielded = log
        .iter()
        .position(|e| matches!(e, Event::Submit(task, ScheduleKind::Yield, _, _) if *task == id))
        .unwrap();
    let next = log
        .iter()
        .position(|e| matches!(e, Event::Take(task, _) if *task != id))
        .unwrap();
    assert!(yielded < next);
}

// Keep all outside submissions queued until the last producer publishes.
// A single FIFO with cyclic notification is deliberately unlike Ring.
#[test]
fn bounded_dispatch_work() {
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

    #[derive(Default)]
    struct Counts {
        published: AtomicUsize,
        checked: AtomicUsize,
        taken: AtomicUsize,
        notified: AtomicUsize,
    }

    struct Batch {
        workers: usize,
        depth: usize,
        counts: Arc<Counts>,
        queue: Mutex<VecDeque<Runnable>>,
    }

    impl Scheduler for Batch {
        fn schedule(
            &self,
            task: Runnable,
            _: ScheduleKind,
            _: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            self.queue.lock().unwrap().push_back(task);
            let n = self.counts.published.fetch_add(1, Relaxed) + 1;
            if n == self.depth {
                for w in 0..self.workers {
                    workers.notify(w);
                }
                self.counts.notified.fetch_add(self.workers, Relaxed);
            } else if n > self.depth {
                workers.notify(n % self.workers);
                self.counts.notified.fetch_add(1, Relaxed);
            }
        }

        fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
            self.counts.checked.fetch_add(1, Relaxed);
            if self.counts.published.load(Relaxed) >= self.depth {
                if let Some(task) = self.queue.lock().unwrap().pop_front() {
                    self.counts.taken.fetch_add(1, Relaxed);
                    return NextTask::Run(task);
                }
            }
            NextTask::Park(None)
        }

        fn queue_depth(&self, _: Option<usize>) -> usize {
            self.queue.lock().unwrap().len()
        }
    }

    for size in [1, 2, 4] {
        for (workers, depth, producers, fanout) in [
            (size, 32, 1, 2),
            (2, 32 * size, 1, 2),
            (2, 32, size, 2),
            (2, 32, 1, 2 * size),
            (size, 32 * size, size, 2 * size),
        ] {
            let counts = Arc::new(Counts::default());
            let rt = Builder::new_multi_thread()
                .worker_threads(workers)
                .build_with_scheduler(|workers| Batch {
                    workers,
                    depth,
                    counts: counts.clone(),
                    queue: Mutex::default(),
                })
                .unwrap();
            let (send, done) = mpsc::channel();
            std::thread::scope(|scope| {
                for i in 0..producers {
                    let send = send.clone();
                    let rt = &rt;
                    scope.spawn(move || {
                        for _ in (i..depth).step_by(producers) {
                            let send = send.clone();
                            rt.spawn(async move {
                                for _ in 0..fanout {
                                    let send = send.clone();
                                    tokio::spawn(async move {
                                        task::yield_now().await;
                                        send.send(()).unwrap();
                                    });
                                }
                            });
                        }
                    });
                }
            });
            drop(send);
            for _ in 0..depth * fanout {
                done.recv_timeout(LIMIT).unwrap();
            }
            assert_eq!(rt.metrics().global_queue_depth(), 0);
            drop(rt);
            let expected = depth * (1 + 2 * fanout);
            let published = counts.published.load(Relaxed);
            let taken = counts.taken.load(Relaxed);
            let checked = counts.checked.load(Relaxed);
            let notified = counts.notified.load(Relaxed);
            eprintln!("workers={workers} depth={depth} producers={producers} fanout={fanout} published={published} taken={taken} checked={checked} notified={notified}");
            assert_eq!(published, expected);
            assert_eq!(taken, expected);
            assert_eq!(notified, expected - depth + workers);
        }
    }
}

#[test]
fn shutdown_interrupts_a_continuously_ready_queue() {
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .event_interval(u32::MAX)
        .build_with_scheduler(|n| Ring::new(n, Log::default()))
        .unwrap();
    let (started, running) = mpsc::channel();
    let mut started = Some(started);
    let join = rt.spawn(poll_fn(move |cx| {
        if let Some(started) = started.take() {
            started.send(()).unwrap();
        }
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    }));
    running.recv_timeout(LIMIT).unwrap();
    // Bound even a broken scheduler. Abort also stops a regressed worker.
    rt.shutdown_timeout(Duration::from_millis(500));
    let finished = join.is_finished();
    join.abort();
    assert!(finished);
}

#[test]
fn timed_rescue_while_original_worker_is_polling() {
    struct Rescue(Mutex<VecDeque<Runnable>>);
    impl Scheduler for Rescue {
        fn schedule(
            &self,
            task: Runnable,
            _: ScheduleKind,
            _: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            self.0.lock().unwrap().push_back(task);
            workers.notify(0);
        }
        fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask {
            if worker == 0 || workers.state(0) == WorkerState::Polling {
                if let Some(task) = self.0.lock().unwrap().pop_front() {
                    return NextTask::Run(task);
                }
            }
            NextTask::Park((worker == 1).then_some(Duration::from_millis(1)))
        }
    }
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build_with_scheduler(|_| Rescue(Mutex::default()))
        .unwrap();
    let (started, running) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let held = rt.spawn(async move {
        started.send(worker_index()).unwrap();
        wait.recv_timeout(LIMIT).unwrap();
    });
    assert_eq!(running.recv_timeout(LIMIT).unwrap(), Some(0));
    let (done, signal) = mpsc::channel();
    rt.spawn(async move { done.send(worker_index()).unwrap() });
    assert_eq!(signal.recv_timeout(LIMIT).unwrap(), Some(1));
    release.send(()).unwrap();
    rt.block_on(held).unwrap();
}

#[test]
#[cfg(panic = "unwind")]
fn panic_closes_workers_and_driver() {
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    struct Broken;
    impl Scheduler for Broken {
        fn schedule(&self, _: Runnable, _: ScheduleKind, _: ScheduleSource, _: &WorkerSet<'_>) {
            panic!("policy failed")
        }
        fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
            NextTask::Park(None)
        }
    }
    for enable_time in [true, false] {
        let started = Arc::new(AtomicUsize::new(0));
        let stopped = Arc::new(AtomicUsize::new(0));
        let mut builder = Builder::new_multi_thread();
        if enable_time {
            builder.enable_time();
        }
        let rt = builder
            .worker_threads(1)
            .on_thread_start({
                let started = started.clone();
                move || {
                    started.fetch_add(1, SeqCst);
                }
            })
            .on_thread_stop({
                let stopped = stopped.clone();
                move || {
                    stopped.fetch_add(1, SeqCst);
                }
            })
            .build_with_scheduler(|_| Broken)
            .unwrap();
        let handle = rt.spawn(async {});
        drop(rt);
        assert!(handle.is_finished());
        assert_eq!(started.load(SeqCst), if enable_time { 2 } else { 1 });
        assert_eq!(started.load(SeqCst), stopped.load(SeqCst));
    }
}

#[test]
fn rejected_join_chain_has_bounded_stack() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

    #[derive(Default)]
    struct Probe {
        reject: AtomicBool,
        depth: AtomicUsize,
        peak: AtomicUsize,
    }

    struct Fence {
        remaining: usize,
        ready: Option<mpsc::Sender<()>>,
    }

    struct RejectWake(Ring, Arc<Probe>, Mutex<Fence>);
    impl Scheduler for RejectWake {
        fn schedule(
            &self,
            task: Runnable,
            kind: ScheduleKind,
            source: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            if kind == ScheduleKind::Wake && self.1.reject.load(SeqCst) {
                let depth = self.1.depth.fetch_add(1, SeqCst) + 1;
                self.1.peak.fetch_max(depth, SeqCst);
                drop(task);
                self.1.depth.fetch_sub(1, SeqCst);
            } else {
                self.0.schedule(task, kind, source, workers);
            }
        }

        fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask {
            // On the sole worker, the call after the final selection proves
            // that every parent returned Pending with its join waker installed.
            let mut fence = self.2.lock().unwrap();
            if fence.remaining == 0 {
                if let Some(ready) = fence.ready.take() {
                    ready.send(()).unwrap();
                }
            }
            let next = self.0.next_task(worker, workers);
            if matches!(next, NextTask::Run(_)) {
                fence.remaining -= 1;
            }
            next
        }
    }

    struct Guard(Arc<AtomicUsize>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.fetch_add(1, SeqCst);
        }
    }

    let mut peaks = Vec::new();
    for parents in [8, 16, 32] {
        let probe = Arc::new(Probe::default());
        let (ready, pending) = mpsc::channel();
        let fence = Mutex::new(Fence {
            remaining: parents + 1,
            ready: Some(ready),
        });
        let rt = Builder::new_multi_thread()
            .worker_threads(1)
            .build_with_scheduler(|n| {
                RejectWake(Ring::new(n, Log::default()), probe.clone(), fence)
            })
            .unwrap();
        let drops: Vec<_> = (0..=parents)
            .map(|_| Arc::new(AtomicUsize::new(0)))
            .collect();
        let leaf = Guard(drops[0].clone());
        let mut join = rt.spawn(async move {
            let _guard = leaf;
            std::future::pending::<()>().await
        });
        let abort = join.abort_handle();
        for count in &drops[1..] {
            let guard = Guard(count.clone());
            join = rt.spawn(async move {
                let _guard = guard;
                let _ = join.await;
            });
        }
        pending.recv_timeout(LIMIT).unwrap();
        assert_eq!(rt.metrics().num_alive_tasks(), parents + 1);
        probe.reject.store(true, SeqCst);
        abort.abort();
        assert!(join.is_finished());
        assert!(rt.block_on(join).unwrap_err().is_cancelled());
        assert!(drops.iter().all(|count| count.load(SeqCst) == 1));
        assert_eq!(rt.metrics().num_alive_tasks(), 0);
        peaks.push(probe.peak.load(SeqCst));
    }
    assert_eq!(peaks, [2, 2, 2]);
}

#[test]
fn rejecting_yield_does_not_reject_join_wake() {
    struct RejectYield(Ring);
    impl Scheduler for RejectYield {
        fn schedule(
            &self,
            task: Runnable,
            kind: ScheduleKind,
            source: ScheduleSource,
            workers: &WorkerSet<'_>,
        ) {
            if kind != ScheduleKind::Yield {
                self.0.schedule(task, kind, source, workers);
            }
        }

        fn next_task(&self, worker: usize, workers: &WorkerSet<'_>) -> NextTask {
            self.0.next_task(worker, workers)
        }
    }

    let log = Log::default();
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .build_with_scheduler(|n| RejectYield(Ring::new(n, log.clone())))
        .unwrap();
    let parent = rt.spawn(async {
        tokio::spawn(task::yield_now())
            .await
            .unwrap_err()
            .is_cancelled()
    });
    let id = parent.id();
    assert!(rt.block_on(parent).unwrap());
    assert!(log.lock().unwrap().contains(&Event::Submit(
        id,
        ScheduleKind::Wake,
        ScheduleSource::Worker(0),
        Some(0)
    )));
}

#[cfg(all(tokio_unstable, panic = "unwind"))]
#[test]
fn custom_queue_metrics_validate_worker_even_after_shutdown() {
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .build_with_scheduler(|n| Ring::new(n, Log::default()))
        .unwrap();
    let metrics = rt.metrics();
    let check = || {
        assert_eq!(metrics.worker_local_queue_depth(0), 0);
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            metrics.worker_local_queue_depth(1)
        }))
        .is_err());
    };
    check();
    drop(rt);
    check();
}

// Register a waker with the actual resource driver, independent of any task.
struct Signal(mpsc::Sender<()>);
impl std::task::Wake for Signal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

fn timer_with_waker(
    duration: Duration,
    waker: std::task::Waker,
) -> std::pin::Pin<Box<tokio::time::Sleep>> {
    use std::future::Future;
    let mut timer = Box::pin(tokio::time::sleep(duration));
    let mut cx = std::task::Context::from_waker(&waker);
    assert!(timer.as_mut().poll(&mut cx).is_pending());
    timer
}

#[test]
fn shutdown_keeps_driver_alive_through_last_poll() {
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build_with_scheduler(|n| Ring::new(n, Log::default()))
        .unwrap();
    let (started, running) = mpsc::channel();
    let (wake, signal) = mpsc::channel();
    let handle = rt.handle().clone();
    let task = rt.spawn(async move {
        started.send(()).unwrap();
        // Stay in this poll until the driver processes the independent timer.
        signal.recv_timeout(LIMIT).unwrap();
        tokio::time::sleep(LIMIT).await;
    });
    running.recv_timeout(LIMIT).unwrap();
    let _enter = handle.enter();
    let _timer = timer_with_waker(Duration::from_millis(50), Arc::new(Signal(wake)).into());
    rt.shutdown_background();
    assert!(handle.block_on(task).unwrap_err().is_cancelled());
}

#[cfg(panic = "unwind")]
#[test]
fn panicking_timer_waker_closes_scheduler_and_releases_other_timers() {
    struct PanicOnWake;
    impl std::task::Wake for PanicOnWake {
        fn wake(self: Arc<Self>) {
            panic!("driver waker failed");
        }
    }

    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_time()
        .build_with_scheduler(|n| Ring::new(n, Log::default()))
        .unwrap();
    let _enter = rt.enter();
    let waiting = rt.spawn(std::future::pending::<()>());
    let (send, released) = mpsc::channel();
    let _other = timer_with_waker(Duration::from_secs(3600), Arc::new(Signal(send)).into());
    let _failing = timer_with_waker(Duration::from_millis(10), Arc::new(PanicOnWake).into());
    released.recv_timeout(LIMIT).unwrap();
    assert!(rt.block_on(waiting).unwrap_err().is_cancelled());
    assert!(rt.block_on(rt.spawn(async {})).unwrap_err().is_cancelled());
}
