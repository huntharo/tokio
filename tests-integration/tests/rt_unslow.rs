//! Exercise policy decisions with the real task harness, parker and driver.
#![cfg(not(target_family = "wasm"))]

use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use tokio::runtime::{
    worker_index, Builder, NextTask, Runnable, Runtime, ScheduleKind, ScheduleSource, Scheduler,
    Unslow, WorkerSet,
};
use tokio::task::{self, Id};
use tokio_util::task::JoinQueue;

const LIMIT: Duration = Duration::from_secs(10);

fn runtime(workers: usize, owners: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build_with_scheduler(|n| Unslow::new(n, owners))
        .unwrap()
}

fn here() -> usize {
    worker_index().unwrap()
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum Event {
    Queued(Id, ScheduleKind, ScheduleSource),
    Selected(Id, usize),
}

type Log = Arc<Mutex<Vec<Event>>>;

struct Trace(Unslow, Log);

impl Scheduler for Trace {
    fn schedule(
        &self,
        task: Runnable,
        kind: ScheduleKind,
        source: ScheduleSource,
        set: &WorkerSet<'_>,
    ) {
        self.1
            .lock()
            .unwrap()
            .push(Event::Queued(task.id(), kind, source));
        self.0.schedule(task, kind, source, set);
    }

    fn next_task(&self, worker: usize, set: &WorkerSet<'_>) -> NextTask {
        let action = self.0.next_task(worker, set);
        if let NextTask::Run(task) = &action {
            self.1
                .lock()
                .unwrap()
                .push(Event::Selected(task.id(), worker));
        }
        action
    }

    fn queue_depth(&self, worker: Option<usize>) -> usize {
        self.0.queue_depth(worker)
    }
}

#[test]
fn dependency_and_sibling_runtime() {
    let log = Log::default();
    let mut builder = Builder::new_multi_thread();
    builder.worker_threads(2);
    let policy = Unslow::new(2, 2);
    let metrics = policy.metrics();
    let custom = builder
        .build_with_scheduler(|_| Trace(policy, log.clone()))
        .unwrap();
    let stock = builder.build().unwrap();
    let run = || async {
        let mut queue = JoinQueue::new();
        let child = queue.spawn(async { (task::id(), here()) });
        let (joined, (running, worker)) = queue.join_next_with_id().await.unwrap().unwrap();
        assert_eq!(child.id(), joined);
        // The unpatched lint build has two nominally distinct ID types.
        assert_eq!(joined.to_string(), running.to_string());
        (running, worker)
    };
    let (id, worker) = custom.block_on(run());
    let (other, _) = stock.block_on(run());
    assert_ne!(id, other);
    assert_eq!(metrics.selections(), 1);
    assert_eq!(
        *log.lock().unwrap(),
        [
            Event::Queued(id, ScheduleKind::Spawn, ScheduleSource::External),
            Event::Selected(id, worker),
        ]
    );
}

#[test]
fn local_children_and_worker_wakes_stay_home() {
    let rt = runtime(4, 4);
    let root = rt.spawn(async {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let home = here();
        let child = tokio::spawn(async move {
            let before = here();
            rx.await.unwrap();
            (before, here())
        });
        task::yield_now().await;
        tx.send(()).unwrap();
        assert_eq!(child.await.unwrap(), (home, home));
    });
    rt.block_on(root).unwrap();
}

#[test]
fn driver_timer_and_blocking_paths() {
    let rt = runtime(2, 2);
    let root = rt.spawn(async {
        let handle = tokio::runtime::Handle::current();
        let id = handle.id();
        let nested = task::block_in_place(|| {
            handle.block_on(async {
                task::spawn_blocking(move || {
                    assert_eq!(tokio::runtime::Handle::current().id(), id);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        tokio::runtime::Handle::current().id()
                    })
                })
                .await
                .unwrap()
                .await
                .unwrap()
            })
        });
        assert_eq!(nested, id);
    });
    rt.block_on(root).unwrap();
}

#[test]
fn blocked_parent_and_tight_parent_release_their_children() {
    for (workers, owners) in [(2, 2), (2, 1), (6, 2)] {
        for tight in [false, true] {
            let rt = runtime(workers, owners);
            let root = rt.spawn(async move {
                let parent = here();
                let (tx, rx) = mpsc::channel();
                let child = tokio::spawn(async move {
                    tx.send(here()).unwrap();
                    task::yield_now().await;
                });
                let worker = if tight {
                    let start = Instant::now();
                    loop {
                        if let Ok(worker) = rx.try_recv() {
                            break worker;
                        }
                        assert!(start.elapsed() < LIMIT);
                        std::hint::spin_loop();
                    }
                } else {
                    rx.recv_timeout(LIMIT).unwrap()
                };
                assert_ne!(worker, parent);
                if workers > owners {
                    assert_eq!(worker % owners, parent % owners);
                }
                child.await.unwrap();
                // A superseded driver can still submit and reschedule.
                tokio::spawn(async { task::yield_now().await })
                    .await
                    .unwrap();
            });
            rt.block_on(root).unwrap();
        }
    }
}

#[test]
fn every_driver_stalled_with_a_local_reserve() {
    let rt = runtime(4, 2);
    let (tx, rx) = mpsc::channel();
    let mut gates = Vec::new();
    let mut roots = Vec::new();
    for _ in 0..2 {
        let (go, wait) = mpsc::channel();
        gates.push(go);
        let tx = tx.clone();
        roots.push(rt.spawn(async move {
            let parent = here();
            tx.send(parent).unwrap();
            wait.recv_timeout(LIMIT).unwrap();
            let (tx, rx) = mpsc::channel();
            tokio::spawn(async move { tx.send(here()).unwrap() });
            let other = rx.recv_timeout(LIMIT).unwrap();
            assert_ne!(parent, other);
            assert_eq!(parent % 2, other % 2);
        }));
    }
    assert_ne!(
        rx.recv_timeout(LIMIT).unwrap() % 2,
        rx.recv_timeout(LIMIT).unwrap() % 2
    );
    for go in gates {
        go.send(()).unwrap();
    }
    for root in roots {
        rt.block_on(root).unwrap();
    }
}

#[test]
fn outside_wake_escapes_an_occupied_owner() {
    let rt = runtime(2, 2);
    let (ready, wait) = mpsc::channel();
    let (release, gate) = mpsc::channel::<()>();
    let (done, result) = mpsc::channel();
    let holder = rt.spawn(async move {
        let home = here();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let child = tokio::spawn(async move {
            rx.await.unwrap();
            done.send(here()).unwrap();
        });
        task::yield_now().await;
        ready.send((home, tx)).unwrap();
        gate.recv_timeout(LIMIT).unwrap();
        child.await.unwrap();
    });
    let (home, wake) = wait.recv_timeout(LIMIT).unwrap();
    wake.send(()).unwrap();
    let outcome = result.recv_timeout(LIMIT);
    release.send(()).unwrap();
    rt.block_on(holder).unwrap();
    assert_ne!(home, outcome.unwrap());
}

#[test]
fn publish_during_before_park() {
    for n in [1, 2] {
        let (entered, held) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        let gate = Mutex::new(Some(gate));
        let rt = Builder::new_multi_thread()
            .worker_threads(n)
            .on_thread_park(move || {
                if here() == 0 {
                    if let Some(wait) = gate.lock().unwrap().take() {
                        entered.send(()).unwrap();
                        let _ = wait.recv_timeout(LIMIT);
                    }
                }
            })
            .build_with_scheduler(|n| Unslow::new(n, n))
            .unwrap();
        held.recv_timeout(LIMIT).unwrap();
        let (tx, rx) = mpsc::channel();
        rt.spawn(async move { tx.send(here()).unwrap() });
        if n == 1 {
            release.send(()).unwrap();
        }
        assert_eq!(rx.recv_timeout(LIMIT).unwrap(), n - 1);
        if n == 2 {
            release.send(()).unwrap();
        }
    }
}

#[test]
fn all_primary_park_callbacks_held() {
    let (tx, rx) = mpsc::channel();
    let mut releases = Vec::new();
    let gates: Vec<_> = (0..2)
        .map(|_| {
            let (release, gate) = mpsc::channel::<()>();
            releases.push(release);
            Mutex::new(Some(gate))
        })
        .collect();
    let rt = Builder::new_multi_thread()
        .worker_threads(4)
        .on_thread_park(move || {
            if let Some(slot) = gates.get(here()) {
                if let Some(gate) = slot.lock().unwrap().take() {
                    tx.send(()).unwrap();
                    let _ = gate.recv_timeout(LIMIT);
                }
            }
        })
        .build_with_scheduler(|n| Unslow::new(n, 2))
        .unwrap();
    for _ in 0..2 {
        rx.recv_timeout(LIMIT).unwrap();
    }
    let (tx, rx) = mpsc::channel();
    rt.spawn(async move {
        let _ = tx.send(here());
    });
    let ran = rx.recv_timeout(LIMIT);
    drop(releases);
    assert!(ran.unwrap() >= 2);
}

#[test]
fn deferred_resumption_under_socket_wakes() {
    for explicit_yield in [true, false] {
        let log = Log::default();
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build_with_scheduler(|n| Trace(Unslow::new(n, n), log.clone()))
            .unwrap();
        let (tx, order) = mpsc::channel();
        let mut addresses = Vec::new();
        let mut readers = Vec::new();
        for _ in 0..2 {
            let socket = rt
                .block_on(tokio::net::UdpSocket::bind("127.0.0.1:0"))
                .unwrap();
            addresses.push(socket.local_addr().unwrap());
            let tx = tx.clone();
            let (ready, wait) = mpsc::channel();
            readers.push(rt.spawn(async move {
                ready.send(()).unwrap();
                socket.recv(&mut [0]).await.unwrap();
                tx.send("read").unwrap();
            }));
            wait.recv_timeout(LIMIT).unwrap();
        }
        // Both workers enter a different poll before either packet is sent.
        let (tx1, rx1) = mpsc::channel::<()>();
        let (held, wait) = mpsc::channel();
        let holder = rt.spawn(async move {
            held.send(()).unwrap();
            let _ = rx1.recv_timeout(LIMIT);
        });
        wait.recv_timeout(LIMIT).unwrap();
        let (go, gate) = mpsc::channel();
        let (held, wait) = mpsc::channel();
        let deferred = rt.spawn(async move {
            held.send(()).unwrap();
            gate.recv_timeout(LIMIT).unwrap();
            if explicit_yield {
                task::yield_now().await;
            } else {
                let mut pending = true;
                poll_fn(move |cx| {
                    if std::mem::take(&mut pending) {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        Poll::Ready(())
                    }
                })
                .await;
            }
            tx.send("resume").unwrap();
        });
        wait.recv_timeout(LIMIT).unwrap();
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        for addr in addresses {
            socket.send_to(&[1], addr).unwrap();
        }
        let start = Instant::now();
        while rt.metrics().global_queue_depth() != 2 {
            assert!(start.elapsed() < LIMIT);
            std::thread::yield_now();
        }
        go.send(()).unwrap();
        let observed = [(); 3].map(|_| order.recv_timeout(LIMIT).unwrap());
        drop(tx1);
        let id = deferred.id();
        rt.block_on(deferred).unwrap();
        rt.block_on(holder).unwrap();
        for reader in readers {
            rt.block_on(reader).unwrap();
        }
        let expected = if explicit_yield {
            ScheduleKind::Yield
        } else {
            ScheduleKind::Reschedule
        };
        let events = log.lock().unwrap();
        assert!(events
            .iter()
            .any(|e| matches!(e, Event::Queued(t, k, _) if *t == id && *k == expected)));
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(
                    e,
                    Event::Queued(_, ScheduleKind::Wake, ScheduleSource::Driver)
                ))
                .count(),
            2
        );
        eprintln!("{expected:?} with two pending reads {observed:?}");
        assert_eq!(observed.iter().filter(|&&s| s == "resume").count(), 1);
    }
}

#[test]
fn single_owner_yield_joins_the_fifo() {
    let rt = runtime(1, 1);
    let finished = Arc::new(AtomicUsize::new(0));
    let work = finished.clone();
    let root = rt.spawn(async move {
        for _ in 0..256 {
            let work = work.clone();
            tokio::spawn(async move {
                work.fetch_add(1, SeqCst);
            });
        }
        task::yield_now().await;
        work.load(SeqCst)
    });
    assert_eq!(rt.block_on(root).unwrap(), 256);
}

struct Guard(Arc<AtomicUsize>);
impl Drop for Guard {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

// One-worker deterministic replay. The only worker can be at a poll,
// executing a fence, or parked. Sending a sequence of duplicate wakes
// inside a fence grants exactly one poll, regardless of the wake count.
#[test]
fn lifecycle_ledger() {
    let rt = runtime(1, 1);
    let runs = std::env::var("MBT_RUNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    for seed in 0..runs {
        let drops = Arc::new(AtomicUsize::new(0));
        let guard = Guard(drops.clone());
        let (events, rx) = mpsc::channel::<(Waker, mpsc::Sender<bool>)>();
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let job = rt.spawn(poll_fn(move |cx| {
            let _ = &guard;
            count.fetch_add(1, SeqCst);
            let (resume, wait) = mpsc::channel();
            events.send((cx.waker().clone(), resume)).unwrap();
            if wait.recv_timeout(LIMIT).unwrap() {
                Poll::Ready(17)
            } else {
                Poll::Pending
            }
        }));
        let abort = job.abort_handle();
        let job = (seed % 2 == 0).then_some(job);
        let (waker, resume) = rx.recv_timeout(LIMIT).unwrap();
        let duplicate = || {
            for _ in 0..(1 + seed % 7) {
                waker.wake_by_ref();
            }
        };
        let phase = (seed / 2) % 5;
        if phase == 0 {
            abort.abort();
        }
        if phase <= 1 {
            duplicate();
        }
        resume.send(false).unwrap();
        if phase >= 2 {
            let (a, b) = mpsc::channel();
            let (go, held) = mpsc::channel();
            let fence = rt.spawn(async move {
                a.send(()).unwrap();
                held.recv_timeout(LIMIT).unwrap();
            });
            b.recv_timeout(LIMIT).unwrap();
            assert_eq!(drops.load(SeqCst), 0);
            if phase == 2 {
                abort.abort();
            }
            duplicate();
            if phase == 3 {
                abort.abort();
            }
            assert_eq!(polls.load(SeqCst), 1);
            go.send(()).unwrap();
            rt.block_on(fence).unwrap();
        }
        let completed = phase == 1 || phase == 4;
        if completed {
            let (_, resume) = rx.recv_timeout(LIMIT).unwrap();
            duplicate();
            resume.send(true).unwrap();
        }
        // Channel disconnect proves the closure itself has been released.
        assert!(matches!(
            rx.recv_timeout(LIMIT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
        rt.block_on(rt.spawn(async {})).unwrap();
        assert_eq!(
            polls.load(SeqCst),
            1 + usize::from(completed),
            "seed {seed}"
        );
        assert_eq!(drops.load(SeqCst), 1);
        assert!(abort.is_finished());
        if let Some(job) = job {
            let result = rt.block_on(job);
            if completed {
                assert_eq!(result.unwrap(), 17);
            } else {
                assert!(result.unwrap_err().is_cancelled());
            }
        }
        abort.abort();
        waker.wake();
        assert_eq!(drops.load(SeqCst), 1);
    }
}

#[test]
fn cancellation_destructors_can_spawn_and_wake_a_joiner() {
    struct Reenter(tokio::runtime::Handle, mpsc::Sender<usize>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            let tx = self.1.clone();
            self.0.spawn(async move { tx.send(here()).unwrap() });
        }
    }
    let rt = runtime(2, 2);
    let (tx, rx) = mpsc::channel();
    let (started, wait) = mpsc::channel();
    let guard = Reenter(rt.handle().clone(), tx);
    let victim = rt.spawn(async move {
        let _guard = guard;
        started.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    let abort = victim.abort_handle();
    let waiter = rt.spawn(async move { victim.await.unwrap_err().is_cancelled() });
    wait.recv_timeout(LIMIT).unwrap();
    abort.abort();
    assert!(rx.recv_timeout(LIMIT).unwrap() < 2);
    assert!(rt.block_on(waiter).unwrap());
    assert!(rx.try_recv().is_err());
}

#[test]
fn shutdown_interrupts_a_self_waker_and_releases_a_join_chain() {
    let policy = Unslow::new(2, 2);
    let metrics = policy.metrics();
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build_with_scheduler(|_| policy)
        .unwrap();
    let drops = Arc::new(AtomicUsize::new(0));
    let (opened, wait) = mpsc::channel();
    let guard = Guard(drops.clone());
    let mut first = Some(opened);
    let mut tail = rt.spawn(poll_fn(move |cx| {
        let _ = &guard;
        if let Some(opened) = first.take() {
            opened.send(cx.waker().clone()).unwrap();
        }
        cx.waker().wake_by_ref();
        Poll::<()>::Pending
    }));
    let stale = wait.recv_timeout(LIMIT).unwrap();
    for _ in 0..128 {
        let guard = Guard(drops.clone());
        tail = rt.spawn(async move {
            let _ = tail.await;
            drop(guard);
        });
    }
    let (done, closed) = mpsc::channel();
    let shutdown = std::thread::spawn(move || {
        drop(rt);
        done.send(()).unwrap();
    });
    stale.wake_by_ref();
    closed.recv_timeout(LIMIT).unwrap();
    shutdown.join().unwrap();
    stale.wake();
    assert!(tail.is_finished());
    assert!(metrics.selections() > 0);
    assert_eq!(drops.load(SeqCst), 129);
}

#[test]
fn long_lived_roots_reach_every_owner() {
    let policy = Unslow::new(8, 8);
    let metrics = policy.metrics();
    let rt = Builder::new_multi_thread()
        .worker_threads(8)
        .build_with_scheduler(|_| policy)
        .unwrap();
    let exit = Arc::new(AtomicBool::new(false));
    let (started, wait) = mpsc::channel();
    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let started = started.clone();
            let exit = exit.clone();
            rt.spawn(async move {
                started.send(here()).unwrap();
                while !exit.load(SeqCst) {
                    task::yield_now().await;
                }
            })
        })
        .collect();
    let mut roots = [0; 8];
    for _ in 0..32 {
        roots[wait.recv_timeout(LIMIT).unwrap()] += 1;
    }
    let start = Instant::now();
    while (0..8).any(|w| metrics.worker_selections(w) == Some(0)) && start.elapsed() < LIMIT {
        std::thread::yield_now();
    }
    exit.store(true, SeqCst);
    for task in tasks {
        rt.block_on(task).unwrap();
    }
    eprintln!("initial owner counts {roots:?}");
    assert!(
        (0..8).all(|w| metrics.worker_selections(w).unwrap() > 0),
        "{roots:?}"
    );
}

#[test]
fn displaced_pair_reunites_after_eight_parked_replies() {
    // At each rendezvous one task is parked while the other sends.
    // Only the first reply needs a long wait to cover the time threshold.
    type Rendezvous = (mpsc::Sender<()>, Option<mpsc::Receiver<()>>);
    thread_local! {
        static PARK: std::cell::RefCell<Option<Rendezvous>> = const { std::cell::RefCell::new(None) };
    }
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .on_thread_park(|| {
            if let Some((signal, wait)) = PARK.take() {
                let _ = signal.send(());
                if let Some(wait) = wait {
                    let _ = wait.recv_timeout(LIMIT);
                }
            }
        })
        .build_with_scheduler(|n| Unslow::new(n, n))
        .unwrap();
    let parent = rt.spawn(async {
        let home = here();
        let (started, waiting) = mpsc::channel();
        let (requests, mut incoming) =
            tokio::sync::mpsc::unbounded_channel::<(mpsc::Receiver<()>, mpsc::Sender<()>)>();
        let (replies, mut responses) = tokio::sync::mpsc::unbounded_channel();
        let partner = tokio::spawn(async move {
            assert_ne!(here(), home);
            PARK.set(Some((started, None)));
            for round in 0..8 {
                let (parked, reply) = incoming.recv().await.unwrap();
                parked.recv_timeout(LIMIT).unwrap();
                replies.send(()).unwrap();
                if round == 0 {
                    // Both workers are held. No sampling or task execution
                    // can occur in this interval.
                    std::thread::sleep(Duration::from_millis(2));
                }
                PARK.set(Some((reply, None)));
            }
            incoming.recv().await.unwrap();
            here()
        });
        waiting.recv_timeout(LIMIT).unwrap();
        for _ in 0..8 {
            let (signal, parked) = mpsc::channel();
            let (release, gate) = mpsc::channel();
            PARK.set(Some((signal, Some(gate))));
            requests.send((parked, release)).unwrap();
            responses.recv().await.unwrap();
            assert_eq!(here(), home);
        }
        let (_, parked) = mpsc::channel();
        let (release, _) = mpsc::channel();
        requests.send((parked, release)).unwrap();
        assert_eq!(partner.await.unwrap(), home);
    });
    rt.block_on(parent).unwrap();
}

#[test]
fn wide_producer_can_export_before_returning() {
    let rt = runtime(2, 2);
    let (ready, parked) = mpsc::channel();
    let (start, hold) = mpsc::channel();
    let root = rt.spawn(async move {
        let home = here();
        ready.send(()).unwrap();
        hold.recv_timeout(LIMIT).unwrap();
        let (done, progress) = mpsc::channel();
        for _ in 0..129 {
            let done = done.clone();
            tokio::spawn(async move {
                let _ = done.send(here());
            });
        }
        assert_ne!(progress.recv_timeout(LIMIT).unwrap(), home);
    });
    parked.recv_timeout(LIMIT).unwrap();
    start.send(()).unwrap();
    rt.block_on(root).unwrap();
}
