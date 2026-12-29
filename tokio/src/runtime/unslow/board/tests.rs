use super::*;
use crate::runtime::{Builder, NextTask, Runtime, ScheduleKind, ScheduleSource, Scheduler, Unslow};
use std::sync::mpsc;

// Obtain move-only, native notifications without racing a worker for them.
// Advance the real owner and board one decision at a time.
struct Capture(mpsc::Sender<Runnable>);

impl Scheduler for Capture {
    fn schedule(&self, task: Runnable, _: ScheduleKind, _: ScheduleSource, _: &WorkerSet<'_>) {
        self.0.send(task).unwrap();
    }

    fn next_task(&self, _: usize, _: &WorkerSet<'_>) -> NextTask {
        NextTask::Park(None)
    }
}

struct Source(Runtime, mpsc::Receiver<Runnable>);

impl Source {
    fn new() -> Self {
        let (tx, rx) = mpsc::channel();
        Self(
            Builder::new_multi_thread()
                .worker_threads(1)
                .build_with_scheduler(|_| Capture(tx))
                .unwrap(),
            rx,
        )
    }

    fn task(&self) -> Runnable {
        self.0.spawn(async {});
        self.1.try_recv().unwrap()
    }

    fn arrival(&self, driver: bool, posted: Instant) -> Arrival {
        Arrival {
            driver,
            task: self.task(),
            posted,
            address: None,
        }
    }
}

#[test]
fn admission_stops_before_the_local_dequeue_limit() {
    let source = Source::new();
    let now = Instant::now();
    for kind in [ScheduleKind::Yield, ScheduleKind::Reschedule] {
        for depth in [63usize, 64, 65, 96, 128, 129] {
            let policy = Unslow::new(2, 2);
            let mut lane = policy.lanes[0].lock().unwrap();
            let mut q = policy.board.queue.lock().unwrap();
            let yielded = source.task();
            let id = yielded.id();
            lane.ready.push(yielded, kind, true);
            lane.ready.fifo.extend((0..depth).map(|_| source.task()));
            // Keep arrivals available from the boundary onwards. At
            // 63 eager turns there is still room to take one more.
            let mut polled = Vec::new();
            for turn in 0..=128 {
                if turn == 63 {
                    q.arrivals.extend((0..4).map(|_| source.arrival(true, now)));
                }
                lane.turns = turn;
                if lane.due() {
                    q.accept(0, &mut lane, now);
                }
                let task = lane.ready.pop().unwrap();
                if task.id() == id {
                    break;
                }
                polled.push(task);
            }
            assert_eq!(
                polled.len(),
                depth.clamp(64, 128),
                "{kind:?}, depth {depth}"
            );
            assert_eq!(q.arrivals.len(), if depth == 63 { 3 } else { 4 });
            assert!(lane.ready.deferred.is_empty());
            // Dispose only after releasing the policy locks.
            drop(q);
            drop(lane);
            drop(polled);
        }
    }
}

#[test]
fn sustained_driver_stream_cannot_starve_resumption() {
    let source = Source::new();
    let policy = Unslow::new(2, 2);
    let mut lane = policy.lanes[0].lock().unwrap();
    let mut q = policy.board.queue.lock().unwrap();
    let now = Instant::now();
    let task = source.task();
    let id = task.id();
    lane.ready.push(task, ScheduleKind::Reschedule, true);
    q.arrivals
        .extend((0..96).map(|_| source.arrival(true, now)));
    let mut polled = Vec::new();
    for _ in 0..65 {
        q.accept(0, &mut lane, now);
        polled.push(lane.ready.pop().unwrap());
    }
    assert_eq!(polled.last().unwrap().id(), id);
    assert_eq!(q.arrivals.len(), 32);
    drop(q);
    drop(lane);
}

#[test]
fn wake_budget_follows_front_on_relay_and_newest_on_post() {
    let source = Source::new();
    let now = Instant::now();
    for front in [true, false] {
        for trigger in [Trigger::Relay, Trigger::Post(!front)] {
            for mixed in [true, false] {
                let board = Board::new(2);
                let mut q = board.queue.lock().unwrap();
                q.cost.ns = 20_000;
                q.arrivals.push_back(source.arrival(front, now));
                if mixed {
                    q.arrivals.push_back(source.arrival(!front, now));
                }
                q.promises.insert((now + SAMPLE, 0));
                q.slots[0] = Commitment::Serving(now + SAMPLE);
                q.idle.push((1, 1));
                q.positions[1] = Some(0);
                let mut wake = Vec::new();
                let trigger = if !mixed { Trigger::Relay } else { trigger };
                q.summon(now, trigger, |_| WorkerState::Idle, &mut wake);
                let driver_budget = if matches!(trigger, Trigger::Relay) {
                    front
                } else {
                    !front
                };
                assert_eq!(wake.len(), usize::from(!driver_budget));
                // A trusted owner may have stalled after the sample.
                q.summon(
                    now + SAMPLE,
                    Trigger::Hedge,
                    |_| WorkerState::Idle,
                    &mut wake,
                );
                assert_eq!(wake, [1]);
            }
        }
    }
}

#[test]
fn skipped_callback_gets_a_permit_without_becoming_a_seeker() {
    let source = Source::new();
    let board = Board::new(2);
    let mut q = board.queue.lock().unwrap();
    let now = Instant::now();
    q.arrivals.push_back(source.arrival(false, now));
    q.idle.extend([(0, 0), (1, 1)]);
    q.positions.copy_from_slice(&[Some(0), Some(1)]);
    let mut wake = Vec::new();
    q.summon(
        now,
        Trigger::Relay,
        |i| {
            if i == 1 {
                WorkerState::Callback
            } else {
                WorkerState::Idle
            }
        },
        &mut wake,
    );
    assert_eq!(wake, [1, 0]);
    assert_eq!(q.seekers.iter().copied().collect::<Vec<_>>(), [(now, 0)]);
    q.clear(0);
    q.clear(1);
    assert!(q.seekers.is_empty());
}

#[test]
fn service_decay_batch_limits_and_slow_recovery() {
    let mut cost = Cost {
        ns: 20_000,
        wary: 0,
    };
    assert_eq!(cost.batch(0), 1);
    assert_eq!(cost.batch(2), 2);
    assert_eq!(cost.batch(9), 4);
    cost.sample(Duration::from_micros(4), 1);
    assert_eq!(cost.ns, 16_000);
    cost.sample(SAMPLE, 1);
    for _ in 0..31 {
        cost.sample(Duration::from_nanos(1), 1);
    }
    assert!(cost.needs_help(1, false, 0, 1));
    cost.sample(Duration::from_nanos(1), 1);
    assert!(!cost.needs_help(1, false, 0, 1));
    assert_eq!(cost.batch(0), 16);
}

struct Shared(std::sync::Arc<Unslow>);

impl Scheduler for Shared {
    fn schedule(
        &self,
        task: Runnable,
        kind: ScheduleKind,
        source: ScheduleSource,
        set: &WorkerSet<'_>,
    ) {
        self.0.schedule(task, kind, source, set);
    }

    fn next_task(&self, worker: usize, set: &WorkerSet<'_>) -> NextTask {
        self.0.next_task(worker, set)
    }
}

#[test]
fn claims_are_bounded_across_concurrent_submissions_and_fanout() {
    for scale in [1, 2, 4] {
        for (workers, depth, producers, children) in [
            (2 * scale, 32, 1, 4),
            (2, 32 * scale, 1, 4),
            (2, 32, scale, 4),
            (2, 32, 1, 4 * scale),
            (2 * scale, 32 * scale, scale, 4 * scale),
        ] {
            exercise(workers, depth, producers, children);
        }
    }
}

fn exercise(workers: usize, depth: usize, producers: usize, children: usize) {
    use std::sync::Arc;

    let limit = Duration::from_secs(10);
    let (entered, held) = mpsc::channel();
    let policy = Arc::new(Unslow::new(workers, workers));
    let rt = Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_park(move || {
            let (release, gate) = mpsc::channel::<()>();
            if entered.send(release).is_ok() {
                let _ = gate.recv_timeout(limit);
            }
        })
        .build_with_scheduler(|_| Shared(policy.clone()))
        .unwrap();
    let gates: Vec<_> = (0..workers)
        .map(|_| held.recv_timeout(limit).unwrap())
        .collect();
    drop(held);
    let (done, finished) = mpsc::channel();
    std::thread::scope(|scope| {
        for producer in 0..producers {
            let done = done.clone();
            let rt = &rt;
            scope.spawn(move || {
                for root in (producer..depth).step_by(producers) {
                    let done = done.clone();
                    rt.spawn(async move {
                        for child in 0..children {
                            let done = done.clone();
                            crate::spawn(async move {
                                done.send(root * children + child).unwrap();
                            });
                        }
                    });
                }
            });
        }
    });
    assert_eq!(policy.board.len(), depth);
    let initial = policy.board.queue.lock().unwrap().claims;
    assert_eq!(initial, workers);
    drop(gates);
    drop(done);
    let mut ids: Vec<_> = (0..depth * children)
        .map(|_| finished.recv_timeout(limit).unwrap())
        .collect();
    ids.sort_unstable();
    assert!(ids.into_iter().eq(0..depth * children));
    let selections = policy.metrics().selections();
    assert_eq!(selections, depth * (children + 1));
    assert_eq!(policy.board.len(), 0);
    let q = policy.board.queue.lock().unwrap();
    assert!(q.pulls <= depth);
    eprintln!("workers={workers} depth={depth} producers={producers} fanout={children} selections={selections} initial_claims={initial} claims={} pulls={}", q.claims, q.pulls);
}

#[test]
fn transfer_conserves_ids_and_respects_the_batch_bound() {
    let source = Source::new();
    for depth in [1, 2, 32, 512, 1024] {
        for rescue in [true, false] {
            let policy = Unslow::new(2, 2);
            let mut donor = policy.lanes[0].lock().unwrap();
            let mut receiver = policy.lanes[1].lock().unwrap();
            let ids: Vec<_> = (0..depth)
                .map(|_| {
                    let task = source.task();
                    let id = task.id();
                    donor.ready.push(task, ScheduleKind::Spawn, true);
                    id
                })
                .collect();
            donor.transfer(&mut receiver, rescue, Instant::now());
            let moved = receiver.ready.len();
            let expected = if rescue { depth } else { depth / 2 };
            assert_eq!(moved, expected.min(256));
            let received: Vec<_> = receiver.ready.fifo.iter().map(Runnable::id).collect();
            if rescue {
                assert_eq!(received[0], ids[depth - 1]);
                assert_eq!(received[1..], ids[..moved - 1]);
            } else {
                assert_eq!(received, ids[..moved]);
                assert_eq!(donor.ready.hot.as_ref().unwrap().id(), ids[depth - 1]);
            }
            assert_eq!(donor.ready.len() + moved, depth);
            let remaining: Vec<_> = donor.ready.fifo.iter().map(Runnable::id).collect();
            assert_eq!(remaining, ids[moved - usize::from(rescue)..depth - 1]);
        }
    }
}

#[test]
fn disabled_dispatch_keeps_a_yield_in_fifo_order() {
    let source = Source::new();
    for kind in [ScheduleKind::Yield, ScheduleKind::Reschedule] {
        for policy in [
            Unslow::new(1, 1),
            Unslow::new(2, 2).immediate_dispatch(false),
        ] {
            let mut lane = policy.lanes[0].lock().unwrap();
            let yielded = source.task();
            let id = yielded.id();
            lane.ready.push(yielded, kind, policy.immediate);
            lane.ready.fifo.push_back(source.task());
            assert!(lane.ready.deferred.is_empty());
            assert_eq!(lane.ready.fifo.front().unwrap().id(), id);
        }
    }
}
