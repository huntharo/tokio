//! A worker samples at selection boundaries. At most one scan per interval,
//! including when all drivers are busy. Timed parks allow a reserve or
//! idle owner to take over when nobody is completing polls.

use super::{
    Duration, Instant, Lane, NextTask, Unslow, WorkerSet, WorkerState, DELAY, LEASE, SAMPLE,
};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::Mutex;

const NONE: usize = usize::MAX;
const PRESSURE: usize = 32;
const LIMIT: usize = 256;

pub(super) struct Watch {
    observer: AtomicUsize,
    epoch: Instant,
    sampled: AtomicUsize,
    scan: Mutex<Scan>,
}

struct Scan {
    pulls: Option<usize>,
    observations: Box<[Observation]>,
    requests: Vec<(usize, usize, Reason)>,
    idle: Vec<usize>,
    fallback: Vec<(usize, Option<usize>)>,
}

#[derive(Default)]
struct Observation {
    turn: usize,
    parks: usize,
    driver: usize,
    since: Option<Instant>,
    oldest: Option<(crate::task::Id, Instant)>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Reason {
    Pressure,
    Delay,
    Stall,
}

pub(super) struct Movement {
    pub(super) at: Instant,
    received: bool,
}

impl Movement {
    fn sending(&self, now: Instant, reason: Reason) -> bool {
        let minimum = if reason == Reason::Stall && !self.received {
            DELAY
        } else {
            LEASE
        };
        now.saturating_duration_since(self.at) >= minimum
    }

    fn receiving(&self, now: Instant, rescue: bool) -> bool {
        (rescue && self.received) || now.saturating_duration_since(self.at) >= LEASE
    }
}

impl Watch {
    pub(super) fn new(n: usize) -> Self {
        Self {
            observer: AtomicUsize::new(NONE),
            epoch: Instant::now(),
            sampled: AtomicUsize::new(0),
            scan: Mutex::new(Scan {
                pulls: None,
                observations: (0..n).map(|_| Observation::default()).collect(),
                requests: Vec::with_capacity(n),
                idle: Vec::with_capacity(n),
                fallback: Vec::with_capacity(n),
            }),
        }
    }

    pub(super) fn running(&self, worker: usize) {
        if self.observer.load(Relaxed) == worker {
            let _ = self
                .observer
                .compare_exchange(worker, NONE, Relaxed, Relaxed);
        }
    }

    pub(super) fn park(&self, worker: usize, workers: usize) -> NextTask {
        if workers == 1 {
            return NextTask::Park(None);
        }
        let observer = self.observer.load(Relaxed);
        if observer == worker
            || (observer == NONE
                && self
                    .observer
                    .compare_exchange(NONE, worker, Relaxed, Relaxed)
                    .is_ok())
        {
            NextTask::Park(Some(SAMPLE))
        } else {
            // A chosen observer may itself be inside a callback. Every
            // other worker can independently resume sampling.
            NextTask::Park(Some(Duration::from_millis(4)))
        }
    }
}

impl Observation {
    fn sample(&mut self, lane: &Lane, now: Instant, pending: bool) -> (bool, bool, bool) {
        let advanced = self.turn != lane.turns;
        if (lane.idle && !pending)
            || advanced
            || self.driver != lane.driver
            || self.parks != lane.parks
        {
            self.parks = lane.parks;
            self.since = None;
            self.turn = lane.turns;
            self.driver = lane.driver;
        }
        let stalled = (!lane.idle || pending)
            && now.saturating_duration_since(*self.since.get_or_insert(now)) >= DELAY;
        // A constantly replenished queue need not contain old work.
        let head = lane
            .ready
            .fifo
            .front()
            .or_else(|| lane.ready.deferred.front())
            .map(|task| task.id());
        if self.oldest.map(|(id, _)| id) != head {
            self.oldest = head.map(|id| (id, now));
        }
        let delayed = lane.ready.len() >= 2
            && self
                .oldest
                .is_some_and(|(_, at)| now.saturating_duration_since(at) >= DELAY);
        (advanced, stalled, delayed)
    }
}

impl Lane {
    pub(super) fn can_offer(&self, now: Instant) -> bool {
        self.movement
            .as_ref()
            .is_none_or(|m| !m.received || now.saturating_duration_since(m.at) >= LEASE)
    }

    pub(super) fn can_accept(&self, now: Instant) -> bool {
        self.movement
            .as_ref()
            .is_none_or(|m| m.receiving(now, true))
    }

    pub(super) fn record_move(&mut self, at: Instant, received: bool) {
        self.movement = Some(Movement { at, received });
    }

    fn handoff(&mut self, spare: usize) {
        self.moved();
        self.driver = spare;
    }

    // Preserve the hot task on a pressure split. When the current poll
    // is stalled even the hot singleton must be eligible for rescue.
    pub(super) fn transfer(&mut self, target: &mut Lane, rescue: bool, now: Instant) {
        let count = if rescue {
            self.ready.len()
        } else {
            self.ready.len() / 2
        };
        for _ in 0..count.min(LIMIT) {
            let item = if rescue {
                self.ready.pop()
            } else {
                self.ready
                    .fifo
                    .pop_front()
                    .or_else(|| self.ready.deferred.pop_front())
            };
            let Some(task) = item else { break };
            target.ready.fifo.push_back(task);
        }
        self.moved();
        target.moved();
        self.record_move(now, false);
        target.record_move(now, true);
    }
}

impl Unslow {
    fn spare(&self, id: usize, lane: &Lane, workers: &WorkerSet<'_>) -> Option<usize> {
        lane.busy.iter().enumerate().find_map(|(slot, busy)| {
            let w = slot * self.lanes.len() + id;
            (!busy && w != lane.driver && workers.state(w) != WorkerState::Callback).then_some(w)
        })
    }

    pub(super) fn balance(&self, worker: usize, workers: &WorkerSet<'_>, wake: &mut Vec<usize>) {
        let last = self.watch.sampled.load(Relaxed);
        let now = Instant::now();
        let micros = now.saturating_duration_since(self.watch.epoch).as_micros() as usize;
        if micros.wrapping_sub(last) < SAMPLE.as_micros() as usize {
            return;
        }
        let Ok(mut scan) = self.watch.scan.try_lock() else {
            return;
        };
        if self.watch.sampled.load(Relaxed) != last {
            return;
        }
        self.watch.sampled.store(micros, Relaxed);
        let observer = self.watch.observer.load(Relaxed);
        if observer != NONE
            && observer != worker
            && matches!(
                workers.state(observer),
                WorkerState::Callback | WorkerState::Polling
            )
        {
            let _ = self
                .watch
                .observer
                .compare_exchange(observer, NONE, Relaxed, Relaxed);
        }
        let Scan {
            pulls,
            observations,
            requests,
            idle,
            fallback,
        } = &mut *scan;
        self.board.sample(pulls, now, workers, wake);
        requests.clear();
        idle.clear();
        fallback.clear();
        let mut progressing = None;
        for (id, mutex) in self.lanes.iter().enumerate() {
            let Ok(mut lane) = mutex.try_lock() else {
                continue;
            };
            let (advanced, stalled, delayed) = observations[id].sample(&lane, now, pulls.is_some());
            let allowed = |rescue| {
                lane.movement
                    .as_ref()
                    .is_none_or(|m| m.receiving(now, rescue))
            };
            if lane.idle {
                // A driver holding its park callback still appears idle
                // to the policy. A reserve must be able to pull the board
                // even if no primary has returned to selection.
                if stalled {
                    if let Some(spare) = self.spare(id, &lane, workers) {
                        lane.handoff(spare);
                        self.activate(id, &mut lane, wake);
                        continue;
                    }
                }
                if workers.state(lane.driver) != WorkerState::Callback {
                    if allowed(false) {
                        idle.push(id);
                    } else if allowed(true) {
                        fallback.push((id, None));
                    }
                }
                continue;
            }
            if !stalled && advanced && allowed(true) {
                let candidate = (lane.ready.len(), id);
                if progressing.is_none_or(|old| candidate < old) {
                    progressing = Some(candidate);
                }
            }
            let reason = if stalled {
                Reason::Stall
            } else if lane.ready.len() >= PRESSURE {
                Reason::Pressure
            } else if delayed {
                Reason::Delay
            } else {
                continue;
            };
            if reason == Reason::Stall {
                if let Some(spare) = self.spare(id, &lane, workers) {
                    if lane.ready.len() > 0 || self.board.len() > 0 {
                        lane.handoff(spare);
                        wake.push(spare);
                    } else if allowed(true) {
                        fallback.push((id, Some(lane.turns)));
                    }
                    continue;
                }
            }
            if lane.ready.len() != 0
                && lane
                    .movement
                    .as_ref()
                    .is_none_or(|m| m.sending(now, reason))
            {
                requests.push((id, lane.turns, reason));
            }
        }
        // Allocate idle destinations to stalled drivers first. Each scan
        // makes at most one request and one bounded transfer per source.
        for rescue in [true, false] {
            for &(id, turn, reason) in requests.iter() {
                if rescue != (reason == Reason::Stall) {
                    continue;
                }
                let (dst, reserve, busy) = if let Some(id) = idle.pop() {
                    (id, None, false)
                } else if !rescue {
                    break;
                } else if let Some((id, turn)) = fallback.pop() {
                    (id, turn, false)
                } else if let Some((_, id)) = progressing.take() {
                    (id, None, true)
                } else {
                    break;
                };
                let Ok(mut src) = self.lanes[id].try_lock() else {
                    continue;
                };
                let Ok(mut target) = self.lanes[dst].try_lock() else {
                    continue;
                };
                // Recheck both sides. A progressing receiver may also
                // have requested a pressure split in this very scan.
                if src
                    .movement
                    .as_ref()
                    .is_some_and(|m| !m.sending(now, reason))
                    || target
                        .movement
                        .as_ref()
                        .is_some_and(|m| !m.receiving(now, rescue))
                    || match reason {
                        Reason::Stall => src.turns != turn || src.ready.len() == 0,
                        Reason::Delay => src.turns != turn || src.ready.len() < 2,
                        Reason::Pressure => src.ready.len() < PRESSURE,
                    }
                {
                    continue;
                }
                if !target.idle && !busy {
                    if reserve != Some(target.turns) {
                        continue;
                    }
                    let Some(spare) = self.spare(dst, &target, workers) else {
                        continue;
                    };
                    target.handoff(spare);
                    wake.push(spare);
                }
                src.transfer(&mut target, rescue, now);
                self.activate(dst, &mut target, wake);
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn transfers_have_a_directional_lease() {
        let at = Instant::now();
        let donor = Movement {
            at,
            received: false,
        };
        let receiver = Movement { at, received: true };
        let half = at + DELAY;
        assert!(!donor.sending(half - Duration::from_nanos(1), Reason::Stall));
        assert!(donor.sending(half, Reason::Stall));
        assert!(!donor.sending(half, Reason::Pressure));
        assert!(!donor.receiving(half, true));
        assert!(receiver.receiving(half, true));
        assert!(!receiver.sending(half, Reason::Stall));
        assert!(receiver.sending(at + LEASE, Reason::Stall));
    }

    #[test]
    fn a_driver_change_restarts_stall_observation() {
        let policy = Unslow::new(3, 1);
        let mut lane = policy.lanes[0].lock().unwrap();
        let start = Instant::now();
        let mut observation = Observation::default();
        assert!(!observation.sample(&lane, start, false).1);
        assert!(!observation.sample(&lane, start + SAMPLE, false).1);
        assert!(observation.sample(&lane, start + DELAY, false).1);
        lane.driver = 1;
        assert!(!observation.sample(&lane, start + DELAY, false).1);
        lane.turns += 1;
        assert!(!observation.sample(&lane, start + 2 * DELAY, false).1);
        lane.idle = true;
        assert!(!observation.sample(&lane, start + 3 * DELAY, false).1);
        assert!(!observation.sample(&lane, start + 4 * DELAY, true).1);
        assert!(observation.sample(&lane, start + 5 * DELAY, true).1);
    }
}
