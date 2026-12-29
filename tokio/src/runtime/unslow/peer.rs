//! A rescue can separate a pair that repeatedly wakes each other.
//! Retain a single exchange on the donor instead of tracking every task.
use super::{Instant, Lane, Runnable, ScheduleKind, Unslow, DELAY, LEASE};
use crate::task::{self, Id};
use std::time::Duration;

#[derive(Clone, Copy, Eq, PartialEq)]
struct Pair {
    sender: Id,
    peer: Id,
    other: usize,
}

pub(super) struct Exchange {
    pair: Pair,
    replies: u8,
    total: Duration,
    waiting: Option<Instant>,
}

impl Lane {
    // A reply must wake an idle sender and be its very next selection.
    pub(super) fn reply(&mut self, origin: Option<usize>, task: &Runnable, kind: ScheduleKind) {
        let Some(exchange) = &mut self.exchange else {
            return;
        };
        if !self.idle {
            return;
        }
        if kind == ScheduleKind::Wake
            && !task.is_cancelled()
            && origin == Some(exchange.pair.other)
            && task.id() == exchange.pair.sender
            && task::try_id() == Some(exchange.pair.peer)
        {
            exchange.waiting = Some(Instant::now());
        } else {
            self.exchange = None;
        }
    }

    pub(super) fn selected(&mut self, id: Id) {
        self.current = Some(id);
        if let Some(exchange) = &mut self.exchange {
            if let Some(start) = exchange.waiting.take() {
                if id == exchange.pair.sender {
                    exchange.total = exchange.total.saturating_add(start.elapsed());
                    exchange.replies = exchange.replies.saturating_add(1);
                } else {
                    self.exchange = None;
                }
            }
        }
    }

    fn recover(&mut self, pair: Pair, now: Instant) -> bool {
        let Some(last) = &self.movement else {
            return false;
        };
        if self.current != Some(pair.sender) || self.ready.len() != 0 {
            return false;
        }
        if self.exchange.as_ref().is_some_and(|x| {
            x.pair == pair
                && x.replies >= 8
                && x.total >= DELAY
                && now.saturating_duration_since(last.at) >= LEASE
        }) {
            self.exchange = None;
            return true;
        }
        if self.exchange.as_ref().is_none_or(|x| x.pair != pair) {
            self.exchange = Some(Exchange {
                pair,
                replies: 0,
                total: Duration::ZERO,
                waiting: None,
            });
        }
        false
    }
}

impl Unslow {
    // No transfer and no new lease. This wake is still exclusively ours.
    // Try only the sender, then fall back to the previous owner.
    pub(super) fn rejoin(
        &self,
        worker: usize,
        other: usize,
        task: Runnable,
    ) -> Result<(), Runnable> {
        let Some(sender) = task::try_id() else {
            return Err(task);
        };
        let Ok(mut lane) = self.lanes[self.owner(worker)].try_lock() else {
            return Err(task);
        };
        if lane.driver != worker
            || lane.movement.is_none()
            || lane.idle
            || !lane.busy[worker / self.lanes.len()]
            || task.is_cancelled()
            || sender == task.id()
        {
            return Err(task);
        }
        let pair = Pair {
            sender,
            peer: task.id(),
            other,
        };
        if lane.recover(pair, Instant::now()) {
            lane.ready.push(task, ScheduleKind::Wake, self.immediate);
            Ok(())
        } else {
            Err(task)
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::task::Id;

    #[test]
    fn replies_cannot_be_pooled_across_peers_or_transfers() {
        let policy = Unslow::new(2, 2);
        let mut lane = policy.lanes[0].lock().unwrap();
        let now = Instant::now();
        lane.record_move(now, false);
        let pair = Pair {
            sender: Id::next(),
            peer: Id::next(),
            other: 1,
        };
        lane.current = Some(pair.sender);
        assert!(!lane.recover(pair, now));
        let x = lane.exchange.as_mut().unwrap();
        x.replies = 7;
        x.total = DELAY;
        assert!(!lane.recover(pair, now + LEASE));
        lane.exchange.as_mut().unwrap().replies = 8;
        assert!(!lane.recover(pair, now + DELAY));
        let next = Pair {
            peer: Id::next(),
            ..pair
        };
        assert!(!lane.recover(next, now + LEASE));
        let x = lane.exchange.as_mut().unwrap();
        assert_eq!(x.replies, 0);
        x.replies = 8;
        assert!(!lane.recover(next, now + LEASE));
        lane.exchange.as_mut().unwrap().total = DELAY;
        assert!(lane.recover(next, now + LEASE));
        assert!(!lane.recover(next, now + LEASE));
        lane.moved();
        assert!(lane.exchange.is_none());
    }
}
