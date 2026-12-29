//! Only the owner can offer a group. A helper can return to the exact
//! FIFO prefix it was offered, never to an arbitrary nonempty queue.
use super::{Duration, Instant, Lane, Unslow, WorkerSet, WorkerState};

const BLOCK: usize = 64;
const HELPERS: usize = 7;
const HISTORY: Duration = Duration::from_millis(16);

#[derive(Default)]
pub(super) struct Siblings {
    fresh: usize,
    group: Option<Group>,
    invitation: Option<(usize, usize)>,
}

struct Group {
    turn: usize,
    start: Instant,
    prefix: usize,
    offered: bool,
}

impl Group {
    // Time two turns, then another two if the first pair could have
    // missed alternating expensive work.
    fn chunk(&self, turn: usize, elapsed: Duration) -> Option<usize> {
        let polls = turn.wrapping_sub(self.turn);
        if polls < 2 {
            None
        } else if elapsed >= Duration::from_micros(16) {
            Some(2)
        } else if polls < 4 {
            None
        } else if elapsed >= Duration::from_micros(2) && self.prefix + polls >= 127 {
            Some(BLOCK)
        } else {
            Some(0)
        }
    }
}

impl Lane {
    pub(super) fn moved(&mut self) {
        self.exchange = None;
        self.siblings = Siblings::default();
    }

    pub(super) fn consumed(&mut self) {
        if let Some(g) = &mut self.siblings.group {
            g.prefix = g.prefix.saturating_sub(1);
        }
    }

    fn give(&mut self, dst: &mut Lane, count: usize, now: Instant, refill: bool) {
        dst.ready.fifo.extend(self.ready.fifo.drain(..count));
        dst.moved();
        dst.record_move(now, true);
        if !refill {
            self.exchange = None;
            self.record_move(now, false);
        }
    }

    fn pair(&mut self, dst: &mut Lane, id: usize, now: Instant, refill: bool) {
        self.give(dst, 2, now, refill);
        let group = self.siblings.group.as_mut().unwrap();
        group.prefix -= 2;
        group.offered = true;
        dst.siblings.invitation = Some((id, group.turn));
    }
}

impl Unslow {
    pub(super) fn child(
        &self,
        id: usize,
        lane: &mut Lane,
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        let depth = lane.ready.len();
        let siblings = &mut lane.siblings;
        siblings.fresh = if depth == 1 || depth == siblings.fresh + 1 {
            depth
        } else {
            0
        };
        let limit = BLOCK * self.lanes.len().min(HELPERS + 1);
        // A producer can keep spawning indefinitely inside a single poll.
        // Let helpers start full blocks without waiting for that poll.
        if depth >= 2 * BLOCK
            && (depth == limit + 1 || depth % 32 == 0)
            && (depth > limit || siblings.fresh == 0)
        {
            let blocks = (depth - BLOCK) / BLOCK;
            self.offer(id, lane, (BLOCK, blocks), workers, wake);
        }
    }

    pub(super) fn siblings(
        &self,
        id: usize,
        lane: &mut Lane,
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        let width = std::mem::take(&mut lane.siblings.fresh);
        if width >= 32 && width == lane.ready.len() {
            lane.siblings.group = Some(Group {
                turn: lane.turns,
                start: Instant::now(),
                prefix: lane.ready.fifo.len(),
                offered: false,
            });
        } else if let Some(g) = &lane.siblings.group {
            let elapsed = g.start.elapsed();
            if g.prefix < 2 || elapsed > HISTORY {
                lane.siblings.group = None;
            } else if !g.offered {
                if let Some(chunk) = g.chunk(lane.turns, elapsed) {
                    if chunk != 0 {
                        let slots = if chunk == 2 {
                            (g.prefix / 3).saturating_sub(1)
                        } else {
                            g.prefix / BLOCK
                        };
                        self.offer(id, lane, (chunk, slots), workers, wake);
                    }
                    if lane
                        .siblings
                        .group
                        .as_ref()
                        .is_some_and(|group| !group.offered)
                    {
                        lane.siblings.group = None;
                    }
                }
            }
        }

        if lane.ready.len() != 0 {
            return;
        }
        lane.siblings.group = None;
        if let Some((source, turn)) = lane.siblings.invitation.take() {
            if self.board.len() != 0 {
                return;
            }
            let Ok(mut donor) = self.lanes[source].try_lock() else {
                return;
            };
            if donor.siblings.group.as_ref().is_some_and(|g| {
                g.turn == turn && g.offered && g.prefix >= 2 && g.start.elapsed() <= HISTORY
            }) {
                donor.pair(lane, source, Instant::now(), true);
            }
        }
    }

    fn offer(
        &self,
        id: usize,
        lane: &mut Lane,
        (chunk, slots): (usize, usize),
        workers: &WorkerSet<'_>,
        wake: &mut Vec<usize>,
    ) {
        let now = Instant::now();
        if slots == 0 || !lane.can_offer(now) {
            return;
        }
        let mut candidates = [0; HELPERS];
        let count = self.board.candidates(&mut candidates);
        let mut sent = 0;
        for &dst in &candidates[..count] {
            let Ok(mut target) = self.lanes[dst].try_lock() else {
                continue;
            };
            if !target.idle
                || workers.state(target.driver) == WorkerState::Callback
                || !target.can_accept(now)
            {
                continue;
            }
            if chunk == 2 {
                lane.pair(&mut target, id, now, false);
            } else {
                lane.give(&mut target, chunk, now, false);
                lane.siblings = Siblings::default();
            }
            self.activate(dst, &mut target, wake);
            sent += 1;
            if sent == slots {
                break;
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn sample_keeps_cheap_work_local_and_limits_ordinary_shares() {
        let mut g = Group {
            start: Instant::now(),
            turn: 0,
            prefix: 123,
            offered: false,
        };
        let us = Duration::from_micros;
        assert_eq!(g.chunk(2, us(1)), None);
        assert_eq!(g.chunk(4, us(1)), Some(0));
        assert_eq!(g.chunk(4, us(2)), Some(64));
        g.prefix = 27;
        assert_eq!(g.chunk(4, us(15)), Some(0));
        assert_eq!(g.chunk(2, us(16)), Some(2));
        assert_eq!(g.chunk(4, us(16)), Some(2));
    }
}
