//! Which node group holds which ledgers.

use super::Router;

/// A group of nodes a request can go to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Live,
    /// Index into `Router::ranges`.
    Range(usize),
}

/// A stretch of ledgers and who serves it; `target` is `None` for ledgers no node holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub lo: u32,
    pub hi: u32,
    pub target: Option<Target>,
}

impl Router {
    /// Oldest ledger the live nodes serve: from here on, every ledger is held by at least one healthy
    /// live node (a request goes to one that holds it). Ranges are cut off below it so the two never
    /// overlap.
    pub fn live_first(&self) -> u32 {
        self.live_first_cfg
            .or_else(|| self.live.first_held_by_any())
            .unwrap_or(0)
    }

    /// Oldest ledger every healthy live node holds. Below it, a live node may lack a ledger, so a
    /// WebSocket request for it is answered by the router instead of the client's own live node.
    pub fn live_all_from(&self) -> u32 {
        self.live_first_cfg
            .or_else(|| self.live.first_held_by_all())
            .unwrap_or(0)
            .max(self.live_first())
    }

    /// The node group that holds this ledger: the live nodes from `live_first` on, otherwise the
    /// first range group whose nodes all report holding it.
    pub fn target_for(&self, seq: u32) -> Option<Target> {
        if seq >= self.live_first() {
            return Some(Target::Live);
        }
        self.ranges
            .iter()
            .position(|g| g.pool.coverage().iter().any(|&(a, b)| a <= seq && seq <= b))
            .map(Target::Range)
    }

    /// Every ledger from the oldest any group holds up to `top`, oldest first, with the holes between
    /// the groups. Where two range groups hold the same ledger the earlier one serves it, and the live
    /// nodes serve everything from `live_first` on.
    pub fn ledger_map(&self, top: u32) -> Vec<Span> {
        let lf = self.live_first();
        let mut held: Vec<(u32, u32, usize)> = Vec::new();
        for (i, g) in self.ranges.iter().enumerate() {
            for (a, b) in g.pool.coverage() {
                let hi = b.min(lf.saturating_sub(1));
                if a <= hi {
                    held.push((a, hi, i));
                }
            }
        }
        held.sort();
        let mut map: Vec<Span> = Vec::new();
        let push = |map: &mut Vec<Span>, lo: u32, hi: u32, target: Target| {
            if let Some(last) = map.last() {
                if lo > last.hi + 1 {
                    map.push(Span {
                        lo: last.hi + 1,
                        hi: lo - 1,
                        target: None,
                    });
                }
            }
            map.push(Span {
                lo,
                hi,
                target: Some(target),
            });
        };
        let mut end = 0u32;
        for (a, b, i) in held {
            let lo = a.max(end + 1);
            if lo <= b {
                push(&mut map, lo, b, Target::Range(i));
            }
            end = end.max(b);
        }
        if lf <= top {
            // The live window, cut where the set of live nodes holding a ledger changes: each piece
            // goes to a node that holds all of it.
            let mut lo = lf.max(1);
            for cut in self.live.holder_changes(lo, top) {
                push(&mut map, lo, cut - 1, Target::Live);
                lo = cut;
            }
            push(&mut map, lo, top, Target::Live);
        }
        map
    }
}
