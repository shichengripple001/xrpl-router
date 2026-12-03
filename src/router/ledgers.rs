//! The nodes the router sends to, and which group holds which ledgers.

use crate::config::{Config, NodeSpec};
use crate::nodes::{Kind, Node, Pool};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

/// A group of nodes a request can go to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    Live,
    /// Index into `Topo::ranges`.
    Range(usize),
}

/// A stretch of ledgers and who serves it; `target` is `None` for ledgers no node holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub lo: u32,
    pub hi: u32,
    pub target: Option<Target>,
}

/// Replicas of one slice of history. What the slice holds is whatever its nodes report.
pub struct RangeGroup {
    pub pool: Pool,
}

/// The nodes, as configured. A reload builds a new one and swaps it in whole; a request uses one
/// `Topo` from start to end, so group numbers in it stay consistent.
pub struct Topo {
    /// Counts reloads; what was learned about a group number holds only for the same generation.
    pub generation: u64,
    pub live: Pool,
    pub ranges: Vec<RangeGroup>,
    pub nft: Option<Pool>,
    live_first_cfg: Option<u32>,
    /// The newest `validated` handed out; it does not go back when a node that fell behind returns.
    validated_floor: AtomicU32,
}

impl Topo {
    /// The nodes of `cfg`. A node already known (`old`, by kind and address) is reused with its
    /// health, counters and slots; the others are new and not yet polled.
    pub fn build(cfg: &Config, old: Option<&Topo>, generation: u64) -> Topo {
        let inflight = cfg.upstream.max_inflight;
        let known: HashMap<(String, Kind), Arc<Node>> = old
            .map(|t| {
                t.all_nodes()
                    .into_iter()
                    .map(|n| ((n.rpc.clone(), n.kind), n))
                    .collect()
            })
            .unwrap_or_default();
        let node = |spec: &NodeSpec, kind: Kind| -> Arc<Node> {
            known
                .get(&(spec.rpc().to_string(), kind))
                .cloned()
                .unwrap_or_else(|| Node::new(spec, kind, inflight))
        };
        let pool = |specs: &[NodeSpec], kind: Kind| {
            Pool::of(specs.iter().map(|s| node(s, kind)).collect())
        };
        Topo {
            generation,
            live: pool(
                &cfg.live.nodes,
                Kind::Live {
                    require_full: cfg.live.require_full,
                },
            ),
            ranges: cfg
                .range
                .iter()
                .map(|r| RangeGroup {
                    pool: pool(&r.nodes, Kind::Range),
                })
                .collect(),
            nft: cfg.nft.as_ref().map(|n| pool(&n.nodes, Kind::Nft)),
            live_first_cfg: cfg.live.first,
            validated_floor: AtomicU32::new(
                old.map(|t| t.validated_floor.load(Ordering::Relaxed))
                    .unwrap_or(0),
            ),
        }
    }

    pub fn all_nodes(&self) -> Vec<Arc<Node>> {
        let mut v: Vec<Arc<Node>> = self.live.nodes.clone();
        for r in &self.ranges {
            v.extend(r.pool.nodes.iter().cloned());
        }
        if let Some(n) = &self.nft {
            v.extend(n.nodes.iter().cloned());
        }
        v
    }

    pub fn pool(&self, target: Target) -> &Pool {
        match target {
            Target::Live => &self.live,
            Target::Range(i) => &self.ranges[i].pool,
        }
    }

    /// Newest validated ledger every healthy live node has. A node that returns behind does not pull
    /// it back (clients expect it never to go down): requests for the newer ledgers go to the nodes
    /// that hold them. If no healthy node reaches the old value (all restarted behind), it restarts
    /// from what they have.
    pub fn validated(&self) -> Option<u32> {
        let min = self.live.min_validated()?;
        let best = self.live.max_validated().unwrap_or(min);
        let floor = self.validated_floor.load(Ordering::Relaxed);
        let v = if floor <= best { min.max(floor) } else { min };
        self.validated_floor.store(v, Ordering::Relaxed);
        Some(v)
    }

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
