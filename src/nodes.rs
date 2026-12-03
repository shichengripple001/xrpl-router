//! The nodes the router knows: their health, the ledgers they hold, and groups of replicas.

use crate::config::NodeSpec;
use crate::reply::Reply;
use crate::upstream::Upstream;
use serde_json::{Map, Value};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Kind {
    Live { require_full: bool },
    Range,
    Nft,
}

pub struct Node {
    pub name: String,
    pub rpc: String,
    pub ws: String,
    pub kind: Kind,
    pub healthy: AtomicBool,
    /// Newest validated ledger the node reports (0 when unknown).
    pub validated: AtomicU32,
    /// `complete_ledgers` as the node reports it.
    pub complete: RwLock<Vec<(u32, u32)>>,
    pub sem: Semaphore,
    /// Client requests sent to this node, and how many of them failed or came back busy.
    pub requests: AtomicU64,
    pub failures: AtomicU64,
    /// Removed from the configuration by a reload: its poller stops.
    pub retired: AtomicBool,
}

impl Node {
    pub fn new(spec: &NodeSpec, kind: Kind, max_inflight: usize) -> Arc<Node> {
        Arc::new(Node {
            name: spec.rpc().to_string(),
            rpc: spec.rpc().to_string(),
            ws: spec.ws(),
            kind,
            healthy: AtomicBool::new(true),
            validated: AtomicU32::new(0),
            complete: RwLock::new(Vec::new()),
            sem: Semaphore::new(max_inflight),
            requests: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            retired: AtomicBool::new(false),
        })
    }

    /// The ledgers the node holds, from its last `server_info`. `complete_ledgers` can trail the
    /// node's own newest validated ledger by a ledger or two, so the newest range reaches at least that.
    pub fn history(&self) -> Vec<(u32, u32)> {
        let mut h = self.complete.read().unwrap().clone();
        let v = self.validated.load(Ordering::Relaxed);
        if let Some(last) = h.last_mut() {
            if v > last.1 {
                last.1 = v;
            }
        }
        h
    }

    /// Does the node hold every ledger of `lo..=hi`?
    pub fn holds(&self, lo: u32, hi: u32) -> bool {
        self.history().iter().any(|&(a, b)| a <= lo && hi <= b)
    }
}

pub struct Pool {
    pub nodes: Vec<Arc<Node>>,
    rr: AtomicUsize,
}

impl Pool {
    pub fn new(specs: &[NodeSpec], kind: Kind, max_inflight: usize) -> Pool {
        Pool::of(
            specs
                .iter()
                .map(|s| Node::new(s, kind, max_inflight))
                .collect(),
        )
    }

    /// A pool of nodes that already exist (a reload keeps a node's health and counters).
    pub fn of(nodes: Vec<Arc<Node>>) -> Pool {
        Pool {
            nodes,
            rr: AtomicUsize::new(0),
        }
    }

    /// Next node, round robin, skipping the ones in `tried` and the ones that do not hold every ledger
    /// of `span`. Healthy nodes that have validated at least `min_validated` come first; if there are
    /// none, any untried node that holds the span is better than failing.
    pub fn pick(
        &self,
        tried: &[usize],
        min_validated: u32,
        span: Option<(u32, u32)>,
    ) -> Option<(usize, Arc<Node>)> {
        let n = self.nodes.len();
        let start = self.rr.fetch_add(1, Ordering::Relaxed);
        for strict in [true, false] {
            for i in 0..n {
                let idx = (start + i) % n;
                if tried.contains(&idx) {
                    continue;
                }
                let node = &self.nodes[idx];
                if let Some((lo, hi)) = span {
                    if !node.holds(lo, hi) {
                        continue;
                    }
                }
                if strict
                    && !(node.healthy.load(Ordering::Relaxed)
                        && node.validated.load(Ordering::Relaxed) >= min_validated)
                {
                    continue;
                }
                return Some((idx, node.clone()));
            }
        }
        None
    }

    /// The newest ledger every healthy node has validated, so a client never gets a ledger that
    /// the next request cannot find.
    pub fn min_validated(&self) -> Option<u32> {
        self.nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .map(|n| n.validated.load(Ordering::Relaxed))
            .filter(|v| *v > 0)
            .min()
    }

    /// The newest ledger any healthy node has validated.
    pub fn max_validated(&self) -> Option<u32> {
        self.nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .map(|n| n.validated.load(Ordering::Relaxed))
            .max()
            .filter(|v| *v > 0)
    }

    /// Oldest ledger that every healthy node holds without a gap up to its tip.
    pub fn first_held_by_all(&self) -> Option<u32> {
        self.nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .filter_map(|n| n.complete.read().unwrap().last().map(|r| r.0))
            .max()
    }

    /// Oldest ledger from which, up to the newest, every ledger is held by at least one healthy node.
    /// A node restarted with a hole behind it does not shrink this, as long as another node still
    /// holds what it lacks.
    pub fn first_held_by_any(&self) -> Option<u32> {
        let mut all: Vec<(u32, u32)> = self
            .nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .flat_map(|n| n.history())
            .collect();
        all.sort();
        // Merge, then the run that reaches the newest ledger.
        let mut runs: Vec<(u32, u32)> = Vec::new();
        for (a, b) in all {
            match runs.last_mut() {
                Some(last) if a <= last.1.saturating_add(1) => last.1 = last.1.max(b),
                _ => runs.push((a, b)),
            }
        }
        runs.last().map(|r| r.0)
    }

    /// Where, from `lo` on, the set of nodes holding a ledger changes: the starts of the nodes'
    /// histories inside `lo..=hi`.
    pub fn holder_changes(&self, lo: u32, hi: u32) -> Vec<u32> {
        let mut v: Vec<u32> = self
            .nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .flat_map(|n| {
                n.history()
                    .into_iter()
                    .flat_map(|(a, b)| [a, b.saturating_add(1)])
                    .collect::<Vec<_>>()
            })
            .filter(|&x| x > lo && x <= hi)
            .collect();
        v.sort();
        v.dedup();
        v
    }

    /// Ledgers every node of the group holds, from their last `server_info`. A node that has not
    /// answered yet is left out; a node that went down keeps its last answer, so a group that is
    /// down reads as unreachable, not as missing ledgers.
    pub fn coverage(&self) -> Vec<(u32, u32)> {
        let mut acc: Option<Vec<(u32, u32)>> = None;
        for n in &self.nodes {
            let c = n.complete.read().unwrap().clone();
            if c.is_empty() {
                continue;
            }
            acc = Some(match acc {
                None => c,
                Some(a) => crate::nodes::intersect(&a, &c),
            });
        }
        acc.unwrap_or_default()
    }

    pub fn healthy_count(&self) -> usize {
        self.nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .count()
    }
}

/// Ledgers held by both interval lists.
pub fn intersect(a: &[(u32, u32)], b: &[(u32, u32)]) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    for &(a0, a1) in a {
        for &(b0, b1) in b {
            let (lo, hi) = (a0.max(b0), a1.min(b1));
            if lo <= hi {
                out.push((lo, hi));
            }
        }
    }
    out.sort();
    out
}

pub fn parse_ranges(s: &str) -> Vec<(u32, u32)> {
    let mut out = Vec::new();
    for part in s.split(',') {
        let part = part.trim();
        if let Some((a, b)) = part.split_once('-') {
            if let (Ok(a), Ok(b)) = (a.parse(), b.parse()) {
                out.push((a, b));
            }
        } else if let Ok(a) = part.parse() {
            out.push((a, a));
        }
    }
    out
}

/// Ask a node for `server_info` and update what the router knows about it.
pub async fn poll_node(up: &Upstream, node: &Node) {
    let r = tokio::time::timeout(
        Duration::from_secs(3),
        up.request(node, "server_info", &Map::new(), None),
    )
    .await
    .map(|r| r.map(Reply::into_value));
    let was = node.healthy.load(Ordering::Relaxed);
    let (healthy, why) = match r {
        Ok(Ok(res)) if res.get("status").and_then(Value::as_str) == Some("success") => {
            let info = &res["info"];
            let complete = info
                .get("complete_ledgers")
                .and_then(Value::as_str)
                .map(parse_ranges)
                .unwrap_or_default();
            let validated = info["validated_ledger"]["seq"]
                .as_u64()
                .map(|v| v as u32)
                .or_else(|| complete.last().map(|r| r.1))
                .unwrap_or(0);
            let state = info["server_state"].as_str().unwrap_or("");
            let age = info["validated_ledger"]["age"].as_u64().unwrap_or(u64::MAX);
            node.validated.store(validated, Ordering::Relaxed);
            let ok = match node.kind {
                Kind::Live { require_full } => {
                    let serving =
                        state.is_empty() || matches!(state, "full" | "proposing" | "validating");
                    validated > 0 && (serving || (!require_full && age <= 60))
                }
                Kind::Range => !complete.is_empty(),
                Kind::Nft => true,
            };
            let why = if ok {
                String::new()
            } else {
                format!("state {state}, complete_ledgers {:?}", complete)
            };
            *node.complete.write().unwrap() = complete;
            (ok, why)
        }
        Ok(Ok(res)) => (false, format!("server_info failed: {res}")),
        Ok(Err(e)) => (false, e),
        Err(_) => (false, "server_info timed out".into()),
    };
    node.healthy.store(healthy, Ordering::Relaxed);
    if healthy != was {
        if healthy {
            tracing::info!("{} is healthy", node.name);
        } else {
            tracing::warn!("{} is unhealthy: {why}", node.name);
        }
    }
}

/// Poll a node until a reload removes it from the configuration.
pub fn spawn_poller(up: Arc<Upstream>, node: Arc<Node>) {
    tokio::spawn(async move {
        while !node.retired.load(Ordering::Relaxed) {
            poll_node(&up, &node).await;
            tokio::time::sleep(up.poll).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicas_that_disagree_serve_only_what_both_hold() {
        // Replica 1 holds 100-500, replica 2 only 300-600 and 700-800: a ledger one of them lacks
        // is not served by the group (the router would otherwise send it to a node without it).
        let both = intersect(&[(100, 500)], &[(300, 600), (700, 800)]);
        assert_eq!(both, vec![(300, 500)]);
        assert!(intersect(&[(1, 10)], &[(20, 30)]).is_empty());
    }
}
