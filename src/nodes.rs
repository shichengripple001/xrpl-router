use crate::config::NodeSpec;
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Semaphore;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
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
}

pub struct Pool {
    pub nodes: Vec<Arc<Node>>,
    rr: AtomicUsize,
}

impl Pool {
    pub fn new(specs: &[NodeSpec], kind: Kind, max_inflight: usize) -> Pool {
        let nodes = specs
            .iter()
            .map(|s| {
                Arc::new(Node {
                    name: s.rpc().to_string(),
                    rpc: s.rpc().to_string(),
                    ws: s.ws(),
                    kind,
                    healthy: AtomicBool::new(true),
                    validated: AtomicU32::new(0),
                    complete: RwLock::new(Vec::new()),
                    sem: Semaphore::new(max_inflight),
                    requests: AtomicU64::new(0),
                    failures: AtomicU64::new(0),
                })
            })
            .collect();
        Pool {
            nodes,
            rr: AtomicUsize::new(0),
        }
    }

    /// Next node, round robin, skipping the ones in `tried`. Healthy nodes that hold at least
    /// `min_validated` come first; if there are none, any untried node is better than failing.
    pub fn pick(&self, tried: &[usize], min_validated: u32) -> Option<(usize, Arc<Node>)> {
        let n = self.nodes.len();
        let start = self.rr.fetch_add(1, Ordering::Relaxed);
        for strict in [true, false] {
            for i in 0..n {
                let idx = (start + i) % n;
                if tried.contains(&idx) {
                    continue;
                }
                let node = &self.nodes[idx];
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

    /// Oldest ledger that every healthy node holds without a gap up to its tip.
    pub fn first_complete(&self) -> Option<u32> {
        self.nodes
            .iter()
            .filter(|n| n.healthy.load(Ordering::Relaxed))
            .filter_map(|n| n.complete.read().unwrap().last().map(|r| r.0))
            .max()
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

pub fn is_retriable(result: &Value) -> bool {
    matches!(
        result.get("error").and_then(Value::as_str),
        Some("tooBusy" | "noNetwork" | "notReady" | "slowDown" | "noCurrent" | "amendmentBlocked")
    )
}

pub struct Upstream {
    pub http: reqwest::Client,
    pub retries: usize,
    pub poll: Duration,
}

impl Upstream {
    pub fn new(timeout: Duration, poll: Duration, retries: usize) -> Upstream {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(256)
            .connect_timeout(Duration::from_secs(3))
            .timeout(timeout)
            .build()
            .expect("http client");
        Upstream {
            http,
            retries,
            poll,
        }
    }

    /// One JSON-RPC call to one node. Returns the `result` object.
    pub async fn call(
        &self,
        node: &Node,
        method: &str,
        params: &Map<String, Value>,
        client_ip: Option<&str>,
    ) -> Result<Value, String> {
        let _permit = node.sem.acquire().await.map_err(|e| e.to_string())?;
        let body = json!({ "method": method, "params": [Value::Object(params.clone())] });
        let mut req = self.http.post(&node.rpc).json(&body);
        if let Some(ip) = client_ip {
            req = req.header("X-Forwarded-For", ip);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        match serde_json::from_slice::<Value>(&bytes) {
            Ok(mut v) => match v.get_mut("result") {
                Some(r) => Ok(r.take()),
                None => Err(format!("{}: reply has no result", node.name)),
            },
            // xrpld answers a command the caller may not run with a bare 403 "Forbidden". That is an
            // answer for the client, not a broken node.
            Err(_)
                if status == reqwest::StatusCode::FORBIDDEN
                    || status == reqwest::StatusCode::UNAUTHORIZED =>
            {
                Ok(crate::rpc::error(
                    "noPermission",
                    6,
                    "You don't have permission for this command.",
                    method,
                    params,
                ))
            }
            Err(e) => Err(format!("{}: bad reply ({status}): {e}", node.name)),
        }
    }

    /// A call that moves to another node of the pool when one fails or says it is busy.
    pub async fn call_pool(
        &self,
        pool: &Pool,
        method: &str,
        params: &Map<String, Value>,
        min_validated: u32,
        client_ip: Option<&str>,
        retry: bool,
    ) -> Result<Value, String> {
        let attempts = if retry { 1 + self.retries } else { 1 };
        let mut tried: Vec<usize> = Vec::new();
        let mut last: Result<Value, String> = Err("no node available".into());
        for _ in 0..attempts {
            let Some((idx, node)) = pool.pick(&tried, min_validated) else {
                break;
            };
            tried.push(idx);
            node.requests.fetch_add(1, Ordering::Relaxed);
            match self.call(&node, method, params, client_ip).await {
                Ok(r) if is_retriable(&r) => {
                    node.failures.fetch_add(1, Ordering::Relaxed);
                    last = Ok(r)
                }
                Ok(r) => return Ok(r),
                Err(e) => {
                    node.failures.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!("{e}");
                    last = Err(e);
                }
            }
        }
        last
    }
}

/// Ask a node for `server_info` and update what the router knows about it.
pub async fn poll_node(up: &Upstream, node: &Node) {
    let r = tokio::time::timeout(
        Duration::from_secs(3),
        up.call(node, "server_info", &Map::new(), None),
    )
    .await;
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

pub fn spawn_poller(up: Arc<Upstream>, node: Arc<Node>) {
    tokio::spawn(async move {
        loop {
            poll_node(&up, &node).await;
            tokio::time::sleep(up.poll).await;
        }
    });
}
