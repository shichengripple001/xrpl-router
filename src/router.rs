//! Where each request goes, and what is answered from memory.

use crate::config::Config;
use crate::nodes::{Kind as NodeKind, Node, Pool, Upstream};
use crate::rpc::{self, Params, Sel};
use futures_util::stream::{FuturesUnordered, StreamExt};
use moka::future::Cache;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// Target number for the live nodes; a range node group is its index in `ranges`.
pub const LIVE: usize = usize::MAX;
/// Ledgers between node groups that no node holds.
const GAP: usize = usize::MAX - 1;

/// Replicas of one slice of history. What the slice holds is whatever its nodes report.
pub struct RangeGroup {
    pub pool: Pool,
}

struct Entry {
    v: Value,
    weight: u32,
}

pub struct Router {
    pub up: Arc<Upstream>,
    pub live: Pool,
    pub ranges: Vec<RangeGroup>,
    pub nft: Option<Pool>,
    live_first_cfg: Option<u32>,
    /// Answers that hold until the next ledger closes.
    ttl: Cache<String, Value>,
    /// Answers about validated ledgers, which never change.
    imm: Cache<String, Arc<Entry>>,
    /// Which node group holds a ledger hash or a transaction.
    found: Cache<String, usize>,
}

impl Router {
    pub fn new(cfg: &Config) -> Router {
        let up = Arc::new(Upstream::new(
            Duration::from_millis(cfg.upstream.timeout_ms),
            Duration::from_millis(cfg.upstream.poll_ms),
            cfg.upstream.retries,
        ));
        let inflight = cfg.upstream.max_inflight;
        let ranges: Vec<RangeGroup> = cfg
            .range
            .iter()
            .map(|r| RangeGroup {
                pool: Pool::new(&r.nodes, NodeKind::Range, inflight),
            })
            .collect();
        Router {
            up,
            live: Pool::new(
                &cfg.live.nodes,
                NodeKind::Live {
                    require_full: cfg.live.require_full,
                },
                inflight,
            ),
            ranges,
            nft: cfg
                .nft
                .as_ref()
                .map(|n| Pool::new(&n.nodes, NodeKind::Nft, inflight)),
            live_first_cfg: cfg.live.first,
            ttl: Cache::builder()
                .max_capacity(2000)
                .time_to_live(Duration::from_millis(cfg.cache.ttl_ms))
                .build(),
            imm: Cache::builder()
                .max_capacity(cfg.cache.immutable_mb * 1024 * 1024)
                .weigher(|_k: &String, e: &Arc<Entry>| e.weight)
                .build(),
            found: Cache::builder().max_capacity(2_000_000).build(),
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

    /// Newest validated ledger every healthy live node has.
    pub fn validated(&self) -> Option<u32> {
        self.live.min_validated()
    }

    /// Oldest ledger the live nodes serve. Ranges are cut off below it so the two never overlap.
    pub fn live_first(&self) -> u32 {
        self.live_first_cfg
            .or_else(|| self.live.first_complete())
            .unwrap_or(0)
    }

    /// The node group that holds this ledger: the live nodes from `live_first` on, otherwise the
    /// first range group whose nodes all report holding it.
    pub fn target_for(&self, seq: u32) -> Option<usize> {
        let lf = self.live_first();
        if seq >= lf {
            return Some(LIVE);
        }
        self.ranges
            .iter()
            .position(|g| g.pool.coverage().iter().any(|&(a, b)| a <= seq && seq <= b))
    }

    fn pool(&self, target: usize) -> &Pool {
        if target == LIVE {
            &self.live
        } else {
            &self.ranges[target].pool
        }
    }

    async fn send(
        &self,
        target: usize,
        method: &str,
        params: &Params,
        min_validated: u32,
        ip: Option<&str>,
        retry: bool,
    ) -> Value {
        match self
            .up
            .call_pool(self.pool(target), method, params, min_validated, ip, retry)
            .await
        {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!("{method}: {e}");
                rpc::no_upstream(method, params)
            }
        }
    }

    /// Does the router answer this message itself, or can it go straight to a live node? Used by
    /// the WebSocket proxy, which forwards everything else untouched.
    pub fn intercepts(&self, method: &str, params: &Params) -> bool {
        if rpc::is_admin_method(method) {
            return true;
        }
        match method {
            "ping" | "server_info" | "server_state" | "fee" | "ledger_current"
            | "ledger_closed" | "account_tx" | "tx" | "nft_info" | "nfts_by_issuer"
            | "nft_history" => true,
            _ => match rpc::selector(params) {
                Sel::Seq(s) => self.target_for(s) != Some(LIVE),
                Sel::Hash(_) => true,
                _ => false,
            },
        }
    }

    /// Answer one request. Returns the `result` object.
    ///
    /// The router is an ordinary (not administrative) client of the nodes, so xrpld applies its own
    /// permissions and limits, per client address. The router only decides which node answers.
    pub async fn handle(&self, method: &str, params: Params, ip: Option<&str>) -> Value {
        if rpc::is_admin_method(method) {
            return rpc::no_permission(method, &params);
        }
        match method {
            "ping" => json!({ "status": "success" }),
            "server_info" | "server_state" | "fee" | "ledger_current" | "ledger_closed" => {
                self.per_ledger(method, params, ip).await
            }
            "account_tx" => self.account_tx(method, params, ip).await,
            "tx" => self.tx(method, params, ip).await,
            "nft_info" | "nfts_by_issuer" | "nft_history" => match &self.nft {
                Some(pool) => match self.up.call_pool(pool, method, &params, 0, ip, true).await {
                    Ok(v) => v,
                    Err(_) => rpc::no_upstream(method, &params),
                },
                None => rpc::error(
                    "notImpl",
                    74,
                    "This method needs the NFT service, which is not configured.",
                    method,
                    &params,
                ),
            },
            _ => self.ledger_scoped(method, params, ip).await,
        }
    }

    async fn per_ledger(&self, method: &str, params: Params, ip: Option<&str>) -> Value {
        let key = format!("{method}|{}", Value::Object(params.clone()));
        let r = self
            .ttl
            .try_get_with(key, async {
                let r = self.send(LIVE, method, &params, 0, ip, true).await;
                if rpc::is_error(&r) {
                    Err(Arc::new(r))
                } else {
                    Ok(r)
                }
            })
            .await;
        match r {
            Ok(v) => v,
            Err(e) => (**e).clone(),
        }
    }

    async fn ledger_scoped(&self, method: &str, mut params: Params, ip: Option<&str>) -> Value {
        // A request that changes state is never sent twice.
        let retry = !matches!(method, "submit" | "submit_multisigned");
        let n = self.validated();
        let seq = match rpc::selector(&params) {
            Sel::Validated => match n {
                Some(n) => {
                    // Name the ledger, so every node answers about the same one.
                    params.insert("ledger_index".into(), json!(n));
                    n
                }
                None => return self.send(LIVE, method, &params, 0, ip, retry).await,
            },
            Sel::Seq(s) => s,
            Sel::Hash(h) => return self.by_hash(method, params, h, ip).await,
            Sel::Current | Sel::Closed | Sel::Bad => {
                return self.send(LIVE, method, &params, 0, ip, retry).await
            }
        };
        let Some(target) = self.target_for(seq) else {
            return rpc::lgr_not_found(method, &params);
        };
        let pinned = n.map(|n| seq <= n).unwrap_or(false);
        if !pinned {
            return self.send(target, method, &params, 0, ip, retry).await;
        }
        let key = format!("{method}|{}", Value::Object(params.clone()));
        let r = self
            .imm
            .try_get_with(key, async {
                let r = self.send(target, method, &params, seq, ip, retry).await;
                cacheable(r)
            })
            .await;
        match r {
            Ok(e) => e.v.clone(),
            Err(e) => (**e).clone(),
        }
    }

    async fn by_hash(&self, method: &str, params: Params, hash: String, ip: Option<&str>) -> Value {
        let key = format!("ledger:{hash}");
        let target = match self.found.get(&key).await {
            Some(t) => t,
            None => match self.find_ledger_hash(&hash, ip).await {
                Some(t) => {
                    self.found.insert(key, t).await;
                    t
                }
                None => return rpc::lgr_not_found(method, &params),
            },
        };
        self.send(target, method, &params, 0, ip, true).await
    }

    /// Ask the live nodes, then every range, which one knows this ledger hash.
    async fn find_ledger_hash(&self, hash: &str, ip: Option<&str>) -> Option<usize> {
        let mut p = Params::new();
        p.insert("ledger_hash".into(), json!(hash));
        if let Ok(r) = self
            .up
            .call_pool(&self.live, "ledger", &p, 0, ip, true)
            .await
        {
            if !rpc::is_error(&r) {
                return Some(LIVE);
            }
        }
        let mut futs = FuturesUnordered::new();
        for (i, r) in self.ranges.iter().enumerate() {
            let p = p.clone();
            futs.push(async move {
                (
                    i,
                    self.up.call_pool(&r.pool, "ledger", &p, 0, ip, true).await,
                )
            });
        }
        while let Some((i, res)) = futs.next().await {
            if let Ok(r) = res {
                if !rpc::is_error(&r) {
                    return Some(i);
                }
            }
        }
        None
    }

    async fn tx(&self, method: &str, params: Params, ip: Option<&str>) -> Value {
        if let Some(seq) = params
            .get("ctid")
            .and_then(Value::as_str)
            .and_then(rpc::ctid_ledger)
        {
            return match self.target_for(seq) {
                Some(t) => self.send(t, method, &params, 0, ip, true).await,
                None => rpc::error("txnNotFound", 29, "Transaction not found.", method, &params),
            };
        }
        let hash = params
            .get("transaction")
            .and_then(Value::as_str)
            .filter(|h| rpc::is_hash(h))
            .map(str::to_ascii_uppercase);
        let Some(hash) = hash else {
            return self.send(LIVE, method, &params, 0, ip, true).await;
        };
        let key = format!("{method}|{}", Value::Object(params.clone()));
        let r = self
            .imm
            .try_get_with(key, async {
                let r = self.tx_search(method, &params, &hash, ip).await;
                cacheable(r)
            })
            .await;
        match r {
            Ok(e) => e.v.clone(),
            Err(e) => (**e).clone(),
        }
    }

    /// Live nodes first; if they do not have the transaction, every range is asked at once.
    async fn tx_search(
        &self,
        method: &str,
        params: &Params,
        hash: &str,
        ip: Option<&str>,
    ) -> Value {
        let fkey = format!("tx:{hash}");
        if let Some(t) = self.found.get(&fkey).await {
            return self.send(t, method, params, 0, ip, true).await;
        }
        let live = self.send(LIVE, method, params, 0, ip, true).await;
        // The live nodes could not answer (busy, amendment blocked, down): the ranges may still
        // hold it, but "not found" can then not be claimed.
        let live_down = crate::nodes::is_retriable(&live)
            || live.get("error").and_then(Value::as_str) == Some("noNetwork");
        let live_missing = live.get("error").and_then(Value::as_str) == Some("txnNotFound");
        if !(live_missing || live_down) || self.ranges.is_empty() {
            return live;
        }
        let mut futs = FuturesUnordered::new();
        for (i, r) in self.ranges.iter().enumerate() {
            futs.push(async move {
                (
                    i,
                    self.up
                        .call_pool(&r.pool, method, params, 0, ip, true)
                        .await,
                )
            });
        }
        let mut unsure = false;
        while let Some((i, res)) = futs.next().await {
            match res {
                Ok(r) if !rpc::is_error(&r) => {
                    self.found.insert(fkey, i).await;
                    return r;
                }
                Ok(r) if r.get("error").and_then(Value::as_str) == Some("txnNotFound") => {}
                _ => unsure = true,
            }
        }
        // A range that could not answer might hold it: do not claim it does not exist.
        if unsure || live_down {
            rpc::no_upstream(method, params)
        } else {
            live
        }
    }

    /// `account_tx` over a span of ledgers: walk the node groups in order, filling `limit`.
    ///
    /// xrpld's paging marker is `{ledger, seq}` of the first row not returned, and it only resumes at
    /// a row that exists, so the router never invents one. It uses the marker a node gives, or, when
    /// a group ends exactly at the limit, reads the first row of the next group to build one.
    async fn account_tx(&self, method: &str, params: Params, ip: Option<&str>) -> Value {
        let named = |k: &str| params.get(k).map(|v| !v.is_null()).unwrap_or(false);
        if named("ledger_hash") || named("ledger_index") {
            return self.ledger_scoped(method, params, ip).await;
        }
        let Some(account) = params
            .get("account")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return self.send(LIVE, method, &params, 0, ip, true).await;
        };
        // `limit` as xrpld reads it for an ordinary client: default 200, clamped to 10..=400. A value
        // xrpld would refuse goes to a live node, which says so itself.
        let (lmin, ldef, lmax) = rpc::ACCOUNT_TX_LIMIT;
        let limit = match params.get("limit") {
            None | Some(Value::Null) => ldef,
            Some(v) => match v.as_u64() {
                Some(l) if l > 0 => l.clamp(lmin, lmax),
                _ => return self.send(LIVE, method, &params, 0, ip, true).await,
            },
        };
        let forward = params
            .get("forward")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let Some(n) = self.validated() else {
            return rpc::no_upstream(method, &params);
        };

        // All the ledgers the service holds, oldest first, as (first, last, target). A group's ledgers
        // are what its nodes report; where two groups hold the same ledger the earlier one serves it,
        // and the live nodes serve everything from `live_first` on.
        let lf = self.live_first();
        let mut groups: Vec<(u32, u32, usize)> = Vec::new();
        for (i, g) in self.ranges.iter().enumerate() {
            for (a, b) in g.pool.coverage() {
                let hi = b.min(lf.saturating_sub(1));
                if a <= hi {
                    groups.push((a, hi, i));
                }
            }
        }
        groups.sort();
        let mut segs: Vec<(u32, u32, usize)> = Vec::new();
        let mut end = 0u32;
        for (a, b, i) in groups {
            let lo = a.max(end + 1);
            if lo <= b {
                segs.push((lo, b, i));
            }
            end = end.max(b);
        }
        if lf <= n {
            segs.push((lf.max(1), n, LIVE));
        }
        let earliest = segs.first().map(|s| s.0).unwrap_or(lf);
        // Holes between the groups: no node holds these ledgers.
        let mut with_gaps: Vec<(u32, u32, usize)> = Vec::new();
        for s in segs {
            if let Some(prev) = with_gaps.last() {
                if s.0 > prev.1 + 1 {
                    with_gaps.push((prev.1 + 1, s.0 - 1, GAP));
                }
            }
            with_gaps.push(s);
        }
        let segs = with_gaps;
        let gap_error = |lo: u32, hi: u32| {
            rpc::error(
                "lgrNotFound",
                21,
                &format!("Ledgers {lo}-{hi} are not available."),
                method,
                &params,
            )
        };

        let bound = |key: &str, default: u32| -> Result<u32, Value> {
            match params.get(key) {
                None | Some(Value::Null) => Ok(default),
                Some(v) => match v.as_i64() {
                    Some(-1) => Ok(default),
                    Some(x) if x >= 0 => Ok(x.min(u32::MAX as i64) as u32),
                    _ => Err(rpc::error(
                        "lgrIdxMalformed",
                        58,
                        "Ledger index malformed.",
                        method,
                        &params,
                    )),
                },
            }
        };
        let (min, max) = match (
            bound("ledger_index_min", earliest),
            bound("ledger_index_max", n),
        ) {
            (Ok(a), Ok(b)) => (a.max(earliest), b.min(n)),
            (Err(e), _) | (_, Err(e)) => return e,
        };
        if min > max {
            return rpc::error(
                "lgrIdxsInvalid",
                57,
                "Ledger indexes invalid.",
                method,
                &params,
            );
        }

        let marker = match params.get("marker") {
            None | Some(Value::Null) => None,
            Some(m) => match (m.get("ledger").and_then(Value::as_u64), m.get("seq").and_then(Value::as_u64)) {
                (Some(l), Some(s)) if l <= u32::MAX as u64 && s <= u32::MAX as u64 => Some((l as u32, s as u32)),
                _ => {
                    return rpc::invalid_params(
                        "invalid marker. Provide ledger index via ledger field, and transaction sequence number via seq field",
                        method,
                        &params,
                    )
                }
            },
        };

        let mut order: Vec<(u32, u32, usize)> = segs
            .iter()
            .filter_map(|&(a, b, t)| {
                let (lo, hi) = (a.max(min), b.min(max));
                (lo <= hi).then_some((lo, hi, t))
            })
            .collect();
        if !forward {
            order.reverse();
        }
        let mut start = 0;
        if let Some((ml, _)) = marker {
            match order.iter().position(|s| ml >= s.0 && ml <= s.1) {
                Some(p) if order[p].2 == GAP => return gap_error(order[p].0, order[p].1),
                Some(p) => start = p,
                None => {
                    return rpc::invalid_params(
                        "marker is outside the requested ledgers",
                        method,
                        &params,
                    )
                }
            }
        }

        let page = |lo: u32, hi: u32, lim: u64, mark: Option<(u32, u32)>| -> Params {
            let mut p = params.clone();
            p.insert("limit".into(), json!(lim));
            p.insert("ledger_index_min".into(), json!(lo));
            p.insert("ledger_index_max".into(), json!(hi));
            match mark {
                Some((l, s)) => p.insert("marker".into(), json!({ "ledger": l, "seq": s })),
                None => p.remove("marker"),
            };
            p
        };

        let mut txs: Vec<Value> = Vec::new();
        let mut out_marker: Option<Value> = None;
        let mut mark = marker;
        let mut i = start;
        while i < order.len() {
            let (lo, hi, t) = order[i];
            let remaining = limit - txs.len() as u64;
            // A marker that points into a hole: the next page reports it instead of skipping it.
            let gap_marker =
                |lo: u32, hi: u32| json!({ "ledger": if forward { lo } else { hi }, "seq": 0 });
            if t == GAP && remaining > 0 {
                return gap_error(lo, hi);
            }
            if remaining == 0 {
                // The page is full and the groups so far had nothing left: is there more?
                for &(lo, hi, t) in &order[i..] {
                    if t == GAP {
                        out_marker = Some(gap_marker(lo, hi));
                        break;
                    }
                    let r = self
                        .send(t, method, &page(lo, hi, 1, None), 0, ip, true)
                        .await;
                    if rpc::is_error(&r) {
                        return r;
                    }
                    if let Some(row) = r["transactions"].get(0) {
                        match row_marker(row) {
                            Some(m) => out_marker = Some(m),
                            None => {
                                return rpc::error(
                                    "internal",
                                    73,
                                    "Could not build a paging marker.",
                                    method,
                                    &params,
                                )
                            }
                        }
                        break;
                    }
                }
                break;
            }
            let r = self
                .send(
                    t,
                    method,
                    &page(lo, hi, remaining, mark.take()),
                    0,
                    ip,
                    true,
                )
                .await;
            if rpc::is_error(&r) {
                return r;
            }
            if let Some(a) = r["transactions"].as_array() {
                txs.extend(a.iter().cloned());
            }
            if let Some(m) = r.get("marker").filter(|m| !m.is_null()) {
                out_marker = Some(m.clone());
                break;
            }
            i += 1;
        }

        let mut res = json!({
            "account": account,
            "ledger_index_min": min,
            "ledger_index_max": max,
            "limit": limit,
            "transactions": txs,
            "validated": true,
            "status": "success",
        });
        if let Some(m) = out_marker {
            res["marker"] = m;
        }
        res
    }

    /// What the router knows, for `/status`.
    pub fn status(&self) -> Value {
        let nodes = |p: &Pool| -> Vec<Value> {
            p.nodes
                .iter()
                .map(|n| {
                    json!({
                        "node": n.name,
                        "healthy": n.healthy.load(std::sync::atomic::Ordering::Relaxed),
                        "validated": n.validated.load(std::sync::atomic::Ordering::Relaxed),
                        "requests": n.requests.load(std::sync::atomic::Ordering::Relaxed),
                        "failures": n.failures.load(std::sync::atomic::Ordering::Relaxed),
                    })
                })
                .collect()
        };
        let lf = self.live_first();
        let mut covered: Vec<(u32, u32)> = Vec::new();
        let ranges: Vec<Value> = self
            .ranges
            .iter()
            .map(|g| {
                let cov = g.pool.coverage();
                for &(a, b) in &cov {
                    let hi = b.min(lf.saturating_sub(1));
                    if a <= hi {
                        covered.push((a, hi));
                    }
                }
                json!({ "holds": cov, "nodes": nodes(&g.pool) })
            })
            .collect();
        // Ledgers nobody serves, between the groups and up to the live window.
        covered.sort();
        let mut gaps: Vec<Value> = Vec::new();
        let mut end = covered.first().map(|c| c.0.saturating_sub(1)).unwrap_or(0);
        for (a, b) in covered {
            if a > end + 1 {
                gaps.push(json!([end + 1, a - 1]));
            }
            end = end.max(b);
        }
        if !self.ranges.is_empty() && lf > end + 1 && end > 0 {
            gaps.push(json!([end + 1, lf - 1]));
        }
        json!({
            "validated": self.validated(),
            "live_first": lf,
            "live": nodes(&self.live),
            "ranges": ranges,
            "gaps": gaps,
            "nft": self.nft.as_ref().map(nodes),
        })
    }
}

/// Keep an answer about a validated ledger, which never changes. Errors are not kept.
fn cacheable(r: Value) -> Result<Arc<Entry>, Arc<Value>> {
    if r.get("status").and_then(Value::as_str) == Some("success")
        && r.get("validated").and_then(Value::as_bool) == Some(true)
    {
        let weight = (r.to_string().len() + 128).min(u32::MAX as usize) as u32;
        Ok(Arc::new(Entry { v: r, weight }))
    } else {
        Err(Arc::new(r))
    }
}

/// The paging marker that points at this `account_tx` row.
fn row_marker(row: &Value) -> Option<Value> {
    let ledger = row
        .get("ledger_index")
        .or_else(|| row.get("tx").and_then(|t| t.get("ledger_index")))
        .or_else(|| row.get("tx_json").and_then(|t| t.get("ledger_index")))
        .and_then(Value::as_u64)?;
    let seq = match row.get("meta")? {
        Value::Object(m) => m.get("TransactionIndex")?.as_u64()?,
        // Binary: the metadata starts with the TransactionIndex field (id 0x20 0x1C, then 4 bytes).
        Value::String(h) => {
            let h = h.to_ascii_uppercase();
            let rest = h.strip_prefix("201C")?;
            u64::from_str_radix(rest.get(..8)?, 16).ok()?
        }
        _ => return None,
    };
    Some(json!({ "ledger": ledger, "seq": seq }))
}
