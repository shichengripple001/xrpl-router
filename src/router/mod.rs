//! Where each request goes, and what is answered from memory.

mod account_tx;
mod ledgers;
mod lookup;

pub use ledgers::{Span, Target};

use crate::config::Config;
use crate::nodes::{Kind as NodeKind, Node, Pool};
use crate::reply::Reply;
use crate::rpc::{self, Params, Sel};
use crate::upstream::Upstream;
use moka::future::Cache;
use serde_json::{json, Value};
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

/// Replicas of one slice of history. What the slice holds is whatever its nodes report.
pub struct RangeGroup {
    pub pool: Pool,
}

pub struct Router {
    pub up: Arc<Upstream>,
    pub live: Pool,
    pub ranges: Vec<RangeGroup>,
    pub nft: Option<Pool>,
    live_first_cfg: Option<u32>,
    /// Answers that hold until the next ledger closes.
    ttl: Cache<String, Reply>,
    /// Answers about validated ledgers, which never change, as JSON text: the weight is the real size,
    /// so `immutable_mb` bounds the memory.
    imm: Cache<String, Arc<str>>,
    /// Which node group holds a ledger hash or a transaction.
    found: Cache<String, Target>,
    /// Hashes no range group holds (for `not_found_ms`).
    absent: Cache<String, ()>,
    /// Searches that ask every range group at once.
    searches: Semaphore,
}

/// The cache key of a request. Serializes the parameters as they are (a map with sorted keys).
fn cache_key(method: &str, params: &Params) -> String {
    let mut k = String::with_capacity(method.len() + 64);
    k.push_str(method);
    k.push('|');
    k.push_str(&serde_json::to_string(params).unwrap_or_default());
    k
}

impl Router {
    pub fn new(cfg: &Config) -> Router {
        let up = Arc::new(Upstream::new(
            Duration::from_millis(cfg.upstream.timeout_ms),
            Duration::from_millis(cfg.upstream.poll_ms),
            cfg.upstream.retries,
            Duration::from_millis(cfg.upstream.queue_ms),
        ));
        let inflight = cfg.upstream.max_inflight;
        Router {
            up,
            live: Pool::new(
                &cfg.live.nodes,
                NodeKind::Live {
                    require_full: cfg.live.require_full,
                },
                inflight,
            ),
            ranges: cfg
                .range
                .iter()
                .map(|r| RangeGroup {
                    pool: Pool::new(&r.nodes, NodeKind::Range, inflight),
                })
                .collect(),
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
                .weigher(|k: &String, v: &Arc<str>| {
                    (k.len() + v.len() + 64).min(u32::MAX as usize) as u32
                })
                .build(),
            found: Cache::builder().max_capacity(2_000_000).build(),
            absent: Cache::builder()
                .max_capacity(1_000_000)
                .time_to_live(Duration::from_millis(cfg.cache.not_found_ms))
                .build(),
            searches: Semaphore::new(cfg.upstream.max_searches.max(1)),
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

    fn pool(&self, target: Target) -> &Pool {
        match target {
            Target::Live => &self.live,
            Target::Range(i) => &self.ranges[i].pool,
        }
    }

    /// Send to a node of the group. For the live nodes, `at` names the ledgers the request needs, so
    /// it only goes to a live node that holds them (the live nodes need not hold the same history).
    #[allow(clippy::too_many_arguments)]
    async fn send(
        &self,
        target: Target,
        method: &str,
        params: &Params,
        min_validated: u32,
        at: Option<(u32, u32)>,
        ip: Option<&str>,
        retry: bool,
    ) -> Reply {
        let at = if target == Target::Live { at } else { None };
        match self
            .up
            .call_pool(
                self.pool(target),
                method,
                params,
                min_validated,
                at,
                ip,
                retry,
            )
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("{method}: {e}");
                rpc::no_upstream(method, params).into()
            }
        }
    }

    /// An answer about a validated ledger: from memory, or fetched once (by one caller at a time per
    /// key) and kept. Errors and answers about ledgers that can still change are not kept.
    async fn cached(&self, key: String, fetch: impl Future<Output = Reply>) -> Reply {
        let r = self
            .imm
            .try_get_with(key, async {
                let r = fetch.await;
                if r.is_validated_success() {
                    Ok(r.text())
                } else {
                    Err(r)
                }
            })
            .await;
        match r {
            Ok(text) => Reply::cached(text),
            Err(e) => (*e).clone(),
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
                // Not every live node holds it: the router picks one that does.
                Sel::Seq(s) => s < self.live_all_from(),
                Sel::Hash(_) => true,
                _ => false,
            },
        }
    }

    /// Answer one request (the `result` object).
    ///
    /// The router is an ordinary (not administrative) client of the nodes, so xrpld applies its own
    /// permissions and limits, per client address. The router only decides which node answers.
    pub async fn handle(&self, method: &str, params: Params, ip: Option<&str>) -> Reply {
        if rpc::is_admin_method(method) {
            return rpc::no_permission(method, &params).into();
        }
        match method {
            "ping" => json!({ "status": "success" }).into(),
            "server_info" | "server_state" | "fee" | "ledger_current" | "ledger_closed" => {
                self.per_ledger(method, params, ip).await
            }
            "account_tx" => self.account_tx(method, params, ip).await,
            "tx" => self.tx(method, params, ip).await,
            "nft_info" | "nfts_by_issuer" | "nft_history" => match &self.nft {
                Some(pool) => match self
                    .up
                    .call_pool(pool, method, &params, 0, None, ip, true)
                    .await
                {
                    Ok(r) => r,
                    Err(_) => rpc::no_upstream(method, &params).into(),
                },
                None => rpc::error(
                    "notImpl",
                    74,
                    "This method needs the NFT service, which is not configured.",
                    method,
                    &params,
                )
                .into(),
            },
            _ => self.ledger_scoped(method, params, ip).await,
        }
    }

    /// Answers about the newest ledger, shared by all clients until the next one closes.
    async fn per_ledger(&self, method: &str, params: Params, ip: Option<&str>) -> Reply {
        let r = self
            .ttl
            .try_get_with(cache_key(method, &params), async {
                let r = self
                    .send(Target::Live, method, &params, 0, None, ip, true)
                    .await;
                if r.is_error() {
                    Err(r)
                } else {
                    Ok(r)
                }
            })
            .await;
        match r {
            Ok(r) => r,
            Err(e) => (*e).clone(),
        }
    }

    async fn ledger_scoped(&self, method: &str, mut params: Params, ip: Option<&str>) -> Reply {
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
                None => {
                    return self
                        .send(Target::Live, method, &params, 0, None, ip, retry)
                        .await
                }
            },
            Sel::Seq(s) => s,
            Sel::Hash(h) => return self.by_hash(method, params, h, ip).await,
            Sel::Current | Sel::Closed | Sel::Bad => {
                return self
                    .send(Target::Live, method, &params, 0, None, ip, retry)
                    .await
            }
        };
        let Some(target) = self.target_for(seq) else {
            return rpc::lgr_not_found(method, &params).into();
        };
        let at = Some((seq, seq));
        if !n.map(|n| seq <= n).unwrap_or(false) {
            return self.send(target, method, &params, 0, at, ip, retry).await;
        }
        let key = cache_key(method, &params);
        self.cached(key, self.send(target, method, &params, seq, at, ip, retry))
            .await
    }

    /// What the router knows, for `/status`.
    pub fn status(&self) -> Value {
        let nodes = |p: &Pool| -> Vec<Value> {
            p.nodes
                .iter()
                .map(|n| {
                    json!({
                        "node": n.name,
                        "healthy": n.healthy.load(Ordering::Relaxed),
                        "validated": n.validated.load(Ordering::Relaxed),
                        "requests": n.requests.load(Ordering::Relaxed),
                        "failures": n.failures.load(Ordering::Relaxed),
                    })
                })
                .collect()
        };
        let lf = self.live_first();
        let ranges: Vec<Value> = self
            .ranges
            .iter()
            .map(|g| json!({ "holds": g.pool.coverage(), "nodes": nodes(&g.pool) }))
            .collect();
        // Ledgers nobody serves, between the groups and up to the live window.
        let top = self.validated().unwrap_or(lf).max(lf);
        let gaps: Vec<Value> = self
            .ledger_map(top)
            .iter()
            .filter(|s| s.target.is_none())
            .map(|s| json!([s.lo, s.hi]))
            .collect();
        json!({
            "validated": self.validated(),
            "live_first": lf,
            "live_all_from": self.live_all_from(),
            "live": nodes(&self.live),
            "ranges": ranges,
            "gaps": gaps,
            "nft": self.nft.as_ref().map(nodes),
        })
    }
}
