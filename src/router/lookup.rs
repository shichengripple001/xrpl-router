//! Requests that name a transaction or a ledger by hash: the router has to find the group that holds
//! it. The live nodes are asked first; then every range group at once, within a limit on how many
//! such searches run together, and a hash no group holds is remembered for a while.

use super::{Router, Target, Topo};
use crate::reply::Reply;
use crate::rpc::{self, Params};
use crate::upstream::is_retriable;
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde_json::{json, Value};

/// What asking every range group found.
enum Search {
    At(usize, Reply),
    /// Every group answered that it does not hold it.
    Absent,
    /// A group could not answer: it may hold it.
    Unsure,
    /// Too many searches are running.
    Busy,
}

/// Why a ledger hash was not placed.
enum Miss {
    NotFound,
    Down,
    Busy,
}

impl Router {
    /// Ask every range group at once; the first answer without an error wins. `absent` is the error a
    /// node gives when it does not hold the thing asked for.
    async fn search(
        &self,
        t: &Topo,
        method: &str,
        params: &Params,
        ip: Option<&str>,
        absent: &str,
    ) -> Search {
        let _permit = match tokio::time::timeout(self.up.queue, self.searches.acquire()).await {
            Ok(Ok(p)) => p,
            _ => return Search::Busy,
        };
        let mut futs: FuturesUnordered<_> = t
            .ranges
            .iter()
            .enumerate()
            .map(|(i, g)| async move {
                (
                    i,
                    self.up
                        .call_pool(&g.pool, method, params, 0, None, ip, true)
                        .await,
                )
            })
            .collect();
        let mut unsure = false;
        while let Some((i, res)) = futs.next().await {
            match res {
                Ok(r) if !r.is_error() => return Search::At(i, r),
                Ok(r) if r.error() == Some(absent) => {}
                _ => unsure = true,
            }
        }
        if unsure {
            Search::Unsure
        } else {
            Search::Absent
        }
    }

    /// Ask the live nodes for something named by hash. One node's `absent` error is the answer when
    /// every live node holds the same ledgers; when they do not (one was restarted and lacks older
    /// history), the others are asked too, and the first that has it answers.
    async fn live_lookup(
        &self,
        t: &Topo,
        method: &str,
        params: &Params,
        ip: Option<&str>,
        absent: &str,
    ) -> Reply {
        let first = self
            .send(t, Target::Live, method, params, 0, None, ip, true)
            .await;
        if first.error() != Some(absent) || t.live_first() >= t.live_all_from() {
            return first;
        }
        let mut futs: FuturesUnordered<_> = t
            .live
            .nodes
            .iter()
            .filter(|n| n.healthy.load(std::sync::atomic::Ordering::Relaxed))
            .map(|n| async move {
                n.requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.up.call(n, method, params, ip).await
            })
            .collect();
        while let Some(r) = futs.next().await {
            if let Ok(r) = r {
                if !r.is_error() {
                    return r;
                }
            }
        }
        first
    }

    pub(super) async fn tx(
        &self,
        t: &Topo,
        method: &str,
        params: Params,
        ip: Option<&str>,
    ) -> Reply {
        if let Some(seq) = params
            .get("ctid")
            .and_then(Value::as_str)
            .and_then(rpc::ctid_ledger)
        {
            return match t.target_for(seq) {
                Some(target) => {
                    self.send(t, target, method, &params, 0, Some((seq, seq)), ip, true)
                        .await
                }
                None => {
                    rpc::error("txnNotFound", 29, "Transaction not found.", method, &params).into()
                }
            };
        }
        let hash = params
            .get("transaction")
            .and_then(Value::as_str)
            .filter(|h| rpc::is_hash(h))
            .map(str::to_ascii_uppercase);
        let Some(hash) = hash else {
            return self
                .send(t, Target::Live, method, &params, 0, None, ip, true)
                .await;
        };
        let key = super::cache_key(method, &params);
        self.cached(key, self.tx_search(t, method, &params, &hash, ip))
            .await
    }

    async fn tx_search(
        &self,
        t: &Topo,
        method: &str,
        params: &Params,
        hash: &str,
        ip: Option<&str>,
    ) -> Reply {
        let key = format!("tx:{hash}");
        if let Some(target) = self.found_in(t, &key).await {
            return self
                .send(t, target, method, params, 0, None, ip, true)
                .await;
        }
        let live = self.live_lookup(t, method, params, ip, "txnNotFound").await;
        if live.error() == Some("slowDown") {
            return live;
        }
        // The live nodes could not answer (busy, amendment blocked, down): the ranges may still hold
        // it, but "not found" can then not be claimed.
        let live_down = is_retriable(&live) || live.error() == Some("noNetwork");
        let live_missing = live.error() == Some("txnNotFound");
        if !(live_missing || live_down) || t.ranges.is_empty() {
            return live;
        }
        if !self.absent.contains_key(&key) {
            match self.search(t, method, params, ip, "txnNotFound").await {
                Search::At(i, r) => {
                    self.found
                        .insert(key, (t.generation, Target::Range(i)))
                        .await;
                    return r;
                }
                Search::Absent => self.absent.insert(key, ()).await,
                Search::Unsure => return rpc::no_upstream(method, params).into(),
                Search::Busy => return rpc::too_busy(method, params).into(),
            }
        }
        if live_down {
            rpc::no_upstream(method, params).into()
        } else {
            live
        }
    }

    pub(super) async fn by_hash(
        &self,
        t: &Topo,
        method: &str,
        params: Params,
        hash: String,
        ip: Option<&str>,
    ) -> Reply {
        match self.place_ledger_hash(t, &hash, ip).await {
            Ok((target, seq)) => {
                let at = seq.map(|s| (s, s));
                self.send(t, target, method, &params, 0, at, ip, true).await
            }
            Err(Miss::NotFound) => rpc::lgr_not_found(method, &params).into(),
            Err(Miss::Down) => rpc::no_upstream(method, &params).into(),
            Err(Miss::Busy) => rpc::too_busy(method, &params).into(),
        }
    }

    /// The group that holds this ledger hash, and for the live nodes the ledger's number (the live
    /// nodes need not all hold it). A range group is remembered; the live nodes are not (their window
    /// moves on, and asking them first is one call).
    async fn place_ledger_hash(
        &self,
        t: &Topo,
        hash: &str,
        ip: Option<&str>,
    ) -> Result<(Target, Option<u32>), Miss> {
        let key = format!("ledger:{hash}");
        if let Some(target) = self.found_in(t, &key).await {
            return Ok((target, None));
        }
        let mut p = Params::new();
        p.insert("ledger_hash".into(), json!(hash));
        let live = self.live_lookup(t, "ledger", &p, ip, "lgrNotFound").await;
        if !live.is_error() {
            return Ok((Target::Live, ledger_seq(&live.into_value())));
        }
        let live_down = is_retriable(&live) || live.error() == Some("noNetwork");
        if !self.absent.contains_key(&key) {
            match self.search(t, "ledger", &p, ip, "lgrNotFound").await {
                Search::At(i, _) => {
                    self.found
                        .insert(key, (t.generation, Target::Range(i)))
                        .await;
                    return Ok((Target::Range(i), None));
                }
                Search::Absent => self.absent.insert(key, ()).await,
                Search::Unsure => return Err(Miss::Down),
                Search::Busy => return Err(Miss::Busy),
            }
        }
        Err(if live_down {
            Miss::Down
        } else {
            Miss::NotFound
        })
    }
}

/// The ledger number in a `ledger` answer: `ledger_index` at the top (a number), or inside `ledger`
/// (a string in api v1).
fn ledger_seq(r: &Value) -> Option<u32> {
    let v = r
        .get("ledger_index")
        .or_else(|| r.get("ledger").and_then(|l| l.get("ledger_index")))?;
    let n = match v {
        Value::Number(n) => n.as_u64()?,
        Value::String(s) => s.parse().ok()?,
        _ => return None,
    };
    u32::try_from(n).ok()
}
