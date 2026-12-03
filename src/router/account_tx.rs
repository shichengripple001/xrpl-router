//! `account_tx` over a span of ledgers that several node groups hold.
//!
//! xrpld's paging marker is `{ledger, seq}` of the first row not returned, and it only resumes at a
//! row that exists, so the router never invents one. It uses the marker a node gives, or, when a page
//! fills up at a group's end, reads the first row of the next group to build one.

use super::{Router, Span, Target, Topo};
use crate::reply::Reply;
use crate::rpc::{self, Params};
use futures_util::future::join_all;
use serde_json::{json, Value};
use std::collections::HashMap;

/// Groups asked at once when a page runs on past the group it started in. A page usually fills in its
/// first group, which is asked alone; a quiet account's page crosses many groups, and asking them a
/// few at a time keeps it from paying one round trip per group.
const LOOKAHEAD: usize = 4;

/// The request, read as xrpld reads it.
struct Query {
    account: String,
    limit: u64,
    forward: bool,
    min: u32,
    max: u32,
    marker: Option<(u32, u32)>,
}

/// A request the router does not walk itself.
enum NotWalked {
    /// The live nodes answer it (and give xrpld's own error if it is wrong).
    ToLive,
    Error(Value),
}

fn read_query(params: &Params, method: &str, earliest: u32, top: u32) -> Result<Query, NotWalked> {
    let Some(account) = params.get("account").and_then(Value::as_str) else {
        return Err(NotWalked::ToLive);
    };
    // `limit` as xrpld reads it for an ordinary client: default 200, clamped to 10..=400.
    let (lmin, ldef, lmax) = rpc::ACCOUNT_TX_LIMIT;
    let limit = match params.get("limit") {
        None | Some(Value::Null) => ldef,
        Some(v) => match v.as_u64() {
            Some(l) if l > 0 => l.clamp(lmin, lmax),
            _ => return Err(NotWalked::ToLive),
        },
    };
    let forward = params
        .get("forward")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let bound = |key: &str, default: u32| -> Result<u32, NotWalked> {
        match params.get(key) {
            None | Some(Value::Null) => Ok(default),
            Some(v) => match v.as_i64() {
                Some(-1) => Ok(default),
                Some(x) if x >= 0 => Ok(x.min(u32::MAX as i64) as u32),
                _ => Err(NotWalked::Error(rpc::error(
                    "lgrIdxMalformed",
                    58,
                    "Ledger index malformed.",
                    method,
                    params,
                ))),
            },
        }
    };
    let min = bound("ledger_index_min", earliest)?.max(earliest);
    let max = bound("ledger_index_max", top)?.min(top);
    if min > max {
        return Err(NotWalked::Error(rpc::error(
            "lgrIdxsInvalid",
            57,
            "Ledger indexes invalid.",
            method,
            params,
        )));
    }
    let marker = match params.get("marker") {
        None | Some(Value::Null) => None,
        Some(m) => match (
            m.get("ledger").and_then(Value::as_u64),
            m.get("seq").and_then(Value::as_u64),
        ) {
            (Some(l), Some(s)) if l <= u32::MAX as u64 && s <= u32::MAX as u64 => {
                Some((l as u32, s as u32))
            }
            _ => {
                return Err(NotWalked::Error(rpc::invalid_params(
                    "invalid marker. Provide ledger index via ledger field, and transaction sequence number via seq field",
                    method,
                    params,
                )))
            }
        },
    };
    Ok(Query {
        account: account.to_string(),
        limit,
        forward,
        min,
        max,
        marker,
    })
}

/// The request for one group's part of the page.
fn page(params: &Params, s: Span, limit: u64, marker: Option<(u32, u32)>) -> Params {
    let mut p = params.clone();
    p.insert("limit".into(), json!(limit));
    p.insert("ledger_index_min".into(), json!(s.lo));
    p.insert("ledger_index_max".into(), json!(s.hi));
    match marker {
        Some((l, q)) => p.insert("marker".into(), json!({ "ledger": l, "seq": q })),
        None => p.remove("marker"),
    };
    p
}

/// The paging marker that points at this `account_tx` row.
fn row_marker(row: &Value) -> Option<Value> {
    let ledger = row
        .get("ledger_index")
        .or_else(|| row.get("tx").and_then(|t| t.get("ledger_index")))
        .or_else(|| row.get("tx_json").and_then(|t| t.get("ledger_index")))
        .and_then(Value::as_u64)?;
    // JSON metadata is an object; binary is hex, under `meta` (api v1) or `meta_blob` (api v2).
    let seq = match row.get("meta").or_else(|| row.get("meta_blob"))? {
        Value::Object(m) => m.get("TransactionIndex")?.as_u64()?,
        // Binary metadata starts with the TransactionIndex field (id 0x20 0x1C, then 4 bytes).
        Value::String(h) => {
            let h = h.get(..12)?.to_ascii_uppercase();
            let rest = h.strip_prefix("201C")?;
            u64::from_str_radix(rest, 16).ok()?
        }
        _ => return None,
    };
    Some(json!({ "ledger": ledger, "seq": seq }))
}

impl Router {
    pub(super) async fn account_tx(
        &self,
        t: &Topo,
        method: &str,
        params: Params,
        ip: Option<&str>,
    ) -> Reply {
        let named = |k: &str| params.get(k).map(|v| !v.is_null()).unwrap_or(false);
        if named("ledger_hash") || named("ledger_index") {
            return self.ledger_scoped(t, method, params, ip).await;
        }
        let Some(top) = t.validated() else {
            return rpc::no_upstream(method, &params).into();
        };
        let map = t.ledger_map(top);
        let earliest = map.first().map(|s| s.lo).unwrap_or_else(|| t.live_first());
        match read_query(&params, method, earliest, top) {
            Ok(q) => self.walk(t, method, &params, ip, &map, &q).await.into(),
            Err(NotWalked::ToLive) => {
                self.send(t, Target::Live, method, &params, 0, None, ip, true)
                    .await
            }
            Err(NotWalked::Error(e)) => e.into(),
        }
    }

    /// Fill one page from the groups in order, oldest or newest first.
    async fn walk(
        &self,
        t: &Topo,
        method: &str,
        params: &Params,
        ip: Option<&str>,
        map: &[Span],
        q: &Query,
    ) -> Value {
        let gap_error = |s: Span| {
            rpc::error(
                "lgrNotFound",
                21,
                &format!("Ledgers {}-{} are not available.", s.lo, s.hi),
                method,
                params,
            )
        };
        let no_marker = || {
            rpc::error(
                "internal",
                73,
                "Could not build a paging marker.",
                method,
                params,
            )
        };
        // A marker that points into a hole: the next page reports the hole instead of skipping it.
        let gap_marker =
            |s: Span| json!({ "ledger": if q.forward { s.lo } else { s.hi }, "seq": 0 });

        let mut order: Vec<Span> = map
            .iter()
            .filter_map(|s| {
                let (lo, hi) = (s.lo.max(q.min), s.hi.min(q.max));
                (lo <= hi).then_some(Span { lo, hi, ..*s })
            })
            .collect();
        if !q.forward {
            order.reverse();
        }
        let mut i = 0;
        if let Some((ml, _)) = q.marker {
            match order.iter().position(|s| ml >= s.lo && ml <= s.hi) {
                Some(p) if order[p].target.is_none() => return gap_error(order[p]),
                Some(p) => i = p,
                None => {
                    return rpc::invalid_params(
                        "marker is outside the requested ledgers",
                        method,
                        params,
                    )
                }
            }
        }

        let mut rows: Vec<Value> = Vec::new();
        let mut next: Option<Value> = None;
        // Answers already fetched for groups further on (asked for at least the rows still needed).
        let mut ready: HashMap<usize, Value> = HashMap::new();
        let mut mark = q.marker;
        let mut first = true;
        while i < order.len() {
            let s = order[i];
            let need = q.limit - rows.len() as u64;
            if s.target.is_none() {
                if need > 0 {
                    return gap_error(s);
                }
                next = Some(gap_marker(s));
                break;
            }
            if !ready.contains_key(&i) {
                // This group, and after the page's first group the next few as well (up to a hole).
                let width = if first { 1 } else { LOOKAHEAD };
                let batch: Vec<usize> = (i..order.len())
                    .take(width)
                    .take_while(|&j| order[j].target.is_some())
                    .collect();
                let pages: Vec<(Target, Span, Params)> = batch
                    .iter()
                    .map(|&j| {
                        let m = if j == i { mark.take() } else { None };
                        (
                            order[j].target.unwrap_or(Target::Live),
                            order[j],
                            page(params, order[j], need.max(1), m),
                        )
                    })
                    .collect();
                // A live piece goes to a live node that holds every ledger of it.
                let answers =
                    join_all(pages.iter().map(|(g, s, p)| {
                        self.send(t, *g, method, p, 0, Some((s.lo, s.hi)), ip, true)
                    }))
                    .await;
                for (j, r) in batch.into_iter().zip(answers) {
                    ready.insert(j, r.into_value());
                }
            }
            first = false;
            let mut r = ready.remove(&i).unwrap_or(Value::Null);
            if rpc::is_error(&r) {
                return r;
            }
            let got = match r.get_mut("transactions").map(Value::take) {
                Some(Value::Array(a)) => a,
                _ => Vec::new(),
            };
            if need == 0 {
                // The page is full: the first row of the next group that has one starts the next page.
                if let Some(row) = got.first() {
                    match row_marker(row) {
                        Some(m) => next = Some(m),
                        None => return no_marker(),
                    }
                    break;
                }
                i += 1;
                continue;
            }
            let need = need as usize;
            if got.len() > need {
                // Asked ahead for more than fits: the first row left out starts the next page.
                match row_marker(&got[need]) {
                    Some(m) => next = Some(m),
                    None => return no_marker(),
                }
                rows.extend(got.into_iter().take(need));
                break;
            }
            rows.extend(got);
            if let Some(m) = r
                .get_mut("marker")
                .map(Value::take)
                .filter(|m| !m.is_null())
            {
                next = Some(m);
                break;
            }
            i += 1;
        }

        let mut res = json!({
            "account": q.account,
            "ledger_index_min": q.min,
            "ledger_index_max": q.max,
            "limit": q.limit,
            "transactions": rows,
            "validated": true,
            "status": "success",
        });
        if let Some(m) = next {
            res["marker"] = m;
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marker_from_every_row_format() {
        let idx = 0x2Au64;
        let blob = format!("201C{idx:08X}F8E5110061");
        // api v1 JSON, api v2 JSON, api v1 binary, api v2 binary
        for row in [
            json!({"ledger_index": 7, "meta": {"TransactionIndex": idx}, "tx": {"ledger_index": 7}}),
            json!({"ledger_index": 7, "meta": {"TransactionIndex": idx}, "tx_json": {}, "hash": "AB"}),
            json!({"ledger_index": 7, "meta": blob, "tx_blob": "12"}),
            json!({"ledger_index": 7, "meta_blob": blob.to_ascii_lowercase(), "tx_blob": "12"}),
        ] {
            assert_eq!(
                row_marker(&row),
                Some(json!({"ledger": 7, "seq": idx})),
                "{row}"
            );
        }
        assert_eq!(
            row_marker(&json!({"ledger_index": 7, "meta_blob": "20"})),
            None
        );
    }
}
