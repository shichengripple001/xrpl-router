mod common;

use common::*;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use xrpl_router::config::Config;
use xrpl_router::server::{build, App};

const ACC: &str = "rTestAccount";

fn rows(
    acc: &'static str,
    ledgers: std::ops::Range<u32>,
    tag: &str,
) -> Vec<(&'static str, u32, u32, String)> {
    ledgers
        .map(|l| {
            (
                acc,
                l,
                1,
                format!("{:064X}", (l as u64) << 8 | tag.as_bytes()[0] as u64),
            )
        })
        .collect()
}

struct Env {
    live: Vec<Mock>,
    a: Mock,
    b: Mock,
    url: String,
    app: Arc<App>,
}

/// Live holds 1000..=2000, range A 1..=499, range B 500..=1099 (its top 100 overlap the live
/// nodes, so the router must cut them off).
async fn env(nodes_live: usize, nft: bool) -> Env {
    env_with(nodes_live, nft, None).await
}

async fn env_trusting(nodes_live: usize) -> Env {
    env_cfg(nodes_live, false, None, true).await
}

async fn env_with(nodes_live: usize, nft: bool, live_first: Option<u32>) -> Env {
    env_cfg(nodes_live, nft, live_first, false).await
}

async fn env_cfg(nodes_live: usize, nft: bool, live_first: Option<u32>, trust: bool) -> Env {
    env_full(nodes_live, nft, live_first, trust, false).await
}

/// Two live nodes that do not hold the same history: live0 1000..=2000, live1 only 1500..=2000 (as
/// after a restart). live0 also has transactions at 1200..1206 and a ledger hash at 1200.
async fn env_uneven_live() -> Env {
    env_full(2, false, None, false, true).await
}

async fn env_full(
    nodes_live: usize,
    nft: bool,
    live_first: Option<u32>,
    trust: bool,
    uneven: bool,
) -> Env {
    let mut live = Vec::new();
    for i in 0..nodes_live {
        let short = uneven && i == 1;
        let mut r = rows(ACC, 1500..1510, "L");
        let mut h = vec![("11".repeat(32), 1800)];
        if uneven && i == 0 {
            r.extend(rows(ACC, 1200..1206, "X"));
            h.push(("44".repeat(32), 1200));
        }
        live.push(
            spawn_mock(MockSpec {
                name: if i == 0 { "live0" } else { "live1" },
                complete: vec![(if short { 1500 } else { 1000 }, 2000)],
                validated: 2000,
                rows: r,
                hashes: h,
            })
            .await,
        );
    }
    let a = spawn_mock(MockSpec {
        name: "rangeA",
        complete: vec![(1, 499)],
        validated: 499,
        rows: rows(ACC, 100..110, "A"),
        hashes: vec![],
    })
    .await;
    let b = spawn_mock(MockSpec {
        name: "rangeB",
        complete: vec![(500, 1099)],
        validated: 1099,
        rows: rows(ACC, 600..610, "B"),
        hashes: vec![("22".repeat(32), 700)],
    })
    .await;
    let nft_mock = spawn_mock(MockSpec {
        name: "nft",
        complete: vec![(1, 1)],
        validated: 1,
        rows: vec![],
        hashes: vec![],
    })
    .await;
    let live_urls: Vec<String> = live.iter().map(|m| format!("\"{}\"", m.url)).collect();
    let nft_cfg = if nft {
        format!("[nft]\nnodes = [\"{}\"]\n", nft_mock.url)
    } else {
        String::new()
    };
    let toml = format!(
        r#"
listen = "127.0.0.1:0"
trust_forwarded_for = {}
[live]
nodes = [{}]
{}
[[range]]
nodes = ["{}"]
[[range]]
nodes = ["{}"]
{}
[upstream]
poll_ms = 600000
"#,
        trust,
        live_urls.join(","),
        live_first
            .map(|f| format!("first = {f}"))
            .unwrap_or_default(),
        a.url,
        b.url,
        nft_cfg
    );
    let cfg: Config = toml::from_str(&toml).unwrap();
    cfg.validate().unwrap();
    let app = App::new(&cfg);
    app.start_pollers().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = build(app.clone()).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, serve).await.unwrap() });
    Env {
        live,
        a,
        b,
        url: format!("http://{addr}"),
        app,
    }
}

async fn call(e: &Env, method: &str, params: Value) -> Value {
    let body = json!({ "method": method, "params": [params] });
    let r: Value = reqwest::Client::new()
        .post(&e.url)
        .json(&body)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    r["result"].clone()
}

fn hashes(r: &Value) -> Vec<String> {
    r["transactions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["tx"]["hash"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn routes_by_ledger() {
    let e = env(1, false).await;
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 100}),
    )
    .await;
    assert_eq!(r["node"], "rangeA", "{r}");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 700}),
    )
    .await;
    assert_eq!(r["node"], "rangeB");
    // Overlap: B also holds 1050, but the live nodes own it.
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 1050}),
    )
    .await;
    assert_eq!(r["node"], "live0", "{r}");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": "1500"}),
    )
    .await;
    assert_eq!(r["node"], "live0", "{r}");
    // No ledger named: the open ledger, on a live node.
    let r = call(&e, "account_info", json!({"account": ACC})).await;
    assert_eq!(r["node"], "live0", "{r}");
    // "validated" is rewritten to the explicit ledger number.
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": "validated"}),
    )
    .await;
    assert_eq!(r["ledger_index"], 2000);
    assert_eq!(
        e.live[0].calls_of("account_info").last().unwrap()["ledger_index"],
        2000
    );
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 5}),
    )
    .await;
    assert_eq!(r["node"], "rangeA", "{r}");
}

#[tokio::test(flavor = "multi_thread")]
async fn gap_is_not_found_and_reported() {
    let e = env(1, false).await;
    let s = e.app.router.status();
    assert_eq!(s["gaps"], json!([]), "{s}");
    assert_eq!(s["live_first"], 1000);
    // Live window starts at 1200 and range B stops at 1099: 1100..=1199 is nobody's.
    let e = env_with(1, false, Some(1200)).await;
    let s = e.app.router.status();
    assert_eq!(s["gaps"], json!([[1100, 1199]]), "{s}");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 1150}),
    )
    .await;
    assert_eq!(r["error"], "lgrNotFound", "{r}");
    assert_eq!(
        e.b.count("account_info") + e.live[0].count("account_info"),
        0
    );
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 1099}),
    )
    .await;
    assert_eq!(r["node"], "rangeB");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 1200}),
    )
    .await;
    assert_eq!(r["node"], "live0");
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_pages_across_all_groups_newest_first() {
    let e = env(1, false).await;
    let mut all: Vec<String> = Vec::new();
    let mut marker: Option<Value> = None;
    let mut pages = 0;
    loop {
        let mut p = json!({"account": ACC, "limit": 10});
        if let Some(m) = &marker {
            p["marker"] = m.clone();
        }
        let r = call(&e, "account_tx", p).await;
        assert_eq!(r["status"], "success", "{r}");
        all.extend(hashes(&r));
        pages += 1;
        assert!(pages < 10, "paging does not end");
        match r.get("marker") {
            Some(m) => marker = Some(m.clone()),
            None => break,
        }
    }
    // 10 rows in live, 10 in B, 10 in A: exactly one group per page, so the router has to build
    // the marker at each boundary from the first row of the next group.
    assert_eq!(pages, 3);
    assert_eq!(all.len(), 30);
    let ledgers: Vec<u64> = all
        .iter()
        .map(|h| u64::from_str_radix(h, 16).unwrap() >> 8)
        .collect();
    let mut sorted = ledgers.clone();
    sorted.sort_by(|a, b| b.cmp(a));
    assert_eq!(ledgers, sorted, "newest first, no gaps, no repeats");
    let mut dedup = ledgers.clone();
    dedup.dedup();
    assert_eq!(dedup.len(), 30);
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_pages_oldest_first_and_with_odd_limit() {
    let e = env(1, false).await;
    let mut all = Vec::new();
    let mut marker: Option<Value> = None;
    for _ in 0..10 {
        let mut p = json!({"account": ACC, "limit": 13, "forward": true});
        if let Some(m) = &marker {
            p["marker"] = m.clone();
        }
        let r = call(&e, "account_tx", p).await;
        assert_eq!(r["status"], "success", "{r}");
        all.extend(hashes(&r));
        match r.get("marker") {
            Some(m) => marker = Some(m.clone()),
            None => break,
        }
    }
    assert_eq!(all.len(), 30);
    let ledgers: Vec<u64> = all
        .iter()
        .map(|h| u64::from_str_radix(h, 16).unwrap() >> 8)
        .collect();
    let mut sorted = ledgers.clone();
    sorted.sort();
    assert_eq!(ledgers, sorted);
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_builds_markers_from_binary_rows_too() {
    // One group per page, so every page ends on a group boundary and the router builds the marker
    // from the next group's first row: JSON `meta`, api v1 binary `meta`, api v2 binary `meta_blob`.
    let e = env(1, false).await;
    for (api, binary) in [(1, false), (1, true), (2, true)] {
        let mut ledgers: Vec<u64> = Vec::new();
        let mut marker: Option<Value> = None;
        for _ in 0..10 {
            let mut p = json!({"account": ACC, "limit": 10, "api_version": api, "binary": binary});
            if let Some(m) = &marker {
                p["marker"] = m.clone();
            }
            let r = call(&e, "account_tx", p).await;
            assert_eq!(r["status"], "success", "api {api} binary {binary}: {r}");
            ledgers.extend(
                r["transactions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|t| t["ledger_index"].as_u64().unwrap()),
            );
            match r.get("marker") {
                Some(m) => marker = Some(m.clone()),
                None => break,
            }
        }
        assert_eq!(ledgers.len(), 30, "api {api} binary {binary}: {ledgers:?}");
        let mut sorted = ledgers.clone();
        sorted.sort_by(|a, b| b.cmp(a));
        sorted.dedup();
        assert_eq!(ledgers, sorted, "api {api} binary {binary}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_page_across_several_groups_at_once() {
    // A page bigger than all three groups together: every group's rows, in order, no marker.
    let e = env(1, false).await;
    for forward in [false, true] {
        let r = call(
            &e,
            "account_tx",
            json!({"account": ACC, "limit": 400, "forward": forward}),
        )
        .await;
        let ledgers: Vec<u64> = hashes(&r)
            .iter()
            .map(|h| u64::from_str_radix(h, 16).unwrap() >> 8)
            .collect();
        assert_eq!(ledgers.len(), 30, "{r}");
        let mut sorted = ledgers.clone();
        sorted.sort();
        if !forward {
            sorted.reverse();
        }
        assert_eq!(ledgers, sorted);
        assert!(r.get("marker").is_none(), "{r}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_respects_ledger_bounds() {
    let e = env(1, false).await;
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "limit": 200, "ledger_index_min": 105, "ledger_index_max": 605}),
    )
    .await;
    let ledgers: Vec<u64> = hashes(&r)
        .iter()
        .map(|h| u64::from_str_radix(h, 16).unwrap() >> 8)
        .collect();
    assert_eq!(ledgers.len(), 5 + 6, "{ledgers:?}");
    assert!(ledgers.iter().all(|l| (105..=605).contains(l)));
    assert_eq!(r["ledger_index_min"], 105);
    assert_eq!(r["ledger_index_max"], 605);
    assert!(r.get("marker").is_none());
    // Only the live nodes are asked for a span that is entirely in their window.
    let before = e.a.count("account_tx") + e.b.count("account_tx");
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "ledger_index_min": 1400}),
    )
    .await;
    assert_eq!(hashes(&r).len(), 10);
    assert_eq!(e.a.count("account_tx") + e.b.count("account_tx"), before);
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "ledger_index_min": 900, "ledger_index_max": 800}),
    )
    .await;
    assert_eq!(r["error"], "lgrIdxsInvalid");
}

#[tokio::test(flavor = "multi_thread")]
async fn tx_is_found_in_a_range_and_cached() {
    let e = env(1, false).await;
    let hash = rows(ACC, 100..101, "A")[0].3.clone();
    let r = call(&e, "tx", json!({"transaction": hash})).await;
    assert_eq!(r["node"], "rangeA", "{r}");
    let calls = e.a.count("tx") + e.b.count("tx") + e.live[0].count("tx");
    let r = call(&e, "tx", json!({"transaction": hash})).await;
    assert_eq!(r["node"], "rangeA");
    assert_eq!(
        e.a.count("tx") + e.b.count("tx") + e.live[0].count("tx"),
        calls,
        "second answer comes from memory"
    );
    let r = call(&e, "tx", json!({"transaction": "AB".repeat(32)})).await;
    assert_eq!(r["error"], "txnNotFound", "{r}");
    // Asked again: the live node is asked (it may have been validated since), the ranges are not.
    let (a, b, l) = (e.a.count("tx"), e.b.count("tx"), e.live[0].count("tx"));
    let r = call(&e, "tx", json!({"transaction": "AB".repeat(32)})).await;
    assert_eq!(r["error"], "txnNotFound", "{r}");
    assert_eq!((e.a.count("tx"), e.b.count("tx")), (a, b), "no new search");
    assert_eq!(e.live[0].count("tx"), l + 1);
    // A CTID names its ledger, so only that group is asked.
    let ctid = format!("{:016X}", (0xCu64 << 60) | (700u64 << 32));
    let b_before = e.b.count("tx");
    let live_before = e.live[0].count("tx");
    let _ = call(&e, "tx", json!({"ctid": ctid})).await;
    assert_eq!(e.b.count("tx"), b_before + 1);
    assert_eq!(e.live[0].count("tx"), live_before);
}

#[tokio::test(flavor = "multi_thread")]
async fn ledger_hash_finds_the_group_once() {
    let e = env(1, false).await;
    let r = call(&e, "ledger", json!({"ledger_hash": "22".repeat(32)})).await;
    assert_eq!(r["node"], "rangeB", "{r}");
    let live_before = e.live[0].count("ledger");
    let r = call(
        &e,
        "ledger",
        json!({"ledger_hash": "22".repeat(32), "transactions": true}),
    )
    .await;
    assert_eq!(r["node"], "rangeB");
    assert_eq!(
        e.live[0].count("ledger"),
        live_before,
        "the hash is remembered"
    );
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_hash": "11".repeat(32)}),
    )
    .await;
    assert_eq!(r["node"], "live0", "{r}");
    let r = call(&e, "ledger", json!({"ledger_hash": "33".repeat(32)})).await;
    assert_eq!(r["error"], "lgrNotFound");
    let (a, b) = (e.a.count("ledger"), e.b.count("ledger"));
    let r = call(&e, "ledger", json!({"ledger_hash": "33".repeat(32)})).await;
    assert_eq!(r["error"], "lgrNotFound");
    assert_eq!(
        (e.a.count("ledger"), e.b.count("ledger")),
        (a, b),
        "an unknown hash is not searched for again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn caches_and_local_answers() {
    let e = env(1, false).await;
    for _ in 0..5 {
        let r = call(&e, "fee", json!({})).await;
        assert_eq!(r["status"], "success");
    }
    assert_eq!(
        e.live[0].count("fee"),
        1,
        "five clients, one request to the node"
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    call(&e, "fee", json!({})).await;
    assert_eq!(e.live[0].count("fee"), 2, "refreshed after the ttl");
    for _ in 0..5 {
        call(&e, "ping", json!({})).await;
    }
    assert_eq!(e.live[0].count("ping"), 0);
    // A validated ledger never changes: asked twice, the range is asked once.
    for _ in 0..3 {
        call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_index": 120}),
        )
        .await;
    }
    assert_eq!(e.a.count("account_info"), 1);
    // The open ledger is never kept.
    for _ in 0..3 {
        call(&e, "account_info", json!({"account": ACC})).await;
    }
    assert_eq!(e.live[0].count("account_info"), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn fails_over_when_a_node_is_busy() {
    let e = env(2, false).await;
    e.live[0].set_busy(true);
    for i in 0..12 {
        let r = call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_index": 1200 + i}),
        )
        .await;
        assert_eq!(r["node"], "live1", "{r}");
    }
    // Every node busy: the client is told so, not hung.
    e.live[1].set_busy(true);
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 1300}),
    )
    .await;
    assert_eq!(r["error"], "tooBusy", "{r}");
    // submit is never sent twice.
    e.live[1].set_busy(false);
    e.live[0].set_busy(true);
    let before = e.live[0].count("submit") + e.live[1].count("submit");
    for _ in 0..4 {
        call(&e, "submit", json!({"tx_blob": "1200"})).await;
    }
    assert_eq!(
        e.live[0].count("submit") + e.live[1].count("submit"),
        before + 4
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tx_is_found_when_the_live_node_cannot_answer() {
    let e = env(1, false).await;
    e.live[0].set_busy(true);
    let hash = rows(ACC, 103..104, "A")[0].3.clone();
    let r = call(&e, "tx", json!({"transaction": hash})).await;
    assert_eq!(r["node"], "rangeA", "{r}");
    // Not in any range, and the live node could not say: not "txnNotFound".
    let r = call(&e, "tx", json!({"transaction": "CD".repeat(32)})).await;
    assert_eq!(r["error"], "noNetwork", "{r}");
}

#[tokio::test(flavor = "multi_thread")]
async fn status_counts_requests_per_node() {
    let e = env(2, false).await;
    e.live[0].set_busy(true);
    for i in 0..6 {
        call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_index": 1100 + i}),
        )
        .await;
    }
    call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 150}),
    )
    .await;
    let s = e.app.router.status();
    let live: u64 = s["live"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["requests"].as_u64().unwrap())
        .sum();
    let fails: u64 = s["live"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["failures"].as_u64().unwrap())
        .sum();
    assert!(live >= 6, "{s}");
    assert!(fails >= 1, "the busy node's answers count as failures: {s}");
    assert_eq!(s["ranges"][0]["nodes"][0]["requests"], 1, "{s}");
}

#[tokio::test(flavor = "multi_thread")]
async fn account_tx_does_not_skip_a_gap() {
    // Live from 1200, range B ends at 1099: 1100..=1199 is held by nobody.
    let e = env_with(1, false, Some(1200)).await;
    // The page fills before the gap: fine, and the marker points into the gap.
    let r = call(&e, "account_tx", json!({"account": ACC, "limit": 10})).await;
    assert_eq!(hashes(&r).len(), 10, "{r}");
    assert_eq!(r["marker"], json!({"ledger": 1199, "seq": 0}), "{r}");
    // The next page reaches the gap: an error, not a silent jump to older ledgers.
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "limit": 10, "marker": r["marker"]}),
    )
    .await;
    assert_eq!(r["error"], "lgrNotFound", "{r}");
    assert!(
        r["error_message"].as_str().unwrap().contains("1100-1199"),
        "{r}"
    );
    // A page that would need the gap to be filled.
    let r = call(&e, "account_tx", json!({"account": ACC, "limit": 50})).await;
    assert_eq!(r["error"], "lgrNotFound", "{r}");
    // Spans that do not touch the gap still work.
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "ledger_index_max": 1099}),
    )
    .await;
    assert_eq!(hashes(&r).len(), 20, "{r}");
    let r = call(
        &e,
        "account_tx",
        json!({"account": ACC, "ledger_index_min": 1200}),
    )
    .await;
    assert_eq!(hashes(&r).len(), 10, "{r}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_router_leaves_permissions_and_limits_to_xrpld() {
    let e = env(1, true).await;
    // Nothing is judged or rewritten by the router: the node sees exactly what the client sent.
    call(&e, "submit", json!({"tx_json": {}, "secret": "sXXXX"})).await;
    assert_eq!(e.live[0].calls_of("submit")[0]["secret"], "sXXXX");
    call(
        &e,
        "account_lines",
        json!({"account": ACC, "ledger_index": 100, "limit": 99999}),
    )
    .await;
    assert_eq!(e.a.calls_of("account_lines")[0]["limit"], 99999);
    let r = call(&e, "nonsense_method", json!({})).await;
    assert_eq!(r["error"], "unknownCmd", "xrpld's own answer: {r}");
    assert_eq!(e.live[0].count("nonsense_method"), 1);
    // A command xrpld refuses with a bare 403 reaches the client as noPermission, and the router does
    // not treat the node as broken: no retry on another node, no failure counted.
    let e3 = env(2, false).await;
    let r = call(&e3, "forbidden_probe", json!({})).await;
    assert_eq!(r["error"], "noPermission", "{r}");
    assert_eq!(
        e3.live[0].count("forbidden_probe") + e3.live[1].count("forbidden_probe"),
        1
    );
    let s3 = e3.app.router.status();
    assert!(
        s3["live"]
            .as_array()
            .unwrap()
            .iter()
            .all(|n| n["failures"] == 0),
        "{s3}"
    );
    // A client over xrpld's load limit (a bare 503 for its forwarded address) gets xrpld's slowDown:
    // not retried on another node, which would charge the client again, and not a node failure.
    let r = call(&e3, "overload_probe", json!({})).await;
    assert_eq!(r["error"], "slowDown", "{r}");
    assert_eq!(
        e3.live[0].count("overload_probe") + e3.live[1].count("overload_probe"),
        1
    );
    let s3 = e3.app.router.status();
    assert!(
        s3["live"]
            .as_array()
            .unwrap()
            .iter()
            .all(|n| n["failures"] == 0),
        "{s3}"
    );
    // account_tx is the exception: the router needs to know how many rows a page holds.
    call(
        &e,
        "account_tx",
        json!({"account": ACC, "limit": 99999, "ledger_index_min": 1400}),
    )
    .await;
    assert_eq!(e.live[0].calls_of("account_tx")[0]["limit"], 400);
    call(&e, "account_tx", json!({"account": ACC, "limit": "x"})).await;
    assert_eq!(
        e.live[0].calls_of("account_tx").last().unwrap()["limit"],
        "x",
        "a limit the router cannot read goes to a live node as it is"
    );
    let r = call(&e, "nft_info", json!({"nft_id": "00"})).await;
    assert_eq!(r["node"], "nft");
    let e2 = env(1, false).await;
    let r = call(&e2, "nft_info", json!({"nft_id": "00"})).await;
    assert_eq!(r["error"], "notImpl");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_client_address_reaches_the_nodes() {
    let e = env(1, false).await;
    let c = reqwest::Client::new();
    let body = json!({"method": "account_info", "params": [{"account": ACC, "ledger_index": 100}]});
    // Direct clients: the address that connected, whatever header they send.
    c.post(&e.url)
        .header("X-Forwarded-For", "6.6.6.6")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(e.a.st.fwd.lock().unwrap().last().unwrap(), "127.0.0.1");
    // Behind a load balancer: the last entry, the one the balancer added.
    let e2 = env_trusting(1).await;
    c.post(&e2.url)
        .header("X-Forwarded-For", "6.6.6.6, 9.9.9.9")
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(e2.a.st.fwd.lock().unwrap().last().unwrap(), "9.9.9.9");
}

async fn ws_connect(
    e: &Env,
) -> tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>> {
    tokio_tungstenite::connect_async(e.url.replace("http://", "ws://"))
        .await
        .unwrap()
        .0
}

async fn ws_reply_for(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    id: u64,
) -> Value {
    use futures_util::StreamExt;
    loop {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
        if v["id"] == id {
            return v;
        }
    }
}

async fn ws_ask(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    v: Value,
) -> Value {
    use futures_util::SinkExt;
    let id = v["id"].as_u64().unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        v.to_string().into(),
    ))
    .await
    .unwrap();
    ws_reply_for(ws, id).await
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_passes_everything_through_to_one_live_node_per_client() {
    use futures_util::StreamExt;
    let e = env(1, false).await;
    let mut a = ws_connect(&e).await;
    let mut b = ws_connect(&e).await;
    // Each client has its own upstream connection, carrying the client's address.
    let r = ws_ask(
        &mut a,
        json!({"id": 1, "command": "subscribe", "streams": ["ledger"]}),
    )
    .await;
    assert_eq!(r["status"], "success", "{r}");
    assert!(r["result"]["ledger_index"].as_u64().unwrap() >= 2000, "{r}");
    let r = ws_ask(
        &mut b,
        json!({"id": 1, "command": "subscribe", "streams": ["ledger"]}),
    )
    .await;
    assert_eq!(r["status"], "success", "{r}");
    assert_eq!(
        e.live[0]
            .st
            .ws_conns
            .load(std::sync::atomic::Ordering::SeqCst),
        2
    );
    assert_eq!(
        e.live[0].st.fwd_ws.lock().unwrap().as_slice(),
        ["127.0.0.1", "127.0.0.1"]
    );
    // The node's own stream reaches the client as it is.
    let mut seen = 0;
    while seen < 3 {
        let m = tokio::time::timeout(Duration::from_secs(5), a.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
        if v["type"] == "ledgerClosed" {
            seen += 1;
        }
    }
    // Every kind of subscription is the node's business, not the router's.
    let r = ws_ask(&mut a, json!({"id": 2, "command": "subscribe", "accounts": [ACC], "books": [], "streams": ["transactions_proposed"]})).await;
    assert_eq!(r["status"], "success", "{r}");
    let subs = e.live[0].st.ws_subs.lock().unwrap().clone();
    assert!(
        subs.iter().any(|(_, v)| v["accounts"] == json!([ACC])
            && v["streams"] == json!(["transactions_proposed"])),
        "{subs:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_requests_follow_the_same_routing_as_http() {
    let e = env(1, false).await;
    let mut ws = ws_connect(&e).await;
    // A ledger in a range: answered by the router from the range node, in the WebSocket format.
    let r = ws_ask(
        &mut ws,
        json!({"id": 10, "command": "account_info", "account": ACC, "ledger_index": 100}),
    )
    .await;
    assert_eq!(
        (r["status"].as_str(), r["type"].as_str()),
        (Some("success"), Some("response")),
        "{r}"
    );
    assert_eq!(r["result"]["node"], "rangeA");
    assert!(r["result"].get("status").is_none());
    // A ledger in the live window: passed to the client's own live node untouched.
    let before = e.live[0].count("account_info");
    let r = ws_ask(
        &mut ws,
        json!({"id": 11, "command": "account_info", "account": ACC, "ledger_index": 1500}),
    )
    .await;
    assert_eq!(r["result"]["node"], "live0", "{r}");
    assert_eq!(e.live[0].count("account_info"), before + 1);
    // A ledger nobody holds: the error in xrpld's flat WebSocket form.
    let e2 = env_with(1, false, Some(1200)).await;
    let mut ws2 = ws_connect(&e2).await;
    let r = ws_ask(
        &mut ws2,
        json!({"id": 12, "command": "account_info", "account": ACC, "ledger_index": 1150}),
    )
    .await;
    assert_eq!(
        (r["status"].as_str(), r["error"].as_str()),
        (Some("error"), Some("lgrNotFound")),
        "{r}"
    );
    assert_eq!(r["id"], 12);
    // account_tx across the ranges and the live nodes, paged over the socket.
    let mut got = Vec::new();
    let mut marker: Option<Value> = None;
    for i in 0..6 {
        let mut q = json!({"id": 20 + i, "command": "account_tx", "account": ACC, "limit": 10});
        if let Some(m) = &marker {
            q["marker"] = m.clone();
        }
        let r = ws_ask(&mut ws, q).await;
        assert_eq!(r["status"], "success", "{r}");
        got.extend(hashes(&r["result"]));
        match r["result"].get("marker") {
            Some(m) => marker = Some(m.clone()),
            None => break,
        }
    }
    assert_eq!(got.len(), 30);
    // tx by hash: found in a range, over the socket.
    let hash = rows(ACC, 600..601, "B")[0].3.clone();
    let r = ws_ask(
        &mut ws,
        json!({"id": 40, "command": "tx", "transaction": hash}),
    )
    .await;
    assert_eq!(r["result"]["node"], "rangeB", "{r}");
    // ping is the router's.
    let r = ws_ask(&mut ws, json!({"id": 41, "command": "ping"})).await;
    assert_eq!(r["status"], "success");
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_closes_when_its_node_goes_away() {
    use futures_util::{SinkExt, StreamExt};
    let e = env(1, false).await;
    let mut ws = ws_connect(&e).await;
    ws_ask(
        &mut ws,
        json!({"id": 1, "command": "subscribe", "streams": ["ledger"]}),
    )
    .await;
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        json!({"id": 2, "command": "close_me"}).to_string().into(),
    ))
    .await
    .unwrap();
    // The subscription died with the node's connection: the client must be told by being closed.
    let end = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                None
                | Some(Err(_))
                | Some(Ok(tokio_tungstenite::tungstenite::Message::Close(_))) => return,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await;
    assert!(
        end.is_ok(),
        "the client socket stayed open after its upstream connection closed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_client_cannot_make_the_router_hold_unbounded_data() {
    use futures_util::SinkExt;
    let e = env(1, false).await;
    let mut ws = ws_connect(&e).await;
    // Many requests the router answers itself, and nobody reading: the router never queues more than
    // 64 at a time, and refuses the rest.
    for i in 0..400u64 {
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            json!({"id": 1000 + i, "command": "account_tx", "account": ACC, "limit": 400})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    }
    // The router still answers a new connection promptly.
    let mut ws2 = ws_connect(&e).await;
    let r = ws_ask(&mut ws2, json!({"id": 1, "command": "ping"})).await;
    assert_eq!(r["status"], "success");
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_methods_never_reach_a_node() {
    let e = env(1, false).await;
    let admin = [
        "stop",
        "log_level",
        "get_counts",
        "peers",
        "ledger_accept",
        "can_delete",
        "connect",
        "validation_create",
        "wallet_propose",
        "logrotate",
        "print",
        "sign",
        "sign_for",
        "channel_authorize",
        "ledger_request",
        "fetch_info",
        "validators",
    ];
    for m in admin {
        let r = call(&e, m, json!({"secret": "sXXXX"})).await;
        assert_eq!(r["error"], "noPermission", "{m}: {r}");
    }
    // Over WebSocket too, in the flat error form.
    let mut ws = ws_connect(&e).await;
    for (i, m) in admin.iter().enumerate() {
        let r = ws_ask(&mut ws, json!({"id": 100 + i, "command": m})).await;
        assert_eq!(
            (r["status"].as_str(), r["error"].as_str()),
            (Some("error"), Some("noPermission")),
            "{m}: {r}"
        );
    }
    for node in e.live.iter().chain([&e.a, &e.b]) {
        for m in admin {
            assert_eq!(node.count(m), 0, "{} was sent {m}", node.name);
        }
    }
    // A public method with the same kind of argument still goes through.
    call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 100}),
    )
    .await;
    assert_eq!(e.a.count("account_info"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn live_nodes_with_different_history_each_serve_what_they_hold() {
    let e = env_uneven_live().await;
    let s = e.app.router.status();
    // The live window starts where any live node's history starts, not where all of them have it.
    assert_eq!(s["live_first"], 1000, "{s}");
    assert_eq!(s["live_all_from"], 1500, "{s}");
    // A ledger only live0 holds: always live0, never live1 (round robin would alternate).
    for _ in 0..6 {
        let r = call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_index": 1200}),
        )
        .await;
        assert_eq!(r["node"], "live0", "{r}");
    }
    assert!(
        e.live[1].calls_of("account_info").is_empty(),
        "live1 lacks 1200: never asked"
    );
    // A ledger both hold: either may answer.
    let mut seen = std::collections::HashSet::new();
    for i in 0..6 {
        let r = call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_index": 1600 + i}),
        )
        .await;
        seen.insert(r["node"].as_str().unwrap().to_string());
    }
    assert_eq!(seen.len(), 2, "{seen:?}");
    // account_tx across the live window: every row, in order, and live1 only asked about its own part.
    let mut all = Vec::new();
    let mut marker: Option<Value> = None;
    for _ in 0..10 {
        let mut p = json!({"account": ACC, "limit": 10, "ledger_index_min": 1000});
        if let Some(m) = &marker {
            p["marker"] = m.clone();
        }
        let r = call(&e, "account_tx", p).await;
        assert_eq!(r["status"], "success", "{r}");
        all.extend(hashes(&r));
        match r.get("marker") {
            Some(m) => marker = Some(m.clone()),
            None => break,
        }
    }
    let ledgers: Vec<u64> = all
        .iter()
        .map(|h| u64::from_str_radix(h, 16).unwrap() >> 8)
        .collect();
    assert_eq!(
        ledgers.len(),
        16,
        "10 rows both hold, 6 only live0 holds: {ledgers:?}"
    );
    let mut sorted = ledgers.clone();
    sorted.sort_by(|a, b| b.cmp(a));
    sorted.dedup();
    assert_eq!(ledgers, sorted);
    for p in e.live[1].calls_of("account_tx") {
        assert!(
            p["ledger_index_min"].as_u64().unwrap() >= 1500,
            "live1 asked outside its history: {p}"
        );
    }
    // A transaction and a ledger hash only live0 holds are found, whichever live node is asked first.
    let tx = rows(ACC, 1203..1204, "X")[0].3.clone();
    for _ in 0..4 {
        let r = call(
            &e,
            "tx",
            json!({"transaction": tx, "binary": false, "x": rand_tag()}),
        )
        .await;
        assert_eq!(r["node"], "live0", "{r}");
    }
    for _ in 0..4 {
        let r = call(
            &e,
            "account_info",
            json!({"account": ACC, "ledger_hash": "44".repeat(32), "x": rand_tag()}),
        )
        .await;
        assert_eq!(r["node"], "live0", "{r}");
    }
    // Over WebSocket a client pinned to either live node gets the ledger only live0 holds.
    for _ in 0..4 {
        let mut ws = ws_connect(&e).await;
        let r = ws_ask(
            &mut ws,
            json!({"id": 7, "command": "account_info", "account": ACC, "ledger_index": 1201}),
        )
        .await;
        assert_eq!(r["result"]["node"], "live0", "{r}");
    }
}

/// A value that makes each request distinct, so no answer comes from the cache.
fn rand_tag() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    N.fetch_add(1, Ordering::Relaxed)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_node_whose_complete_ledgers_trails_its_validated_ledger_still_serves_the_newest() {
    // xrpld's complete_ledgers can lag its validated ledger by a ledger or two.
    let live = spawn_mock(MockSpec {
        name: "live0",
        complete: vec![(1000, 1998)],
        validated: 2000,
        rows: rows(ACC, 1995..2001, "T"),
        hashes: vec![],
    })
    .await;
    let toml = format!(
        "listen = \"127.0.0.1:0\"\n[live]\nnodes = [\"{}\"]\n[upstream]\npoll_ms = 600000\n",
        live.url
    );
    let cfg: Config = toml::from_str(&toml).unwrap();
    let app = App::new(&cfg);
    app.start_pollers().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = build(app.clone()).into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move { axum::serve(listener, serve).await.unwrap() });
    let url = format!("http://{addr}");
    let post = |m: &'static str, p: Value| {
        let url = url.clone();
        async move {
            let r: Value = reqwest::Client::new()
                .post(&url)
                .json(&json!({"method": m, "params": [p]}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            r["result"].clone()
        }
    };
    let r = post("account_tx", json!({"account": ACC, "limit": 10})).await;
    assert_eq!(r["status"], "success", "{r}");
    assert_eq!(hashes(&r).len(), 6, "{r}");
    // The newest validated ledger goes to the node (the fake node itself only answers what its
    // complete_ledgers lists), not "no node available".
    let r = post(
        "account_info",
        json!({"account": ACC, "ledger_index": 2000}),
    )
    .await;
    assert_ne!(r["error"], "noNetwork", "{r}");
    assert_eq!(live.count("account_info"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn reload_switches_the_nodes_without_dropping_clients() {
    let e = env(1, false).await;
    // A third range node that holds what range A holds (the same transactions).
    let c = spawn_mock(MockSpec {
        name: "rangeC",
        complete: vec![(1, 499)],
        validated: 499,
        rows: rows(ACC, 100..110, "A"),
        hashes: vec![],
    })
    .await;
    let tx = rows(ACC, 104..105, "A")[0].3.clone();
    let r = call(&e, "tx", json!({"transaction": tx})).await;
    assert_eq!(r["node"], "rangeA", "{r}");
    let mut ws = ws_connect(&e).await;
    let r = ws_ask(
        &mut ws,
        json!({"id": 1, "command": "account_info", "account": ACC, "ledger_index": 100}),
    )
    .await;
    assert_eq!(r["result"]["node"], "rangeA", "{r}");
    let live_requests = e.app.router.status()["live"][0]["requests"]
        .as_u64()
        .unwrap();

    // Range A is replaced by range C, and the order of the groups changes.
    let toml = format!(
        "listen = \"127.0.0.1:0\"\n[live]\nnodes = [\"{}\"]\n[[range]]\nnodes = [\"{}\"]\n[[range]]\nnodes = [\"{}\"]\n[upstream]\npoll_ms = 600000\n",
        e.live[0].url, e.b.url, c.url
    );
    let cfg: Config = toml::from_str(&toml).unwrap();
    let msg = e.app.reload(&cfg).await.unwrap();
    assert!(msg.contains("1 nodes added, 1 removed"), "{msg}");
    let s = e.app.router.status();
    assert_eq!(s["config_generation"], 1, "{s}");
    assert_eq!(
        s["ranges"][1]["holds"],
        json!([[1, 499]]),
        "the new node was polled before use: {s}"
    );
    assert_eq!(s["gaps"], json!([]), "{s}");
    // A node that stayed keeps its counters.
    assert!(
        s["live"][0]["requests"].as_u64().unwrap() >= live_requests,
        "{s}"
    );

    // Requests follow the new nodes; range A is no longer asked.
    let a_before = e.a.count("account_info") + e.a.count("tx");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 101}),
    )
    .await;
    assert_eq!(r["node"], "rangeC", "{r}");
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": 700}),
    )
    .await;
    assert_eq!(r["node"], "rangeB", "{r}");
    // Where a transaction was found belongs to the old group numbers: it is looked up again.
    let r = call(&e, "tx", json!({"transaction": tx, "binary": false})).await;
    assert_eq!(r["node"], "rangeC", "{r}");
    assert_eq!(e.a.count("account_info") + e.a.count("tx"), a_before);

    // The WebSocket client connected before the reload is still served.
    let r = ws_ask(
        &mut ws,
        json!({"id": 2, "command": "account_info", "account": ACC, "ledger_index": 102}),
    )
    .await;
    assert_eq!(r["result"]["node"], "rangeC", "{r}");

    // A configuration that does not validate is refused, and the running one stays.
    let bad: Config = toml::from_str("[live]\nnodes = []\n").unwrap();
    assert!(e.app.reload(&bad).await.is_err());
    assert_eq!(e.app.router.status()["config_generation"], 1);
}

#[tokio::test]
async fn validated_does_not_go_back_when_a_node_returns_behind() {
    use std::sync::atomic::Ordering;
    let e = env_uneven_live().await;
    assert_eq!(e.app.router.validated(), Some(2000));
    let live = e.app.router.topo().live.nodes.clone();
    // One node comes back behind: the others still have 2000, so it stays 2000.
    live[1].validated.store(1990, Ordering::Relaxed);
    assert_eq!(e.app.router.validated(), Some(2000));
    // A request for the validated ledger goes to the node that has it, not the one behind.
    let r = call(
        &e,
        "account_info",
        json!({"account": ACC, "ledger_index": "validated"}),
    )
    .await;
    assert_eq!(r["node"], "live0", "{r}");
    // Every healthy node is behind the old value (all restarted): it starts from what they have.
    // (the pollers put the real values back every second, so set both just before asking)
    live[0].validated.store(1995, Ordering::Relaxed);
    live[1].validated.store(1990, Ordering::Relaxed);
    assert_eq!(e.app.router.validated(), Some(1990));
    live[0].validated.store(2001, Ordering::Relaxed);
    live[1].validated.store(2001, Ordering::Relaxed);
    assert_eq!(e.app.router.validated(), Some(2001));
}
