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

async fn env_with(nodes_live: usize, nft: bool, live_first: Option<u32>) -> Env {
    let mut live = Vec::new();
    for i in 0..nodes_live {
        live.push(
            spawn_mock(MockSpec {
                name: if i == 0 { "live0" } else { "live1" },
                complete: vec![(1000, 2000)],
                validated: 2000,
                rows: rows(ACC, 1500..1510, "L"),
                hashes: vec![("11".repeat(32), 1800)],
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
[live]
nodes = [{}]
{}
[[range]]
first = 1
last = 499
nodes = ["{}"]
[[range]]
first = 500
last = 1099
nodes = ["{}"]
{}
[upstream]
poll_ms = 600000
"#,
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
async fn guards_and_limits() {
    let e = env(1, true).await;
    let r = call(&e, "submit", json!({"tx_json": {}, "secret": "sXXXX"})).await;
    assert_eq!(r["error"], "noPermission");
    let r = call(&e, "submit", json!({})).await;
    assert_eq!(r["error"], "invalidParams");
    let r = call(&e, "submit", json!({"tx_blob": "1200"})).await;
    assert_eq!(r["status"], "success");
    let r = call(&e, "ledger", json!({"ledger_index": 100, "full": true})).await;
    assert_eq!(r["error"], "noPermission");
    let r = call(&e, "stop", json!({})).await;
    assert_eq!(r["error"], "unknownCmd");
    let r = call(
        &e,
        "account_lines",
        json!({"account": ACC, "ledger_index": 100, "limit": 99999}),
    )
    .await;
    assert_eq!(r["limit"], 400, "{r}");
    let r = call(
        &e,
        "account_lines",
        json!({"account": ACC, "ledger_index": 101, "limit": 1}),
    )
    .await;
    assert_eq!(r["limit"], 10);
    let r = call(
        &e,
        "account_lines",
        json!({"account": ACC, "ledger_index": 102, "limit": "x"}),
    )
    .await;
    assert_eq!(r["error"], "invalidParams");
    let r = call(
        &e,
        "account_lines",
        json!({"account": ACC, "ledger_index": 103, "limit": 0}),
    )
    .await;
    assert_eq!(r["error"], "invalidParams");
    let r = call(&e, "nft_info", json!({"nft_id": "00"})).await;
    assert_eq!(r["node"], "nft");
    let e2 = env(1, false).await;
    let r = call(&e2, "nft_info", json!({"nft_id": "00"})).await;
    assert_eq!(r["error"], "notImpl");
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
async fn websocket_fans_out_streams_and_routes_commands() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};
    let e = env(1, false).await;
    let ws_url = e.url.replace("http://", "ws://");
    let mut clients = Vec::new();
    for i in 0..2 {
        let (mut ws, _) = connect_async(&ws_url).await.unwrap();
        ws.send(Message::Text(
            json!({"id": i, "command": "subscribe", "streams": ["ledger"]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
        let first = loop {
            let m = ws.next().await.unwrap().unwrap();
            let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
            if v["type"] == "response" {
                break v;
            }
        };
        assert_eq!(first["status"], "success", "{first}");
        assert_eq!(first["id"], i);
        assert!(
            first["result"]["ledger_index"].as_u64().unwrap() >= 2000,
            "{first}"
        );
        clients.push(ws);
    }
    for ws in clients.iter_mut() {
        let mut seen = 0;
        while seen < 3 {
            let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
            if v["type"] == "ledgerClosed" {
                seen += 1;
            }
        }
    }
    let subs = e.live[0]
        .st
        .ws_subs
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, v)| v["streams"] == json!(["ledger"]))
        .count();
    assert_eq!(subs, 1, "two clients, one upstream subscription");

    // A command on the same socket is routed like HTTP.
    let ws = &mut clients[0];
    ws.send(Message::Text(
        json!({"id": 77, "command": "account_info", "account": ACC, "ledger_index": 100})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let reply = loop {
        let m = ws.next().await.unwrap().unwrap();
        let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
        if v["id"] == 77 {
            break v;
        }
    };
    assert_eq!(reply["status"], "success");
    assert_eq!(reply["type"], "response");
    assert_eq!(reply["result"]["node"], "rangeA", "{reply}");
    assert!(reply["result"].get("status").is_none());
    ws.send(Message::Text(
        json!({"id": 78, "command": "account_info", "account": ACC, "ledger_index": 5000000})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    // account subscriptions go through a private upstream connection
    ws.send(Message::Text(
        json!({"id": 79, "command": "subscribe", "accounts": [ACC]})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let mut got79 = false;
    for _ in 0..200 {
        let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
        if v["id"] == 79 {
            assert_eq!(v["status"], "success", "{v}");
            got79 = true;
            break;
        }
    }
    assert!(got79);
    let acct_subs = e.live[0]
        .st
        .ws_subs
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, v)| v.get("accounts").is_some())
        .count();
    assert_eq!(acct_subs, 1);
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
async fn websocket_simultaneous_subscribes_all_get_ledger_info() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};
    let e = env(1, false).await;
    let ws_url = e.url.replace("http://", "ws://");
    let mut clients = Vec::new();
    for _ in 0..4 {
        clients.push(connect_async(&ws_url).await.unwrap().0);
    }
    // All subscribe before any answer arrives.
    for (i, ws) in clients.iter_mut().enumerate() {
        ws.send(Message::Text(
            json!({"id": i, "command": "subscribe", "streams": ["ledger"]})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    }
    for ws in clients.iter_mut() {
        let r = loop {
            let m = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let v: Value = serde_json::from_str(m.to_text().unwrap()).unwrap();
            if v["type"] == "response" {
                break v;
            }
        };
        assert_eq!(r["status"], "success", "{r}");
        assert!(
            r["result"]["ledger_index"].as_u64().unwrap_or(0) >= 2000,
            "{r}"
        );
    }
    let subs = e.live[0]
        .st
        .ws_subs
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, v)| v["streams"] == json!(["ledger"]))
        .count();
    assert_eq!(subs, 1, "four clients, one upstream subscription");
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
