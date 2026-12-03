//! A small fake xrpld: enough of the API, with xrpld's `account_tx` paging rules, to test the router.
#![allow(dead_code)]

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::Response;
use axum::routing::get;
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub struct Mock {
    pub name: String,
    pub url: String,
    pub st: Arc<St>,
}

pub struct St {
    pub name: String,
    pub complete: Vec<(u32, u32)>,
    pub validated: u32,
    /// (account, ledger, txn index, tx hash)
    pub rows: Vec<(String, u32, u32, String)>,
    /// ledger hash -> ledger
    pub hashes: HashMap<String, u32>,
    pub busy: AtomicBool,
    pub calls: Mutex<Vec<(String, Value)>>,
    pub ws_subs: Mutex<Vec<(u32, Value)>>,
    pub ws_conns: AtomicU32,
    /// `X-Forwarded-For` of every HTTP request and WebSocket handshake.
    pub fwd: Mutex<Vec<String>>,
    pub fwd_ws: Mutex<Vec<String>>,
    pub tip: AtomicU32,
}

impl Mock {
    pub fn calls_of(&self, method: &str) -> Vec<Value> {
        self.st
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m == method)
            .map(|(_, p)| p.clone())
            .collect()
    }
    pub fn count(&self, method: &str) -> usize {
        self.calls_of(method).len()
    }
    pub fn set_busy(&self, b: bool) {
        self.st.busy.store(b, Ordering::SeqCst);
    }
}

pub struct MockSpec {
    pub name: &'static str,
    pub complete: Vec<(u32, u32)>,
    pub validated: u32,
    pub rows: Vec<(&'static str, u32, u32, String)>,
    pub hashes: Vec<(String, u32)>,
}

pub async fn spawn_mock(spec: MockSpec) -> Mock {
    let st = Arc::new(St {
        name: spec.name.to_string(),
        complete: spec.complete,
        validated: spec.validated,
        rows: spec
            .rows
            .into_iter()
            .map(|(a, l, s, h)| (a.to_string(), l, s, h))
            .collect(),
        hashes: spec.hashes.into_iter().collect(),
        busy: AtomicBool::new(false),
        calls: Mutex::new(Vec::new()),
        ws_subs: Mutex::new(Vec::new()),
        ws_conns: AtomicU32::new(0),
        fwd: Mutex::new(Vec::new()),
        fwd_ws: Mutex::new(Vec::new()),
        tip: AtomicU32::new(spec.validated),
    });
    let app = axum::Router::new()
        .route("/", get(ws_upgrade).post(rpc))
        .with_state(st.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    Mock {
        name: spec.name.to_string(),
        url: format!("http://{addr}"),
        st,
    }
}

fn has(st: &St, seq: u32) -> bool {
    st.complete.iter().any(|(a, b)| *a <= seq && seq <= *b)
}

fn err(name: &str, code: u32, msg: &str) -> Value {
    json!({ "error": name, "error_code": code, "error_message": msg, "status": "error" })
}

async fn rpc(
    State(st): State<Arc<St>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    if let Some(x) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        st.fwd.lock().unwrap().push(x.to_string());
    }
    let method = body["method"].as_str().unwrap_or("").to_string();
    let p = body["params"][0].clone();
    // Like xrpld, refuse an administrator's command with a bare 403.
    if method == "forbidden_probe" {
        st.calls.lock().unwrap().push((method, p));
        return (axum::http::StatusCode::FORBIDDEN, "Forbidden").into_response();
    }
    // Like xrpld, refuse a client over its load limit with a bare 503.
    if method == "overload_probe" {
        st.calls.lock().unwrap().push((method, p));
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "Server is overloaded",
        )
            .into_response();
    }
    Json(json!({ "result": call(&st, &method, &p) })).into_response()
}

/// The answer to one request, shared by HTTP and WebSocket.
fn call(st: &St, method: &str, p: &Value) -> Value {
    st.calls
        .lock()
        .unwrap()
        .push((method.to_string(), p.clone()));
    if st.busy.load(Ordering::SeqCst) && method != "server_info" {
        return err("tooBusy", 9, "The server is too busy to help you now.");
    }
    match method {
        "server_info" => {
            let c: Vec<String> = st
                .complete
                .iter()
                .map(|(a, b)| format!("{a}-{b}"))
                .collect();
            json!({ "info": { "complete_ledgers": c.join(","), "server_state": "full",
                              "validated_ledger": { "seq": st.validated } }, "status": "success" })
        }
        "ping" | "fee" | "ledger_current" | "ledger_closed" | "server_state" => {
            json!({ "node": st.name, "status": "success" })
        }
        "submit" => json!({ "engine_result": "tesSUCCESS", "node": st.name, "status": "success" }),
        "nft_info" => json!({ "node": st.name, "status": "success" }),
        "account_info" | "account_lines" => {
            let seq = match &p["ledger_index"] {
                Value::Number(n) => n.as_u64().map(|v| v as u32),
                Value::String(s) if s == "validated" => Some(st.validated),
                Value::String(s) if s == "current" => Some(st.validated + 1),
                Value::String(s) if s.bytes().all(|b| b.is_ascii_digit()) => s.parse().ok(),
                Value::Null => Some(st.validated + 1),
                _ => None,
            };
            match seq {
                Some(s) if has(st, s) || s > st.validated => json!({
                    "node": st.name, "ledger_index": s, "limit": p["limit"], "validated": s <= st.validated,
                    "status": "success" }),
                _ => err("lgrNotFound", 21, "ledgerNotFound"),
            }
        }
        "ledger" => {
            let seq = if let Some(h) = p["ledger_hash"].as_str() {
                st.hashes.get(&h.to_ascii_uppercase()).copied()
            } else {
                p["ledger_index"]
                    .as_u64()
                    .map(|v| v as u32)
                    .filter(|s| has(st, *s))
            };
            match seq {
                Some(s) => {
                    json!({ "node": st.name, "ledger_index": s, "validated": true, "status": "success" })
                }
                None => err("lgrNotFound", 21, "ledgerNotFound"),
            }
        }
        "tx" => {
            let h = p["transaction"].as_str().unwrap_or("").to_ascii_uppercase();
            match st.rows.iter().find(|r| r.3 == h) {
                Some(r) => {
                    json!({ "node": st.name, "hash": h, "ledger_index": r.1, "validated": true, "status": "success" })
                }
                None => err("txnNotFound", 29, "Transaction not found."),
            }
        }
        "account_tx" => account_tx(st, p),
        _ => err("unknownCmd", 32, "Unknown method."),
    }
}

/// xrpld's paging: the marker is the first row not returned, and resuming needs an exact match.
fn account_tx(st: &St, p: &Value) -> Value {
    let acct = p["account"].as_str().unwrap_or("");
    let lo = p["ledger_index_min"].as_i64().unwrap_or(-1);
    let hi = p["ledger_index_max"].as_i64().unwrap_or(-1);
    let lo = if lo < 0 { 0 } else { lo as u32 };
    let hi = if hi < 0 { u32::MAX } else { hi as u32 };
    let forward = p["forward"].as_bool().unwrap_or(false);
    let limit = p["limit"].as_u64().unwrap_or(200) as usize;
    let mut rows: Vec<&(String, u32, u32, String)> = st
        .rows
        .iter()
        .filter(|r| r.0 == acct && r.1 >= lo && r.1 <= hi)
        .collect();
    rows.sort_by_key(|r| (r.1, r.2));
    if !forward {
        rows.reverse();
    }
    let mut i = 0;
    if let Some(m) = p.get("marker").filter(|m| !m.is_null()) {
        let (ml, ms) = (
            m["ledger"].as_u64().unwrap_or(0) as u32,
            m["seq"].as_u64().unwrap_or(0) as u32,
        );
        match rows.iter().position(|r| r.1 == ml && r.2 == ms) {
            Some(pos) => i = pos,
            None => i = rows.len(),
        }
    }
    let page: Vec<Value> = rows[i..]
        .iter()
        .take(limit)
        .map(|r| {
            // Binary rows, as xrpld gives them: metadata as hex, under `meta_blob` from api v2 on.
            let blob = format!("201C{:08X}E5", r.2);
            match (p["binary"].as_bool() == Some(true), p["api_version"].as_u64() == Some(2)) {
                (true, true) => json!({ "ledger_index": r.1, "meta_blob": blob, "tx_blob": r.3, "validated": true }),
                (true, false) => json!({ "ledger_index": r.1, "meta": blob, "tx_blob": r.3, "validated": true }),
                _ => json!({ "ledger_index": r.1, "meta": { "TransactionIndex": r.2 },
                             "tx": { "hash": r.3, "ledger_index": r.1 }, "validated": true }),
            }
        })
        .collect();
    let mut out =
        json!({ "account": acct, "transactions": page, "node": st.name, "status": "success" });
    if let Some(next) = rows.get(i + limit) {
        out["marker"] = json!({ "ledger": next.1, "seq": next.2 });
    }
    out
}

async fn ws_upgrade(
    State(st): State<Arc<St>>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if let Some(x) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()) {
        st.fwd_ws.lock().unwrap().push(x.to_string());
    }
    ws.on_upgrade(move |s| ws_conn(st, s))
}

async fn ws_conn(st: Arc<St>, sock: WebSocket) {
    let conn = st.ws_conns.fetch_add(1, Ordering::SeqCst) + 1;
    let (mut sink, mut stream) = sock.split();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let wtask = tokio::spawn(async move {
        while let Some(t) = rx.recv().await {
            if sink.send(Message::Text(t.into())).await.is_err() {
                break;
            }
        }
    });
    let mut pusher: Option<tokio::task::JoinHandle<()>> = None;
    while let Some(Ok(Message::Text(t))) = stream.next().await {
        let v: Value = serde_json::from_str(t.as_str()).unwrap();
        if v["command"] == "subscribe" {
            st.ws_subs.lock().unwrap().push((conn, v.clone()));
            let streams: Vec<&str> = v["streams"]
                .as_array()
                .map(|a| a.iter().filter_map(|x| x.as_str()).collect())
                .unwrap_or_default();
            let result = if streams.contains(&"ledger") {
                json!({ "ledger_index": st.tip.load(Ordering::SeqCst), "ledger_hash": "AA", "fee_base": 10,
                        "ledger_time": 1, "reserve_base": 1, "reserve_inc": 1, "validated_ledgers": "1-9" })
            } else {
                json!({})
            };
            let _ = tx.send(
                json!({ "id": v["id"], "result": result, "status": "success", "type": "response" })
                    .to_string(),
            );
            if streams.contains(&"ledger") && pusher.is_none() {
                let (st2, tx2) = (st.clone(), tx.clone());
                pusher = Some(tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        let n = st2.tip.fetch_add(1, Ordering::SeqCst) + 1;
                        let m = json!({ "type": "ledgerClosed", "ledger_index": n, "ledger_hash": "BB", "fee_base": 10,
                                        "ledger_time": 2, "reserve_base": 1, "reserve_inc": 1 });
                        if tx2.send(m.to_string()).is_err() {
                            break;
                        }
                    }
                }));
            }
        } else if v["command"] == "close_me" {
            break;
        } else {
            // Any other command: answered like over HTTP, in the WebSocket reply format.
            let mut p = v.as_object().cloned().unwrap_or_default();
            p.remove("command");
            p.remove("id");
            let mut r = call(&st, v["command"].as_str().unwrap_or(""), &Value::Object(p));
            let reply = if r["status"] == "error" {
                let mut o = r.as_object().cloned().unwrap();
                o.insert("id".into(), v["id"].clone());
                o.insert("type".into(), json!("response"));
                Value::Object(o)
            } else {
                r.as_object_mut().unwrap().remove("status");
                json!({ "id": v["id"], "result": r, "status": "success", "type": "response" })
            };
            let _ = tx.send(reply.to_string());
        }
    }
    if let Some(p) = pusher {
        p.abort();
    }
    wtask.abort();
}
