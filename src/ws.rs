//! WebSocket: a transparent proxy. Each client gets one upstream connection to a live node, and
//! every message goes through untouched, except the few the router answers itself because a live
//! node cannot: requests for ledgers older than the live window, `account_tx`, `tx`, and the like.
//! Subscriptions, `submit`, `path_find` and every method xrpld adds later need no router code.

use crate::router::Router;
use crate::rpc;
use crate::server::{client_ip, App};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, State};
use axum::http::HeaderMap;
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Semaphore};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message as TMsg;

type Upstream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Connect to a live node for one client. The node sees the client's address in
/// `X-Forwarded-For` (it must list the router under `secure_gateway`), so its limits apply per
/// client.
/// Open the client's connection to a live node: every live node in turn, and up to three rounds with a
/// short pause, so a burst of new clients that briefly outruns a node's accept rate still connects.
async fn connect_live(router: &Router, ip: &str) -> Result<Upstream, String> {
    let mut last = "no live node".to_string();
    for round in 0..3u64 {
        if round > 0 {
            tokio::time::sleep(Duration::from_millis(500 * round)).await;
        }
        match connect_live_once(router, ip).await {
            Ok(u) => return Ok(u),
            Err(e) => last = e,
        }
    }
    Err(last)
}

async fn connect_live_once(router: &Router, ip: &str) -> Result<Upstream, String> {
    let mut tried = Vec::new();
    let mut last = "no live node".to_string();
    let t = router.topo();
    for _ in 0..t.live.nodes.len() {
        let Some((idx, node)) = t.live.pick(&tried, 0, None) else {
            break;
        };
        tried.push(idx);
        let mut req = match node.ws.as_str().into_client_request() {
            Ok(r) => r,
            Err(e) => {
                last = format!("{}: {e}", node.ws);
                continue;
            }
        };
        if let Ok(v) = ip.parse() {
            req.headers_mut().insert("X-Forwarded-For", v);
        }
        match tokio::time::timeout(
            Duration::from_secs(5),
            tokio_tungstenite::connect_async(req),
        )
        .await
        {
            Ok(Ok((ws, _))) => return Ok(ws),
            Ok(Err(e)) => last = format!("{}: {e}", node.ws),
            Err(_) => last = format!("{}: connect timed out", node.ws),
        }
    }
    Err(last)
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let ip = client_ip(&headers, &peer, app.trust_forwarded_for);
    ws.on_upgrade(move |sock| client(app, sock, ip))
}

fn text(v: &Value) -> Message {
    Message::Text(v.to_string().into())
}

/// An xrpld WebSocket reply: errors are flat, successes wrap `result`.
fn ws_reply(id: Option<&Value>, result: Value, request: &Value) -> Value {
    let mut out = Map::new();
    if rpc::is_error(&result) {
        if let Value::Object(m) = result {
            out.extend(m);
        }
        out.insert("request".into(), request.clone());
        out.insert("status".into(), json!("error"));
    } else {
        let mut r = result;
        if let Some(m) = r.as_object_mut() {
            m.remove("status");
        }
        out.insert("result".into(), r);
        out.insert("status".into(), json!("success"));
    }
    if let Some(id) = id {
        out.insert("id".into(), id.clone());
    }
    out.insert("type".into(), json!("response"));
    Value::Object(out)
}

async fn client(app: Arc<App>, sock: WebSocket, ip: String) {
    let (mut to_client, mut from_client) = sock.split();
    let upstream = match connect_live(&app.router, &ip).await {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!("no upstream for a WebSocket client: {e}");
            let err = rpc::error(
                "noNetwork",
                17,
                "No live node is available.",
                "",
                &Map::new(),
            );
            let _ = to_client
                .send(text(&ws_reply(None, err, &Value::Null)))
                .await;
            let _ = to_client.send(Message::Close(None)).await;
            return;
        }
    };
    let (mut to_node, mut from_node) = upstream.split();

    // Replies the router built itself; at most 64 requests per client are being answered at once.
    let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let inflight = Arc::new(Semaphore::new(64));

    loop {
        tokio::select! {
            msg = from_client.next() => {
                let raw = match msg {
                    Some(Ok(Message::Text(t))) => t.to_string(),
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => continue,
                };
                let parsed = serde_json::from_str::<Value>(&raw).ok();
                let call = parsed.as_ref().and_then(|req| {
                    let command = req.get("command").or_else(|| req.get("method")).and_then(Value::as_str)?.to_string();
                    let mut params: Map<String, Value> = req.as_object().cloned().unwrap_or_default();
                    for k in ["command", "method", "id"] {
                        params.remove(k);
                    }
                    app.router.intercepts(&command, &params).then_some((command, params))
                });
                match (call, parsed) {
                    (Some((command, params)), Some(req)) => {
                        let Ok(permit) = inflight.clone().try_acquire_owned() else {
                            let e = rpc::slow_down(&command, &params);
                            let _ = out.send(text(&ws_reply(req.get("id"), e, &req)));
                            continue;
                        };
                        let (app2, out2, ip2) = (app.clone(), out.clone(), ip.clone());
                        tokio::spawn(async move {
                            let result = app2.router.handle(&command, params, Some(&ip2)).await.into_value();
                            let _ = out2.send(text(&ws_reply(req.get("id"), result, &req)));
                            drop(permit);
                        });
                    }
                    // Not the router's: the node answers it, malformed JSON included.
                    _ => {
                        if to_node.send(TMsg::Text(raw.into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
            msg = from_node.next() => match msg {
                Some(Ok(TMsg::Text(t))) => {
                    if to_client.send(Message::Text(t.as_str().into())).await.is_err() {
                        break;
                    }
                }
                // The node is gone, and with it the client's subscriptions: closing lets the client
                // reconnect (to another node) and subscribe again.
                Some(Ok(TMsg::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {}
            },
            Some(m) = out_rx.recv() => {
                if to_client.send(m).await.is_err() {
                    break;
                }
            }
        }
    }
    let _ = to_client.send(Message::Close(None)).await;
    let _ = to_node.close().await;
}
