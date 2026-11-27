//! WebSocket: ordinary commands are routed like HTTP ones. `subscribe` to the shared streams is
//! served from one upstream subscription per stream and copied to every client. Subscriptions that
//! are about one client (`accounts`, `books`) get a private upstream connection.

use crate::router::Router;
use crate::rpc;
use crate::server::{client_ip, App};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, State};
use axum::http::HeaderMap;
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, Semaphore};
use tokio_tungstenite::tungstenite::Message as TMsg;

/// Streams every client can share.
const STREAMS: &[&str] = &[
    "ledger",
    "transactions",
    "server",
    "validations",
    "manifests",
    "consensus",
];

fn stream_of_type(t: &str) -> Option<&'static str> {
    Some(match t {
        "ledgerClosed" => "ledger",
        "transaction" => "transactions",
        "serverStatus" => "server",
        "validationReceived" => "validations",
        "manifestReceived" => "manifests",
        "consensusPhase" => "consensus",
        _ => return None,
    })
}

type Upstream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect_live(router: &Router) -> Result<Upstream, String> {
    let mut tried = Vec::new();
    let mut last = "no live node".to_string();
    for _ in 0..router.live.nodes.len() {
        let Some((idx, node)) = router.live.pick(&tried, 0) else {
            break;
        };
        tried.push(idx);
        match tokio::time::timeout(
            Duration::from_secs(5),
            tokio_tungstenite::connect_async(&node.ws),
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

pub struct HubMsg {
    pub stream: &'static str,
    pub text: String,
}

enum HubCmd {
    Sub {
        stream: &'static str,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Unsub {
        stream: &'static str,
    },
}

/// One upstream subscription per stream, shared by all clients.
pub struct Hub {
    cmd: mpsc::UnboundedSender<HubCmd>,
    pub tx: broadcast::Sender<Arc<HubMsg>>,
}

impl Hub {
    pub fn start(router: Arc<Router>) -> Arc<Hub> {
        let (cmd, cmd_rx) = mpsc::unbounded_channel();
        let (tx, _) = broadcast::channel(4096);
        tokio::spawn(hub_task(router, cmd_rx, tx.clone()));
        Arc::new(Hub { cmd, tx })
    }

    pub async fn subscribe(&self, stream: &'static str) -> Result<Value, String> {
        let (reply, rx) = oneshot::channel();
        self.cmd
            .send(HubCmd::Sub { stream, reply })
            .map_err(|_| "hub stopped".to_string())?;
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err("hub stopped".into()),
            Err(_) => Err("upstream did not answer".into()),
        }
    }

    pub fn unsubscribe(&self, stream: &'static str) {
        let _ = self.cmd.send(HubCmd::Unsub { stream });
    }
}

async fn send_cmd(ws: &mut Upstream, command: &str, stream: &str) -> bool {
    let m = json!({ "id": format!("hub:{stream}"), "command": command, "streams": [stream] });
    ws.send(TMsg::Text(m.to_string().into())).await.is_ok()
}

async fn next_msg(
    conn: &mut Option<Upstream>,
) -> Option<Result<TMsg, tokio_tungstenite::tungstenite::Error>> {
    match conn {
        Some(c) => c.next().await,
        None => std::future::pending().await,
    }
}

async fn hub_task(
    router: Arc<Router>,
    mut cmd_rx: mpsc::UnboundedReceiver<HubCmd>,
    tx: broadcast::Sender<Arc<HubMsg>>,
) {
    let mut conn: Option<Upstream> = None;
    let mut refs: HashMap<&'static str, usize> = HashMap::new();
    // Clients waiting for the upstream's answer to a stream's first subscribe.
    type Waiters = HashMap<&'static str, Vec<oneshot::Sender<Result<Value, String>>>>;
    let mut waiting: Waiters = HashMap::new();
    let mut ledger_info = Map::new();

    // Everyone waiting for the upstream gets the error, and their count is released.
    fn fail(waiting: &mut Waiters, refs: &mut HashMap<&'static str, usize>, why: &str) {
        for (s, ws) in waiting.drain() {
            for w in ws {
                if let Some(c) = refs.get_mut(s) {
                    *c = c.saturating_sub(1);
                }
                let _ = w.send(Err(why.to_string()));
            }
        }
    }

    loop {
        let demand = refs.values().any(|c| *c > 0);
        if conn.is_none() && demand {
            match connect_live(&router).await {
                Ok(mut ws) => {
                    tracing::info!("stream hub connected");
                    let mut ok = true;
                    for (s, c) in refs.iter() {
                        if *c > 0 {
                            ok &= send_cmd(&mut ws, "subscribe", s).await;
                        }
                    }
                    if ok {
                        conn = Some(ws);
                    } else {
                        fail(&mut waiting, &mut refs, "upstream closed");
                    }
                }
                Err(e) => {
                    tracing::warn!("stream hub cannot connect: {e}");
                    fail(&mut waiting, &mut refs, &e);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        if conn.is_some() && !demand {
            conn = None;
        }
        tokio::select! {
            cmd = cmd_rx.recv() => match cmd {
                None => return,
                Some(HubCmd::Sub { stream, reply }) => {
                    let c = refs.entry(stream).or_insert(0);
                    *c += 1;
                    if let Some(ws) = waiting.get_mut(stream) {
                        // The upstream has not answered the first subscribe yet: wait with it.
                        ws.push(reply);
                    } else if *c == 1 {
                        waiting.insert(stream, vec![reply]);
                        if let Some(ws) = conn.as_mut() {
                            if !send_cmd(ws, "subscribe", stream).await {
                                conn = None;
                                fail(&mut waiting, &mut refs, "upstream closed");
                            }
                        }
                    } else {
                        let r = if stream == "ledger" { Value::Object(ledger_info.clone()) } else { json!({}) };
                        let _ = reply.send(Ok(r));
                    }
                }
                Some(HubCmd::Unsub { stream }) => {
                    if let Some(c) = refs.get_mut(stream) {
                        *c = c.saturating_sub(1);
                        if *c == 0 {
                            if let Some(ws) = conn.as_mut() {
                                let _ = send_cmd(ws, "unsubscribe", stream).await;
                            }
                        }
                    }
                }
            },
            msg = next_msg(&mut conn) => match msg {
                Some(Ok(TMsg::Text(t))) => {
                    let Ok(v) = serde_json::from_str::<Value>(t.as_str()) else { continue };
                    if let Some(id) = v.get("id").and_then(Value::as_str) {
                        if let Some(stream) = id.strip_prefix("hub:") {
                            if let Some(s) = STREAMS.iter().find(|s| **s == stream) {
                                if let Some(ws) = waiting.remove(s) {
                                    if v.get("status").and_then(Value::as_str) == Some("error") {
                                        let why = v["error_message"].as_str().unwrap_or("subscribe failed").to_string();
                                        for w in ws {
                                            if let Some(c) = refs.get_mut(s) { *c = c.saturating_sub(1); }
                                            let _ = w.send(Err(why.clone()));
                                        }
                                    } else {
                                        if *s == "ledger" {
                                            if let Some(r) = v.get("result").and_then(Value::as_object) {
                                                for (k, x) in r { ledger_info.insert(k.clone(), x.clone()); }
                                            }
                                        }
                                        let r = if *s == "ledger" { Value::Object(ledger_info.clone()) } else { json!({}) };
                                        for w in ws {
                                            let _ = w.send(Ok(r.clone()));
                                        }
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    let Some(stream) = v.get("type").and_then(Value::as_str).and_then(stream_of_type) else { continue };
                    if stream == "ledger" {
                        for k in ["fee_base", "ledger_hash", "ledger_index", "ledger_time", "reserve_base", "reserve_inc", "validated_ledgers"] {
                            if let Some(x) = v.get(k) { ledger_info.insert(k.into(), x.clone()); }
                        }
                    }
                    let _ = tx.send(Arc::new(HubMsg { stream, text: t.as_str().to_string() }));
                }
                Some(Ok(TMsg::Close(_))) | Some(Err(_)) | None => {
                    tracing::warn!("stream hub lost its upstream");
                    conn = None;
                    fail(&mut waiting, &mut refs, "upstream closed");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Some(Ok(_)) => {}
            },
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Clients

struct ProxyCmd {
    text: String,
    id: String,
    reply: oneshot::Sender<Value>,
}

/// A private upstream connection for one client's `accounts` and `books` subscriptions.
struct Proxy {
    tx: mpsc::UnboundedSender<ProxyCmd>,
}

async fn start_proxy(
    router: &Router,
    out: mpsc::UnboundedSender<Message>,
) -> Result<Proxy, String> {
    let mut ws = connect_live(router).await?;
    let (tx, mut rx) = mpsc::unbounded_channel::<ProxyCmd>();
    tokio::spawn(async move {
        let mut pending: HashMap<String, oneshot::Sender<Value>> = HashMap::new();
        loop {
            tokio::select! {
                cmd = rx.recv() => match cmd {
                    None => break,
                    Some(c) => {
                        if ws.send(TMsg::Text(c.text.into())).await.is_err() { break; }
                        pending.insert(c.id, c.reply);
                    }
                },
                msg = ws.next() => match msg {
                    Some(Ok(TMsg::Text(t))) => {
                        let id = serde_json::from_str::<Value>(t.as_str()).ok()
                            .and_then(|v| v.get("id").and_then(Value::as_str).map(str::to_string));
                        match id.as_deref().and_then(|i| pending.remove(i)) {
                            Some(w) => { if let Ok(v) = serde_json::from_str::<Value>(t.as_str()) { let _ = w.send(v); } }
                            None => { if out.send(Message::Text(t.as_str().to_string().into())).is_err() { break; } }
                        }
                    }
                    Some(Ok(TMsg::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                },
            }
        }
        // The client lost its subscriptions: closing lets it reconnect and subscribe again.
        let _ = out.send(Message::Close(None));
    });
    Ok(Proxy { tx })
}

pub async fn ws_handler(
    ws: WebSocketUpgrade,
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    let ip = client_ip(&headers, &peer);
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
    let (mut sink, mut stream) = sock.split();
    let (out, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let writer = tokio::spawn(async move {
        while let Some(m) = out_rx.recv().await {
            let close = matches!(m, Message::Close(_));
            if sink.send(m).await.is_err() || close {
                break;
            }
        }
    });

    let subs: Arc<Mutex<HashSet<&'static str>>> = Arc::new(Mutex::new(HashSet::new()));
    let mut hub_rx = app.hub.tx.subscribe();
    let forwarder = {
        let (subs, out) = (subs.clone(), out.clone());
        tokio::spawn(async move {
            loop {
                match hub_rx.recv().await {
                    Ok(m) => {
                        if subs.lock().unwrap().contains(m.stream)
                            && out.send(Message::Text(m.text.clone().into())).is_err()
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(_) => break,
                }
            }
        })
    };

    let inflight = Arc::new(Semaphore::new(64));
    let mut proxy: Option<Proxy> = None;
    let mut counter = 0u64;

    while let Some(Ok(msg)) = stream.next().await {
        let raw = match msg {
            Message::Text(t) => t.to_string(),
            Message::Close(_) => break,
            _ => continue,
        };
        let Ok(req) = serde_json::from_str::<Value>(&raw) else {
            let e = rpc::error("badSyntax", 1, "Syntax error.", "", &Map::new());
            let _ = out.send(text(&ws_reply(None, e, &Value::Null)));
            continue;
        };
        let id = req.get("id").cloned();
        let command = req
            .get("command")
            .or_else(|| req.get("method"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut params: Map<String, Value> = req.as_object().cloned().unwrap_or_default();
        for k in ["command", "method", "id"] {
            params.remove(k);
        }

        if command == "subscribe" || command == "unsubscribe" {
            counter += 1;
            let result =
                subscription(&app, &out, &subs, &mut proxy, &command, &params, counter).await;
            let _ = out.send(text(&ws_reply(id.as_ref(), result, &req)));
            continue;
        }

        let Ok(permit) = inflight.clone().try_acquire_owned() else {
            let e = rpc::error(
                "slowDown",
                10,
                "You are placing too much load on the server.",
                &command,
                &params,
            );
            let _ = out.send(text(&ws_reply(id.as_ref(), e, &req)));
            continue;
        };
        let (app2, out2, ip2) = (app.clone(), out.clone(), ip.clone());
        tokio::spawn(async move {
            let result = app2.router.handle(&command, params, Some(&ip2)).await;
            let _ = out2.send(text(&ws_reply(id.as_ref(), result, &req)));
            drop(permit);
        });
    }

    forwarder.abort();
    for s in subs.lock().unwrap().drain() {
        app.hub.unsubscribe(s);
    }
    drop(proxy);
    writer.abort();
}

/// `subscribe` and `unsubscribe`: shared streams through the hub, the rest through a private
/// upstream connection. Returns the `result` (or an error) to send back.
async fn subscription(
    app: &App,
    out: &mpsc::UnboundedSender<Message>,
    subs: &Arc<Mutex<HashSet<&'static str>>>,
    proxy: &mut Option<Proxy>,
    command: &str,
    params: &Map<String, Value>,
    counter: u64,
) -> Value {
    let subscribe = command == "subscribe";
    let mut result = Map::new();
    let streams: Vec<String> = params
        .get("streams")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|s| s.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();

    for s in &streams {
        let Some(st) = STREAMS.iter().find(|x| **x == s.as_str()).copied() else {
            return rpc::error(
                "noPermission",
                6,
                &format!("Stream '{s}' is not available through the router."),
                command,
                params,
            );
        };
        if subscribe {
            if subs.lock().unwrap().contains(st) {
                continue;
            }
            match app.hub.subscribe(st).await {
                Ok(r) => {
                    subs.lock().unwrap().insert(st);
                    if let Value::Object(m) = r {
                        result.extend(m);
                    }
                }
                Err(e) => return rpc::error("noNetwork", 17, &e, command, params),
            }
        } else if subs.lock().unwrap().remove(st) {
            app.hub.unsubscribe(st);
        }
    }

    let private = ["accounts", "accounts_proposed", "books"]
        .iter()
        .any(|k| params.get(*k).map(|v| !v.is_null()).unwrap_or(false));
    if private {
        if proxy.is_none() {
            if !subscribe {
                return Value::Object(result);
            }
            match start_proxy(&app.router, out.clone()).await {
                Ok(p) => *proxy = Some(p),
                Err(e) => return rpc::error("noNetwork", 17, &e, command, params),
            }
        }
        let id = format!("rtr:{counter}");
        let mut fwd = params.clone();
        fwd.remove("streams");
        fwd.insert("command".into(), json!(command));
        fwd.insert("id".into(), json!(id));
        let (reply, rx) = oneshot::channel();
        let sent = proxy
            .as_ref()
            .map(|p| {
                p.tx.send(ProxyCmd {
                    text: Value::Object(fwd).to_string(),
                    id,
                    reply,
                })
                .is_ok()
            })
            .unwrap_or(false);
        if !sent {
            return rpc::error(
                "noNetwork",
                17,
                "The upstream connection is gone.",
                command,
                params,
            );
        }
        match tokio::time::timeout(Duration::from_secs(10), rx).await {
            Ok(Ok(v)) => {
                if v.get("status").and_then(Value::as_str) == Some("error") {
                    return v;
                }
                if let Some(Value::Object(m)) = v.get("result") {
                    result.extend(m.clone());
                }
            }
            _ => {
                return rpc::error(
                    "noNetwork",
                    17,
                    "The upstream did not answer.",
                    command,
                    params,
                )
            }
        }
    }
    Value::Object(result)
}
