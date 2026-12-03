use crate::config::Config;
use crate::nodes::{poll_node, spawn_poller, Node};
use crate::router::Router;
use crate::rpc;
use crate::ws;
use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Json;
use futures_util::future::join_all;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::Arc;

pub struct App {
    pub router: Arc<Router>,
    pub trust_forwarded_for: bool,
    /// The configuration the router started with: a reload changes only the nodes.
    started_with: Config,
    reloading: tokio::sync::Mutex<()>,
}

impl App {
    pub fn new(cfg: &Config) -> Arc<App> {
        Arc::new(App {
            router: Arc::new(Router::new(cfg)),
            trust_forwarded_for: cfg.trust_forwarded_for,
            started_with: cfg.clone(),
            reloading: tokio::sync::Mutex::new(()),
        })
    }

    /// Switch to the nodes of `cfg` without a restart: open connections, WebSocket clients and the
    /// cache stay. Nodes already known keep their health and counters; new nodes are polled once
    /// before any request can go to them; removed nodes stop being polled. Other settings (listen
    /// address, cache, upstream limits) only change with a restart, and a change to them is reported.
    pub async fn reload(&self, cfg: &Config) -> Result<String, String> {
        cfg.validate()?;
        let _one_at_a_time = self.reloading.lock().await;
        let before: Vec<usize> = self
            .router
            .all_nodes()
            .iter()
            .map(|n| Arc::as_ptr(n) as usize)
            .collect();
        let next = self.router.next_topo(cfg);
        let added: Vec<Arc<Node>> = next
            .all_nodes()
            .into_iter()
            .filter(|n| !before.contains(&(Arc::as_ptr(n) as usize)))
            .collect();
        join_all(added.iter().map(|n| poll_node(&self.router.up, n))).await;
        let generation = next.generation;
        let groups = next.ranges.len();
        let removed = self.router.swap_topo(next);
        for n in &removed {
            n.retired.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        for n in &added {
            spawn_poller(self.router.up.clone(), n.clone());
        }
        let s = &self.started_with;
        let mut restart = Vec::new();
        if s.listen != cfg.listen {
            restart.push("listen");
        }
        if s.trust_forwarded_for != cfg.trust_forwarded_for {
            restart.push("trust_forwarded_for");
        }
        if format!("{:?}", s.cache) != format!("{:?}", cfg.cache) {
            restart.push("[cache]");
        }
        if format!("{:?}", s.upstream) != format!("{:?}", cfg.upstream) {
            restart.push("[upstream]");
        }
        let mut msg = format!(
            "configuration {generation}: {groups} range groups, {} nodes added, {} removed",
            added.len(),
            removed.len()
        );
        if !restart.is_empty() {
            msg.push_str(&format!(
                "; changes to {} take effect only after a restart",
                restart.join(", ")
            ));
        }
        Ok(msg)
    }

    /// Poll every node once so routing starts with real health data, then keep polling.
    pub async fn start_pollers(&self) {
        let nodes = self.router.all_nodes();
        join_all(nodes.iter().map(|n| poll_node(&self.router.up, n))).await;
        for n in nodes {
            spawn_poller(self.router.up.clone(), n);
        }
    }
}

pub fn build(app: Arc<App>) -> axum::Router {
    axum::Router::new()
        .route("/", get(ws::ws_handler).post(rpc_handler))
        .route("/status", get(status))
        .with_state(app)
}

/// The client's address. Behind a load balancer (`trust_forwarded_for`) it is the last
/// `X-Forwarded-For` entry, the one the balancer added; the first can be anything the client sent.
/// Otherwise it is the address that connected.
pub fn client_ip(headers: &HeaderMap, peer: &SocketAddr, trust_forwarded_for: bool) -> String {
    if trust_forwarded_for {
        if let Some(ip) = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit(',').next())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            return ip;
        }
    }
    peer.ip().to_string()
}

async fn status(State(app): State<Arc<App>>) -> Json<Value> {
    Json(app.router.status())
}

async fn rpc_handler(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ip = client_ip(&headers, &peer, app.trust_forwarded_for);
    // One request the router can read: route it. Anything else (bad JSON, an array, no usable
    // `method`) goes to a live node unread, and the client gets xrpld's own status and body.
    let parsed = serde_json::from_slice::<Value>(&body)
        .ok()
        .filter(Value::is_object)
        .and_then(|v| rpc::parse_http(v).ok());
    if let Some((method, params)) = parsed {
        let r = app.router.handle(&method, params, Some(&ip)).await;
        return (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            r.http_body(),
        )
            .into_response();
    }
    let r = &app.router;
    match r.up.call_raw(&r.topo().live, body, Some(&ip)).await {
        Ok((status, b, ctype)) => {
            let mut resp = (
                StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                b,
            )
                .into_response();
            if let Some(ct) = ctype.and_then(|c| c.parse().ok()) {
                resp.headers_mut()
                    .insert(axum::http::header::CONTENT_TYPE, ct);
            }
            resp
        }
        Err(e) => {
            tracing::warn!("unread request: {e}");
            Json(json!({ "result": rpc::no_upstream("", &rpc::Params::new()) })).into_response()
        }
    }
}
