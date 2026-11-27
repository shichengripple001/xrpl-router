use crate::config::Config;
use crate::nodes::{poll_node, spawn_poller};
use crate::router::Router;
use crate::rpc;
use crate::ws::{self, Hub};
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
    pub hub: Arc<Hub>,
}

impl App {
    pub fn new(cfg: &Config) -> Arc<App> {
        let router = Arc::new(Router::new(cfg));
        let hub = Hub::start(router.clone());
        Arc::new(App { router, hub })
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

/// The client's address: the first `X-Forwarded-For` entry when a load balancer sits in front.
pub fn client_ip(headers: &HeaderMap, peer: &SocketAddr) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| peer.ip().to_string())
}

async fn status(State(app): State<Arc<App>>) -> Json<Value> {
    Json(app.router.status())
}

async fn one(app: &App, body: &Value, ip: &str) -> Value {
    match rpc::parse_http(body) {
        Ok((method, params)) => {
            let result = app.router.handle(&method, params, Some(ip)).await;
            json!({ "result": result })
        }
        Err(e) => json!({ "result": e }),
    }
}

async fn rpc_handler(
    State(app): State<Arc<App>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ip = client_ip(&headers, &peer);
    let Ok(v) = serde_json::from_slice::<Value>(&body) else {
        return (StatusCode::BAD_REQUEST, "invalid JSON").into_response();
    };
    match v {
        Value::Array(items) => {
            let out = join_all(items.iter().map(|b| one(&app, b, &ip))).await;
            Json(Value::Array(out)).into_response()
        }
        other => Json(one(&app, &other, &ip).await).into_response(),
    }
}
