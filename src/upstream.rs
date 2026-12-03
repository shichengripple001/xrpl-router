//! Requests to the nodes over HTTP: one node, or a pool with failover.

use crate::nodes::{Node, Pool};
use crate::reply::Reply;
use crate::rpc::{self, Params};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// An answer worth asking another node for: the node, not the request, was the problem.
pub fn is_retriable(r: &Reply) -> bool {
    matches!(
        r.error(),
        Some("tooBusy" | "noNetwork" | "notReady" | "slowDown" | "noCurrent" | "amendmentBlocked")
    )
}

#[derive(Serialize)]
struct Request<'a> {
    method: &'a str,
    params: [&'a Params; 1],
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(borrow)]
    result: Option<&'a RawValue>,
}

pub struct Upstream {
    pub http: reqwest::Client,
    pub retries: usize,
    pub poll: Duration,
    /// How long a request waits for a free slot on a node before the node counts as busy.
    pub queue: Duration,
}

impl Upstream {
    pub fn new(timeout: Duration, poll: Duration, retries: usize, queue: Duration) -> Upstream {
        let http = reqwest::Client::builder()
            .pool_max_idle_per_host(256)
            .connect_timeout(Duration::from_secs(3))
            .timeout(timeout)
            .build()
            .expect("http client");
        Upstream {
            http,
            retries,
            poll,
            queue,
        }
    }

    /// One JSON-RPC call to one node, within the node's limit of requests in flight. A node whose
    /// slots stay full for `queue` answers `tooBusy`, so the pool can try another.
    pub async fn call(
        &self,
        node: &Node,
        method: &str,
        params: &Params,
        client_ip: Option<&str>,
    ) -> Result<Reply, String> {
        let _permit = match tokio::time::timeout(self.queue, node.sem.acquire()).await {
            Ok(p) => p.map_err(|e| e.to_string())?,
            Err(_) => return Ok(rpc::too_busy(method, params).into()),
        };
        self.request(node, method, params, client_ip).await
    }

    /// The call itself, without waiting for a slot (health polls must not queue behind clients).
    pub async fn request(
        &self,
        node: &Node,
        method: &str,
        params: &Params,
        client_ip: Option<&str>,
    ) -> Result<Reply, String> {
        let mut req = self.http.post(&node.rpc).json(&Request {
            method,
            params: [params],
        });
        if let Some(ip) = client_ip {
            req = req.header("X-Forwarded-For", ip);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        match serde_json::from_slice::<Envelope>(&bytes) {
            Ok(Envelope { result: Some(r) }) => Ok(Reply::from_text(r.get())),
            Ok(Envelope { result: None }) => Err(format!("{}: reply has no result", node.name)),
            // xrpld charges load to the forwarded client address and answers a client over its limit
            // with a bare 503 "Server is overloaded". That is an answer for this client (xrpld's
            // `slowDown`), not a broken node.
            Err(_) if status == reqwest::StatusCode::SERVICE_UNAVAILABLE && client_ip.is_some() => {
                Ok(rpc::slow_down(method, params).into())
            }
            // xrpld answers a command the caller may not run with a bare 403 "Forbidden". That is an
            // answer for the client, not a broken node.
            Err(_)
                if status == reqwest::StatusCode::FORBIDDEN
                    || status == reqwest::StatusCode::UNAUTHORIZED =>
            {
                Ok(rpc::no_permission(method, params).into())
            }
            Err(e) => Err(format!("{}: bad reply ({status}): {e}", node.name)),
        }
    }

    /// Send a body the router does not read (malformed JSON, a batch array, no `method`) to one node
    /// as it is, and hand back that node's HTTP status and body untouched, so the client gets exactly
    /// xrpld's own answer.
    pub async fn call_raw(
        &self,
        pool: &Pool,
        body: axum::body::Bytes,
        client_ip: Option<&str>,
    ) -> Result<(u16, axum::body::Bytes, Option<String>), String> {
        let Some((_, node)) = pool.pick(&[], 0, None) else {
            return Err("no node available".into());
        };
        let _permit = tokio::time::timeout(self.queue, node.sem.acquire())
            .await
            .map_err(|_| format!("{}: busy", node.name))?
            .map_err(|e| e.to_string())?;
        node.requests.fetch_add(1, Ordering::Relaxed);
        let mut req = self
            .http
            .post(&node.rpc)
            .header("Content-Type", "application/json")
            .body(body);
        if let Some(ip) = client_ip {
            req = req.header("X-Forwarded-For", ip);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        let status = resp.status().as_u16();
        let ctype = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let b = resp
            .bytes()
            .await
            .map_err(|e| format!("{}: {e}", node.name))?;
        Ok((status, b, ctype))
    }

    /// A call that moves to another node of the pool when one fails or says it is busy. With `span`,
    /// only nodes that hold every ledger of it are asked.
    #[allow(clippy::too_many_arguments)]
    pub async fn call_pool(
        &self,
        pool: &Pool,
        method: &str,
        params: &Params,
        min_validated: u32,
        span: Option<(u32, u32)>,
        client_ip: Option<&str>,
        retry: bool,
    ) -> Result<Reply, String> {
        let attempts = if retry { 1 + self.retries } else { 1 };
        let mut tried: Vec<usize> = Vec::new();
        let mut last: Result<Reply, String> = Err("no node available".into());
        for _ in 0..attempts {
            let Some((idx, node)) = pool.pick(&tried, min_validated, span) else {
                break;
            };
            tried.push(idx);
            node.requests.fetch_add(1, Ordering::Relaxed);
            match self.call(&node, method, params, client_ip).await {
                // The client is over its load limit: another replica would charge it again.
                Ok(r) if r.error() == Some("slowDown") => return Ok(r),
                Ok(r) if is_retriable(&r) => {
                    node.failures.fetch_add(1, Ordering::Relaxed);
                    last = Ok(r)
                }
                Ok(r) => return Ok(r),
                Err(e) => {
                    node.failures.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!("{e}");
                    last = Err(e);
                }
            }
        }
        last
    }
}
