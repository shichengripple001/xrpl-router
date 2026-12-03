use serde::Deserialize;
use std::path::Path;

/// A node is given either as a bare URL (`"http://10.0.0.1:5005"`) or as a table with a separate
/// WebSocket URL.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum NodeSpec {
    Url(String),
    Full { rpc: String, ws: Option<String> },
}

impl NodeSpec {
    pub fn rpc(&self) -> &str {
        match self {
            Self::Url(u) => u,
            Self::Full { rpc, .. } => rpc,
        }
    }

    pub fn ws(&self) -> String {
        if let Self::Full { ws: Some(w), .. } = self {
            return w.clone();
        }
        let r = self.rpc();
        if let Some(x) = r.strip_prefix("https://") {
            format!("wss://{x}")
        } else if let Some(x) = r.strip_prefix("http://") {
            format!("ws://{x}")
        } else {
            r.to_string()
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Set when a load balancer sits in front: the client address is then the last entry of
    /// `X-Forwarded-For`. Leave it off if clients connect directly (they could forge the header).
    #[serde(default)]
    pub trust_forwarded_for: bool,
    pub live: LiveCfg,
    #[serde(default)]
    pub range: Vec<RangeCfg>,
    pub nft: Option<NftCfg>,
    #[serde(default)]
    pub cache: CacheCfg,
    #[serde(default)]
    pub upstream: UpstreamCfg,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LiveCfg {
    pub nodes: Vec<NodeSpec>,
    /// Oldest ledger the live nodes serve. When absent it is read from their `complete_ledgers`.
    pub first: Option<u32>,
    /// A live node must report `full`, `proposing` or `validating`. When false, a node whose newest
    /// validated ledger is under a minute old also counts (for example an amendment-blocked node,
    /// which still serves validated ledgers but cannot submit).
    #[serde(default = "default_true")]
    pub require_full: bool,
}

/// One group of range nodes: replicas of the same slice of history. Which ledgers the group holds
/// is read from the nodes' own `complete_ledgers`, so appending a chunk needs no router change.
#[derive(Debug, Clone, Deserialize)]
pub struct RangeCfg {
    pub nodes: Vec<NodeSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NftCfg {
    pub nodes: Vec<NodeSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CacheCfg {
    /// How long `server_info`, `fee` and the other per-ledger answers are reused.
    #[serde(default = "default_ttl")]
    pub ttl_ms: u64,
    /// Size limit of the cache of answers about validated ledgers (they never change).
    #[serde(default = "default_imm")]
    pub immutable_mb: u64,
    /// How long "no node group holds this hash" is remembered, so asking again for a hash that does
    /// not exist does not ask every group again. The live nodes are still asked every time.
    #[serde(default = "default_not_found")]
    pub not_found_ms: u64,
}

impl Default for CacheCfg {
    fn default() -> Self {
        Self {
            ttl_ms: default_ttl(),
            immutable_mb: default_imm(),
            not_found_ms: default_not_found(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamCfg {
    #[serde(default = "default_timeout")]
    pub timeout_ms: u64,
    /// Requests in flight to one node at a time.
    #[serde(default = "default_inflight")]
    pub max_inflight: usize,
    #[serde(default = "default_poll")]
    pub poll_ms: u64,
    /// Extra nodes tried when one fails or says it is busy.
    #[serde(default = "default_retries")]
    pub retries: usize,
    /// How long a request waits for one of a node's `max_inflight` slots before that node counts as
    /// busy (`tooBusy`, and another replica is tried).
    #[serde(default = "default_queue")]
    pub queue_ms: u64,
    /// Searches by hash that ask every node group at once (`tx`, `ledger` by hash, when the live nodes
    /// do not have it), running at the same time. Beyond this a search waits `queue_ms`, then gets
    /// `tooBusy`: hashes that do not exist cannot multiply into load on every range node.
    #[serde(default = "default_searches")]
    pub max_searches: usize,
}

impl Default for UpstreamCfg {
    fn default() -> Self {
        Self {
            timeout_ms: default_timeout(),
            max_inflight: default_inflight(),
            poll_ms: default_poll(),
            retries: default_retries(),
            queue_ms: default_queue(),
            max_searches: default_searches(),
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_listen() -> String {
    "0.0.0.0:5006".into()
}
fn default_ttl() -> u64 {
    1000
}
fn default_imm() -> u64 {
    256
}
fn default_timeout() -> u64 {
    30_000
}
fn default_inflight() -> usize {
    400
}
fn default_poll() -> u64 {
    1000
}
fn default_retries() -> usize {
    1
}
fn default_queue() -> u64 {
    2000
}
fn default_searches() -> usize {
    64
}
fn default_not_found() -> u64 {
    60_000
}

impl Config {
    pub fn load(path: &Path) -> Result<Config, String> {
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        let cfg: Config = toml::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.live.nodes.is_empty() {
            return Err("[live] needs at least one node".into());
        }
        if self.range.iter().any(|r| r.nodes.is_empty()) {
            return Err("a [[range]] group has no nodes".into());
        }
        Ok(())
    }
}
