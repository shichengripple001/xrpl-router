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

#[derive(Debug, Clone, Deserialize)]
pub struct RangeCfg {
    pub first: u32,
    pub last: u32,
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
}

impl Default for CacheCfg {
    fn default() -> Self {
        Self {
            ttl_ms: default_ttl(),
            immutable_mb: default_imm(),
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
}

impl Default for UpstreamCfg {
    fn default() -> Self {
        Self {
            timeout_ms: default_timeout(),
            max_inflight: default_inflight(),
            poll_ms: default_poll(),
            retries: default_retries(),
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
        let mut rs: Vec<&RangeCfg> = self.range.iter().collect();
        rs.sort_by_key(|r| r.first);
        for r in &rs {
            if r.first == 0 || r.first > r.last {
                return Err(format!("range {}-{} is not valid", r.first, r.last));
            }
            if r.nodes.is_empty() {
                return Err(format!("range {}-{} has no nodes", r.first, r.last));
            }
        }
        for w in rs.windows(2) {
            if w[1].first <= w[0].last {
                return Err(format!(
                    "ranges {}-{} and {}-{} overlap",
                    w[0].first, w[0].last, w[1].first, w[1].last
                ));
            }
        }
        Ok(())
    }
}
