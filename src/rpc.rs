//! What the router needs to know about the xrpld API: which method goes where, how a request names
//! its ledger, and the limits xrpld puts on ordinary clients.

use serde_json::{json, Map, Value};

pub type Params = Map<String, Value>;

pub fn error(name: &str, code: u32, message: &str, method: &str, params: &Params) -> Value {
    let mut request = params.clone();
    request.insert("command".into(), Value::String(method.to_string()));
    json!({
        "error": name,
        "error_code": code,
        "error_message": message,
        "request": request,
        "status": "error",
    })
}

pub fn invalid_params(message: &str, method: &str, params: &Params) -> Value {
    error("invalidParams", 31, message, method, params)
}

pub fn lgr_not_found(method: &str, params: &Params) -> Value {
    error("lgrNotFound", 21, "ledgerNotFound", method, params)
}

pub fn no_upstream(method: &str, params: &Params) -> Value {
    error(
        "noNetwork",
        17,
        "No node could answer this request.",
        method,
        params,
    )
}

pub fn is_error(result: &Value) -> bool {
    result.get("status").and_then(Value::as_str) == Some("error") || result.get("error").is_some()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Kind {
    /// Answered by the router.
    Ping,
    /// The same answer for everyone until the next ledger closes.
    PerLedger,
    /// Needs a live node: nothing about stored ledgers.
    Live,
    /// Names one ledger; goes to the node that holds it.
    Ledger,
    /// Spans ledgers; the router walks the nodes.
    AccountTx,
    /// By hash; the router looks for it.
    Tx,
    /// Clio-only methods, served by the NFT service.
    Nft,
}

pub fn kind(method: &str) -> Option<Kind> {
    Some(match method {
        "ping" => Kind::Ping,
        "server_info" | "server_state" | "fee" | "ledger_current" | "ledger_closed" => {
            Kind::PerLedger
        }
        "submit" | "submit_multisigned" | "simulate" | "ripple_path_find" | "feature"
        | "manifest" | "server_definitions" | "random" | "tx_history" | "channel_verify"
        | "subscribe" | "unsubscribe" => Kind::Live,
        "account_channels"
        | "account_currencies"
        | "account_info"
        | "account_lines"
        | "account_nfts"
        | "account_objects"
        | "account_offers"
        | "account_mptokens"
        | "account_mptoken_issuances"
        | "amm_info"
        | "book_changes"
        | "book_offers"
        | "deposit_authorized"
        | "gateway_balances"
        | "get_aggregate_price"
        | "ledger"
        | "ledger_data"
        | "ledger_entry"
        | "mpt_holders"
        | "noripple_check"
        | "nft_buy_offers"
        | "nft_sell_offers"
        | "transaction_entry"
        | "vault_info" => Kind::Ledger,
        "account_tx" => Kind::AccountTx,
        "tx" => Kind::Tx,
        "nft_info" | "nfts_by_issuer" | "nft_history" => Kind::Nft,
        _ => return None,
    })
}

/// Which ledger a request asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Sel {
    /// No ledger named, or `current`: the open ledger on a live node.
    Current,
    Closed,
    Validated,
    Seq(u32),
    Hash(String),
    Bad,
}

pub fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn selector(p: &Params) -> Sel {
    if let Some(h) = p.get("ledger_hash") {
        if !h.is_null() {
            return match h.as_str() {
                Some(s) if is_hash(s) => Sel::Hash(s.to_ascii_uppercase()),
                _ => Sel::Bad,
            };
        }
    }
    match p.get("ledger_index") {
        None | Some(Value::Null) => Sel::Current,
        Some(Value::Number(n)) => match n.as_u64() {
            Some(v) if v > 0 && v <= u32::MAX as u64 => Sel::Seq(v as u32),
            _ => Sel::Bad,
        },
        Some(Value::String(s)) => match s.as_str() {
            "validated" => Sel::Validated,
            "closed" => Sel::Closed,
            "current" => Sel::Current,
            d if !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()) => match d.parse::<u32>() {
                Ok(v) if v > 0 => Sel::Seq(v),
                _ => Sel::Bad,
            },
            _ => Sel::Bad,
        },
        _ => Sel::Bad,
    }
}

/// xrpld's `readLimitField` ranges: (min, default, max). The router connects to xrpld as an
/// unlimited client, so it must apply these itself.
pub fn limit_range(method: &str) -> Option<(u64, u64, u64)> {
    Some(match method {
        "account_channels" | "account_lines" | "account_objects" | "account_offers"
        | "account_tx" => (10, 200, 400),
        "book_offers" => (1, 60, 100),
        "noripple_check" => (10, 300, 400),
        "account_nfts" => (20, 100, 400),
        "nft_buy_offers" | "nft_sell_offers" => (50, 250, 500),
        _ => return None,
    })
}

/// Validate and clamp `limit` like xrpld does for an ordinary client. `ledger_data` only has an
/// upper bound (one page).
pub fn apply_limit(method: &str, params: &mut Params) -> Result<(), Value> {
    let range = limit_range(method);
    let is_data = method == "ledger_data";
    if range.is_none() && !is_data {
        return Ok(());
    }
    let Some(v) = params.get("limit") else {
        return Ok(());
    };
    if v.is_null() {
        return Ok(());
    }
    let Some(l) = v.as_u64() else {
        return Err(invalid_params(
            "Invalid field 'limit', not unsigned integer.",
            method,
            params,
        ));
    };
    if l == 0 {
        return Err(invalid_params("Invalid field 'limit'.", method, params));
    }
    let l = if let Some((min, _, max)) = range {
        l.clamp(min, max)
    } else {
        let binary = params
            .get("binary")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        l.min(if binary { 2048 } else { 256 })
    };
    params.insert("limit".into(), json!(l));
    Ok(())
}

/// Things xrpld only allows an administrator to do, which the router must not let through.
pub fn guard(method: &str, params: &Params) -> Result<(), Value> {
    let truthy = |k: &str| match params.get(k) {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => !s.is_empty() && s != "false" && s != "0",
        Some(Value::Number(n)) => n.as_i64().unwrap_or(0) != 0,
        _ => false,
    };
    let denied = |m: &str| Err(error("noPermission", 6, m, method, params));
    match method {
        "ledger" if truthy("full") || truthy("accounts") => {
            denied("You don't have permission for this command.")
        }
        "submit" => {
            for k in [
                "secret",
                "seed",
                "seed_hex",
                "passphrase",
                "key_type",
                "tx_json",
            ] {
                if params.contains_key(k) {
                    return denied("The router only accepts signed transactions (tx_blob).");
                }
            }
            if !params.get("tx_blob").map(Value::is_string).unwrap_or(false) {
                return Err(invalid_params("Missing field 'tx_blob'.", method, params));
            }
            Ok(())
        }
        "feature" if params.contains_key("vetoed") => {
            denied("You don't have permission for this command.")
        }
        _ => Ok(()),
    }
}

/// The ledger sequence inside a CTID (`C` + 15 hex digits), if it is one.
pub fn ctid_ledger(ctid: &str) -> Option<u32> {
    if ctid.len() != 16 {
        return None;
    }
    let v = u64::from_str_radix(ctid, 16).ok()?;
    if v >> 60 != 0xC {
        return None;
    }
    Some(((v >> 32) & 0x0FFF_FFFF) as u32)
}

/// Parse an HTTP JSON-RPC body: `{"method": ..., "params": [{...}]}`.
pub fn parse_http(body: &Value) -> Result<(String, Params), Value> {
    let empty = Params::new();
    let Some(method) = body.get("method").and_then(Value::as_str) else {
        return Err(error(
            "missingCommand",
            0,
            "Neither 'method' nor 'command' specified.",
            "",
            &empty,
        ));
    };
    let params = match body.get("params") {
        None | Some(Value::Null) => Params::new(),
        Some(Value::Array(a)) if a.is_empty() => Params::new(),
        Some(Value::Array(a)) if a.len() == 1 => match &a[0] {
            Value::Object(m) => m.clone(),
            _ => {
                return Err(invalid_params(
                    "params must hold one object.",
                    method,
                    &empty,
                ))
            }
        },
        Some(Value::Object(m)) => m.clone(),
        _ => {
            return Err(invalid_params(
                "params must hold one object.",
                method,
                &empty,
            ))
        }
    };
    Ok((method.to_string(), params))
}
