//! The little the router needs to know about the xrpld API: how a request names its ledger, and
//! how errors look.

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

/// xrpld's answer to a client over its load limit.
pub fn slow_down(method: &str, params: &Params) -> Value {
    error(
        "slowDown",
        10,
        "You are placing too much load on the server.",
        method,
        params,
    )
}

/// xrpld's answer when it (here: the router, for a node or a search) has no capacity left.
pub fn too_busy(method: &str, params: &Params) -> Value {
    error(
        "tooBusy",
        9,
        "The server is too busy to help you now.",
        method,
        params,
    )
}

pub fn is_error(result: &Value) -> bool {
    result.get("status").and_then(Value::as_str) == Some("error") || result.get("error").is_some()
}

/// Methods the router never passes on. xrpld refuses all of them to an ordinary client anyway
/// (the router is not an administrator); refusing them here as well means a misconfigured node, one
/// that lists the router under `admin`, still cannot be stopped or inspected through the router.
/// The first group is every administrator-only method in xrpld's handler table; the second takes a
/// secret key in the request, which a public service must not receive.
pub fn is_admin_method(method: &str) -> bool {
    matches!(
        method,
        "blacklist"
            | "can_delete"
            | "connect"
            | "consensus_info"
            | "fetch_info"
            | "get_counts"
            | "ledger_accept"
            | "ledger_cleaner"
            | "ledger_request"
            | "log_level"
            | "logrotate"
            | "peer_reservations_add"
            | "peer_reservations_del"
            | "peer_reservations_list"
            | "peers"
            | "print"
            | "stop"
            | "unl_list"
            | "validation_create"
            | "validation_seed"
            | "validator_info"
            | "validator_list_sites"
            | "validators"
            | "wallet_propose"
            | "sign"
            | "sign_for"
            | "channel_authorize"
    )
}

pub fn no_permission(method: &str, params: &Params) -> Value {
    error(
        "noPermission",
        6,
        "You don't have permission for this command.",
        method,
        params,
    )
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

/// xrpld clamps `account_tx`'s `limit` to this range for an ordinary client (`Tuning.h`,
/// `kAccountTx`). The router needs the same number to know how many rows a page holds.
pub const ACCOUNT_TX_LIMIT: (u64, u64, u64) = (10, 200, 400);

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

/// Parse an HTTP JSON-RPC body: `{"method": ..., "params": [{...}]}`. Takes the body, so the
/// parameters are moved out, not copied.
pub fn parse_http(body: Value) -> Result<(String, Params), Value> {
    let empty = Params::new();
    let Value::Object(mut body) = body else {
        return Err(invalid_params("expected an object", "", &empty));
    };
    let Some(Value::String(method)) = body.remove("method") else {
        return Err(error(
            "missingCommand",
            0,
            "Neither 'method' nor 'command' specified.",
            "",
            &empty,
        ));
    };
    let bad = |method: &str| invalid_params("params must hold one object.", method, &Params::new());
    let mut params = match body.remove("params") {
        None | Some(Value::Null) => Params::new(),
        Some(Value::Array(a)) if a.is_empty() => Params::new(),
        Some(Value::Array(mut a)) if a.len() == 1 => match a.pop() {
            Some(Value::Object(m)) => m,
            _ => return Err(bad(&method)),
        },
        Some(Value::Object(m)) => m,
        _ => return Err(bad(&method)),
    };
    // Some clients put a stray `"method": false` among the parameters. No method has such a parameter;
    // xrpld takes it for the command name and fails with unknownCmd, Clio ignores it (seen in mainnet
    // Clio logs), so the router drops it and answers as Clio does.
    params.remove("method");
    Ok((method, params))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_stray_method_among_the_parameters_is_dropped() {
        let body = json!({"method": "ledger", "params": [{"ledger_index": 5, "method": false, "transactions": true}]});
        let (method, params) = parse_http(body).unwrap();
        assert_eq!(method, "ledger");
        assert!(!params.contains_key("method"));
        assert_eq!(params["ledger_index"], 5);
        assert_eq!(params["transactions"], true);
    }
}
