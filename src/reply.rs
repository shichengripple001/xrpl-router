//! A node's answer (the `result` object). Where the router does not need to look inside, it is kept
//! as the node's own JSON text: passed through and cached without ever being parsed into a tree.

use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Debug)]
pub enum Reply {
    /// The node's JSON text, with the few fields the router decides on.
    Text { text: Arc<str>, head: Head },
    /// Built or rewritten by the router.
    Value(Value),
}

/// The fields of a `result` the router decides on. Read without building the whole tree.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct Head {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    validated: Option<bool>,
}

impl Reply {
    /// Wrap the text of a node's `result` object.
    pub fn from_text(text: &str) -> Reply {
        match serde_json::from_str::<Head>(text) {
            Ok(head) => Reply::Text {
                text: Arc::from(text),
                head,
            },
            // A field of an unexpected type: fall back to the full tree.
            Err(_) => Reply::Value(serde_json::from_str(text).unwrap_or(Value::Null)),
        }
    }

    /// An answer taken from the cache of validated ledgers: successful and validated by definition.
    pub fn cached(text: Arc<str>) -> Reply {
        Reply::Text {
            text,
            head: Head {
                status: Some("success".into()),
                error: None,
                validated: Some(true),
            },
        }
    }

    pub fn error(&self) -> Option<&str> {
        match self {
            Reply::Text { head, .. } => head.error.as_deref(),
            Reply::Value(v) => v.get("error").and_then(Value::as_str),
        }
    }

    pub fn is_error(&self) -> bool {
        match self {
            Reply::Text { head, .. } => {
                head.error.is_some() || head.status.as_deref() == Some("error")
            }
            Reply::Value(v) => crate::rpc::is_error(v),
        }
    }

    /// A successful answer about a validated ledger, which never changes: safe to keep.
    pub fn is_validated_success(&self) -> bool {
        match self {
            Reply::Text { head, .. } => {
                head.status.as_deref() == Some("success") && head.validated == Some(true)
            }
            Reply::Value(v) => {
                v.get("status").and_then(Value::as_str) == Some("success")
                    && v.get("validated").and_then(Value::as_bool) == Some(true)
            }
        }
    }

    /// The JSON text (serialized once if the router built the answer).
    pub fn text(&self) -> Arc<str> {
        match self {
            Reply::Text { text, .. } => text.clone(),
            Reply::Value(v) => Arc::from(v.to_string()),
        }
    }

    /// The tree, for code that has to read or change the answer.
    pub fn into_value(self) -> Value {
        match self {
            Reply::Text { text, .. } => serde_json::from_str(&text).unwrap_or(Value::Null),
            Reply::Value(v) => v,
        }
    }

    /// The HTTP JSON-RPC body, `{"result": …}`, without parsing a node's text.
    pub fn http_body(&self) -> String {
        match self {
            Reply::Text { text, .. } => {
                let mut s = String::with_capacity(text.len() + 12);
                s.push_str("{\"result\":");
                s.push_str(text);
                s.push('}');
                s
            }
            Reply::Value(v) => serde_json::json!({ "result": v }).to_string(),
        }
    }
}

impl From<Value> for Reply {
    fn from(v: Value) -> Reply {
        Reply::Value(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_head_without_the_tree() {
        let r = Reply::from_text(
            r#"{"ledger":{"accountState":[1,2,3]},"status":"success","validated":true}"#,
        );
        assert!(matches!(r, Reply::Text { .. }));
        assert!(r.is_validated_success());
        assert!(!r.is_error());
        let r = Reply::from_text(r#"{"error":"lgrNotFound","error_code":21,"status":"error"}"#);
        assert_eq!(r.error(), Some("lgrNotFound"));
        assert!(r.is_error());
        assert!(!r.is_validated_success());
    }

    #[test]
    fn odd_field_types_fall_back_to_the_tree() {
        let r = Reply::from_text(r#"{"error":{"x":1},"status":"error"}"#);
        assert!(matches!(r, Reply::Value(_)));
        assert!(r.is_error());
    }

    #[test]
    fn http_body_wraps_the_text_unchanged() {
        let r = Reply::from_text(r#"{"a":1,"status":"success"}"#);
        assert_eq!(r.http_body(), r#"{"result":{"a":1,"status":"success"}}"#);
        let v: Value = serde_json::from_str(&r.http_body()).unwrap();
        assert_eq!(v["result"]["a"], 1);
    }
}
