//! `session/peer/send` over a per-session Unix socket.
//!
//! The app-server asks the client to reach a session it does not host; this
//! process owns only its own session, so the request is relayed to the target
//! session's socket. The running TUI listens on that socket for its own
//! session, which is also how an outside sender (the agent bridge) hands a
//! message to an idle session and starts its turn without a human typing.

pub mod deliver;
pub mod listener;

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::server::RpcError;

/// The method the app-server asks with and the socket answers.
pub const PEER_SEND: &str = "session/peer/send";
/// `data.reason` for a send that could not be delivered inside its window.
pub const NOT_DELIVERED: &str = "not_delivered_in_time";

/// Where a running TUI answers peer sends for `session_id`.
pub fn socket_path(session_id: &str) -> Option<PathBuf> {
    let home = crate::utils::paths::vibe_home()?;
    Some(socket_path_in(&home, session_id))
}

/// The socket under an explicit Vibe home; the lease directory `active/` holds
/// the session's own lock, so the path needs no registry of its own.
pub fn socket_path_in(home: &Path, session_id: &str) -> PathBuf {
    home.join("logs")
        .join("session")
        .join("active")
        .join(format!("{session_id}.sock"))
}

/// A refusal the server reports as "could not be delivered in time".
pub fn not_delivered(message: &str) -> RpcError {
    RpcError {
        code: json!("conflict"),
        message: message.to_owned(),
        data: Some(json!({"reason": NOT_DELIVERED})),
    }
}

/// An error frame for `id`, the shape the app-server's `_request_client` reads.
pub fn error_frame(id: &Value, code: &str, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": code, "message": message},
    })
}

/// A refusal frame with the `not_delivered_in_time` reason.
pub fn not_delivered_frame(id: &Value, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": "conflict", "message": message, "data": {"reason": NOT_DELIVERED}},
    })
}

/// A result frame for `id`.
pub fn result_frame(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

/// The refusal for a malformed peer send.
pub fn invalid_params(what: &str) -> RpcError {
    RpcError {
        code: json!("invalid_params"),
        message: format!("session/peer/send: {what}"),
        data: None,
    }
}
