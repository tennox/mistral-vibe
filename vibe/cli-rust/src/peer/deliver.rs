//! Relay one `session/peer/send` to the target session's socket.

use std::path::Path;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use super::{invalid_params, not_delivered, socket_path, PEER_SEND};
use crate::server::RpcError;

/// `deliverWithinMs` when the request leaves it out: the server's own wait.
const DEFAULT_DELIVERY_MS: u64 = 20_000;

/// How long a send may take: `deliverWithinMs`, else the default window.
pub fn delivery_window_ms(params: &Value) -> u64 {
    params
        .get("deliverWithinMs")
        .and_then(Value::as_u64)
        .filter(|ms| *ms > 0)
        .unwrap_or(DEFAULT_DELIVERY_MS)
}

/// The session a peer send is addressed to, or why there is none.
pub fn target_of(params: &Value) -> Result<&str, RpcError> {
    params
        .get("targetSessionId")
        .and_then(Value::as_str)
        .filter(|sid| !sid.is_empty())
        .ok_or_else(|| invalid_params("missing targetSessionId"))
}

/// Hand `params` to `target`'s listening TUI and answer with its result.
/// A connect failure, a malformed answer or a blown window is the refusal
/// the server turns into `not_delivered_in_time`; a refusal the target itself
/// chose keeps its own reason.
pub async fn relay(target: &str, params: &Value) -> Result<Value, RpcError> {
    let Some(path) = socket_path(target) else {
        return Err(not_delivered("no Vibe home to derive a socket from"));
    };
    let window = tokio::time::Duration::from_millis(delivery_window_ms(params));
    match tokio::time::timeout(window, exchange(&path, params)).await {
        Ok(answer) => answer,
        Err(_) => Err(not_delivered("the target did not answer in time")),
    }
}

/// Connect, write the request, read the single answer line.
async fn exchange(path: &Path, params: &Value) -> Result<Value, RpcError> {
    let stream = UnixStream::connect(path)
        .await
        .map_err(|error| not_delivered(&format!("no session is listening there: {error}")))?;
    let (read, mut write) = stream.into_split();
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": PEER_SEND, "params": params});
    let frame = format!("{request}\n");
    write
        .write_all(frame.as_bytes())
        .await
        .map_err(|error| not_delivered(&format!("the session went away: {error}")))?;
    let line = BufReader::new(read)
        .lines()
        .next_line()
        .await
        .map_err(|error| not_delivered(&format!("the session went away: {error}")))?
        .ok_or_else(|| not_delivered("the session closed without an answer"))?;
    read_answer(&line)
}

/// The result of an answer frame, or its refusal.
pub fn read_answer(line: &str) -> Result<Value, RpcError> {
    let frame: Value =
        serde_json::from_str(line).map_err(|error| not_delivered(&format!("unreadable answer: {error}")))?;
    match frame.get("error") {
        Some(error) if !error.is_null() => Err(RpcError {
            code: error.get("code").cloned().unwrap_or(json!("internal_error")),
            message: error
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("the session refused the send")
                .to_owned(),
            data: error.get("data").cloned(),
        }),
        _ => Ok(frame.get("result").cloned().unwrap_or(Value::Null)),
    }
}

/// The answer frame for a peer send the app-server asked this client with:
/// the relay's result, or the refusal it turns into `not_delivered_in_time`.
pub async fn answer_server_request(id: u64, params: Value) -> Value {
    let outcome = match target_of(&params) {
        Ok(target) => relay(target, &params).await,
        Err(error) => Err(error),
    };
    match outcome {
        Ok(result) => super::result_frame(&json!(id), result),
        Err(error) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {"code": error.code, "message": error.message, "data": error.data},
        }),
    }
}
