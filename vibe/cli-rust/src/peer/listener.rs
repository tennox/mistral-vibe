//! The per-session socket: a running TUI's own address for peer sends.

use std::os::unix::fs::PermissionsExt;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};

use super::deliver::target_of;
use super::{
    deliver, error_frame, not_delivered_frame, result_frame, socket_path, PEER_SEND,
};
use crate::app::App;
use crate::commands::CommandEvent;

/// Start the listener once; it follows the session id across session switches.
pub fn ensure(app: &mut App) {
    if app.peer_sid_tx.is_some() {
        return;
    }
    let (Some(sid), Some(command_tx)) = (app.session.session_id.clone(), app.command_tx.clone())
    else {
        return;
    };
    let (sid_tx, sid_rx) = watch::channel(sid);
    app.peer_sid_tx = Some(sid_tx);
    crate::work::spawn_daemon(run(sid_rx, command_tx));
}

/// Listen for the current session; rebind whenever the session id changes.
async fn run(mut sid_rx: watch::Receiver<String>, command_tx: mpsc::Sender<CommandEvent>) {
    loop {
        let sid = sid_rx.borrow_and_update().clone();
        let Some(listener) = bind(&sid) else {
            if !wait_for_sid(&mut sid_rx).await {
                return;
            }
            continue;
        };
        serve(&listener, &sid, &command_tx, &mut sid_rx).await;
        drop(listener);
        if let Some(path) = socket_path(&sid) {
            let _ = std::fs::remove_file(path);
        }
        // serve() leaves on an id change (rebind at once) or an accept error
        // (rebind after a beat, so a listener that keeps failing cannot spin).
        match sid_rx.has_changed() {
            Err(_) => return,
            Ok(true) => {}
            Ok(false) => crate::clock::sleep_real(REBIND_DELAY).await,
        }
    }
}

/// How long an accept-error exit waits before binding again.
const REBIND_DELAY: std::time::Duration = std::time::Duration::from_millis(500);

/// Wait for the next session id; false once the app stopped publishing one.
async fn wait_for_sid(sid_rx: &mut watch::Receiver<String>) -> bool {
    match sid_rx.has_changed() {
        Ok(true) => true,
        Ok(false) => sid_rx.changed().await.is_ok(),
        Err(_) => false,
    }
}

/// Accept until the session id moves on or accepting fails.
async fn serve(
    listener: &UnixListener,
    sid: &str,
    command_tx: &mpsc::Sender<CommandEvent>,
    sid_rx: &mut watch::Receiver<String>,
) {
    loop {
        tokio::select! {
            _ = sid_rx.changed() => return,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let sid = sid.to_owned();
                    let command_tx = command_tx.clone();
                    crate::work::spawn_daemon(handle(stream, sid, command_tx));
                }
                Err(error) => {
                    tracing::warn!(%error, "peer socket accept failed");
                    return;
                }
            },
        }
    }
}

/// Answer every request on one connection.
async fn handle(stream: UnixStream, sid: String, command_tx: mpsc::Sender<CommandEvent>) {
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => return,
            Err(error) => {
                tracing::debug!(%error, "peer socket read failed");
                return;
            }
        };
        if line.trim().is_empty() {
            continue;
        }
        let answer = answer(&line, &sid, &command_tx).await;
        if write.write_all(format!("{answer}\n").as_bytes()).await.is_err() {
            return;
        }
    }
}

/// One `session/peer/send`: enqueue it in this session and answer `queued`.
async fn answer(
    line: &str,
    sid: &str,
    command_tx: &mpsc::Sender<CommandEvent>,
) -> Value {
    let Ok(request) = serde_json::from_str::<Value>(line) else {
        return error_frame(&Value::Null, "invalid_request", "unreadable frame");
    };
    let id = request.get("id").cloned().unwrap_or(Value::Null);
    if request.get("method").and_then(Value::as_str) != Some(PEER_SEND) {
        return error_frame(&id, "method_not_found", "this socket answers session/peer/send");
    }
    let params = request.get("params").cloned().unwrap_or(Value::Null);
    let target = match target_of(&params) {
        Ok(target) => target.to_owned(),
        Err(error) => return error_frame(&id, "invalid_params", &error.message),
    };
    if target != sid {
        return error_frame(&id, "not_found", "this socket answers another session");
    }
    let Some(text) = params.get("text").and_then(Value::as_str) else {
        return error_frame(&id, "invalid_params", "session/peer/send: missing text");
    };
    // `delivery: "steer"` is ours (the bridge's): a busy session takes the text
    // into its running turn instead of holding it for the next one. The
    // protocol's own values keep their meaning — `start_turn` queues while the
    // session is busy, `queue` always queues.
    let steer = params.get("delivery").and_then(Value::as_str) == Some("steer");
    deliver_locally(text, steer, sid, &params, &id, command_tx).await
}

/// The enqueue itself: the answer waits for the reducer to take the message,
/// inside the window the sender allowed.
async fn deliver_locally(
    text: &str,
    steer: bool,
    sid: &str,
    params: &Value,
    id: &Value,
    command_tx: &mpsc::Sender<CommandEvent>,
) -> Value {
    let (reply_tx, reply_rx) = oneshot::channel();
    let message = CommandEvent::PeerSend {
        text: text.to_owned(),
        steer,
        reply: reply_tx,
    };
    if command_tx.send(message).await.is_err() {
        return error_frame(id, "internal_error", "the session accepts no messages");
    }
    let window = tokio::time::Duration::from_millis(deliver::delivery_window_ms(params));
    match tokio::time::timeout(window, reply_rx).await {
        Ok(Ok(queued)) => result_frame(
            id,
            json!({"sessionId": sid, "queued": queued}),
        ),
        Ok(Err(_)) => error_frame(id, "internal_error", "the session stopped before taking it"),
        Err(_) => not_delivered_frame(id, "the session did not take the message in time"),
    }
}

/// Bind this session's socket, replacing a stale one and never two at once.
fn bind(sid: &str) -> Option<UnixListener> {
    let Some(path) = socket_path(sid) else {
        tracing::warn!(%sid, "peer socket: no Vibe home to derive a path from");
        return None;
    };
    if path.exists() {
        match std::os::unix::net::UnixStream::connect(&path) {
            Ok(_) => return None,
            Err(_) => {
                let _ = std::fs::remove_file(&path);
            }
        }
    }
    let listener = match UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::warn!(%error, %sid, "peer socket bind failed");
            return None;
        }
    };
    let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    tracing::debug!(%sid, "peer socket listening");
    Some(listener)
}
