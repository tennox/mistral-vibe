//! The peer-send surface: capability on the wire, socket path, delivery window, and the app-server-facing refusal when nothing listens.

use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::sync::mpsc;
use vibe_rs::peer::{self, deliver};
use vibe_rs::server::{
    callback, server_method, ActiveSession, ClientCapabilities, Pending, CALLBACK_KINDS,
};

/// A session id nothing answers on: the relay must refuse instead of hanging.
const UNLISTENED: &str = "peer-send-test-no-session";

#[test]
fn session_peers_is_advertised_on_the_wire() {
    let capabilities = ClientCapabilities {
        callback_kinds: CALLBACK_KINDS.iter().map(|k| (*k).into()).collect(),
        session_peers: true,
        ..Default::default()
    };
    let value = serde_json::to_value(capabilities).unwrap();
    assert_eq!(value["sessionPeers"], json!(true));
}

#[test]
fn the_socket_sits_next_to_the_session_lock() {
    let home = std::path::Path::new("/home/test/.vibe");
    assert_eq!(
        peer::socket_path_in(home, "0123abcd-ef"),
        home.join("logs/session/active/0123abcd-ef.sock")
    );
}

#[test]
fn the_delivery_window_comes_from_deliver_within_ms() {
    assert_eq!(deliver::delivery_window_ms(&json!({})), 20_000);
    assert_eq!(
        deliver::delivery_window_ms(&json!({"deliverWithinMs": 1500})),
        1500
    );
    assert_eq!(
        deliver::delivery_window_ms(&json!({"deliverWithinMs": 0})),
        20_000
    );
}

#[test]
fn a_peer_send_needs_its_target() {
    assert!(deliver::target_of(&json!({})).is_err());
    assert_eq!(
        deliver::target_of(&json!({"targetSessionId": "session-a"})).unwrap(),
        "session-a"
    );
}

#[test]
fn an_answer_keeps_the_target_refusal_reason() {
    let refusal = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": "conflict",
            "message": "the session is gone",
            "data": {"reason": peer::NOT_DELIVERED},
        }
    });
    let error = deliver::read_answer(&refusal.to_string()).unwrap_err();
    assert_eq!(error.code(), "conflict");
    assert_eq!(error.data, Some(json!({"reason": peer::NOT_DELIVERED})));

    let result = json!({"jsonrpc": "2.0", "id": 1, "result": {"queued": false}});
    let answer = deliver::read_answer(&result.to_string()).unwrap();
    assert_eq!(answer["queued"], json!(false));
}

#[tokio::test]
async fn a_peer_send_with_no_listener_is_refused_in_time() {
    let (notification_tx, _notifications) = mpsc::channel(1);
    let (writer_tx, mut writer) = mpsc::unbounded_channel();
    let pending = Pending::default();
    let active_session: ActiveSession = Arc::new(Mutex::new(None));
    let next_request_id = AtomicU64::new(1);

    let forwarded = callback::handle_server_request(
        42,
        server_method::SESSION_PEER_SEND,
        Some(json!({"targetSessionId": UNLISTENED, "text": "hello"})),
        callback::DenyWiring {
            pending: &pending,
            notif_tx: &notification_tx,
            to_writer: &writer_tx,
            next_request_id: &next_request_id,
            active_session: &active_session,
        },
        false,
    )
    .await;
    // Answered off the reader: no notification is forwarded to the UI.
    assert!(forwarded.is_none());

    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), writer.recv())
        .await
        .expect("the relay answers")
        .expect("a frame");
    let answer: Value = serde_json::from_str(&frame.expect("text frame")).unwrap();
    assert_eq!(answer["id"], json!(42));
    assert_eq!(answer["error"]["code"], json!("conflict"));
    assert_eq!(answer["error"]["data"]["reason"], json!(peer::NOT_DELIVERED));
}
