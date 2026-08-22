use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::any,
};
use futures_util::{
    SinkExt,
    stream::{SplitSink, SplitStream, StreamExt},
};
use kernel::model::note::{EditorState, InboundMessage, OutboundMessage, event::UpdateContent};
use registry::AppRegistry;
use tokio::sync::broadcast;

enum Flow {
    Continue,
    Break,
}

pub fn build_note_routers() -> Router<AppRegistry> {
    let routers = Router::new().route("/", any(handler));
    Router::new().nest("/note", routers)
}

async fn handler(ws: WebSocketUpgrade, State(registry): State<AppRegistry>) -> Response {
    ws.on_upgrade(|socket| handle_socket(socket, registry))
}

async fn handle_socket(socket: WebSocket, registry: AppRegistry) {
    let (mut sink, stream) = socket.split();
    let Ok(note) = registry.note_store().get_content().await else {
        tracing::error!("failed to get initial message.");
        return;
    };
    let content = serde_json::to_string(&OutboundMessage::Content { text: note.content })
        .expect("failed to serialize content.");
    let Ok(_) = sink.send(Message::Text(content.into())).await else {
        return;
    };

    let my_name = registry.assign_name().await;
    let name = serde_json::to_string(&OutboundMessage::Assigned {
        name: my_name.clone(),
    })
    .expect("failed to serialize content.");
    let Ok(_) = sink.send(Message::Text(name.into())).await else {
        return;
    };

    let tx = registry.sender();
    let rx = tx.subscribe();
    tokio::spawn(handle_connection(sink, stream, tx, rx, registry, my_name));
}

/// 接続を管理
/// タスクリーク防止のため、下記を `select!` で一元管理
/// - クライアントからの受信（`stream`）
/// - ブロードキャストの受信（`rx`）※他クライアントの編集内容を自分に送る側
async fn handle_connection(
    mut sink: SplitSink<WebSocket, Message>,
    mut stream: SplitStream<WebSocket>,
    tx: broadcast::Sender<String>,
    mut rx: broadcast::Receiver<String>,
    registry: AppRegistry,
    my_name: String,
) {
    tracing::info!("接続開始: {my_name}");
    loop {
        tokio::select! {
            // クライアントから受信（WebSocket -> Broadcast）
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        match handle_client_message(text.to_string(), &tx, &registry, &my_name).await {
                            Flow::Break => break,
                            Flow::Continue => {}
                        }
                    }
                    _ => break, // 切断・パース不能な形式・エラー
                }
            }
            // ブロードキャストから受信（Broadcast -> WebSocket）
            recv = rx.recv() => {
                match recv {
                    Ok(msg) => {
                        if sink.send(Message::Text(msg.into())).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        }
    }
    tracing::info!("接続終了: {my_name}");
    // 受信・送信処理が止まっているためクリーンアップ処理
    registry.remove_connected_name(&my_name).await;
    let editor_arc = registry.editor_state();
    let mut editor = editor_arc.lock().await;
    if let Some(state) = editor.as_ref()
        && state.name == my_name
    {
        editor.take();
        let _ = tx.send(serde_json::to_string(&OutboundMessage::Released).unwrap());
    }
}

/// クライアントのメッセージを処理
async fn handle_client_message(
    text: String,
    tx: &broadcast::Sender<String>,
    registry: &AppRegistry,
    my_name: &str,
) -> Flow {
    match serde_json::from_str::<InboundMessage>(&text) {
        // クライアントが書き終えたテキストを送信したとき
        Ok(InboundMessage::Content { text }) => {
            let event = UpdateContent {
                content: text.clone(),
            };
            let editor_arc = registry.editor_state();
            let mut editor = editor_arc.lock().await;
            if !is_current_editor(editor.as_ref(), my_name) {
                return Flow::Continue;
            }

            if registry.note_store().update_content(event).await.is_err() {
                return Flow::Break;
            }

            editor.take();
            if tx
                .send(serde_json::to_string(&OutboundMessage::Released).unwrap())
                .is_err()
            {
                return Flow::Break;
            }

            if tx
                .send(serde_json::to_string(&OutboundMessage::Content { text }).unwrap())
                .is_err()
            {
                return Flow::Break;
            }
            Flow::Continue
        }
        // クライアントが編集中のとき
        Ok(InboundMessage::Editing) => {
            let editor_arc = registry.editor_state();
            let mut editor = editor_arc.lock().await;
            if editor.is_none() {
                let editor_state = EditorState {
                    name: my_name.to_string(),
                };
                *editor = Some(editor_state);
                let msg = serde_json::to_string(&OutboundMessage::Editing {
                    name: my_name.to_string(),
                })
                .unwrap();
                if tx.send(msg).is_err() {
                    return Flow::Break;
                }
            }
            // 編集者が他人のときは何もしない
            Flow::Continue
        }
        Err(_) => Flow::Break,
    }
}

/// 送信者が現在の編集権保持者か確認
fn is_current_editor(editor: Option<&EditorState>, my_name: &str) -> bool {
    match editor {
        Some(state) => state.name == my_name,
        None => false,
    }
}
