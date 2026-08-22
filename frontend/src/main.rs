use dioxus::{core::Task, logger::tracing, prelude::*};
use futures_channel::mpsc::UnboundedSender;
use futures_util::{SinkExt, StreamExt};
use gloo_net::websocket::{Message, futures::WebSocket};
use kernel::model::note::{InboundMessage, OutboundMessage};
use pulldown_cmark::Parser;
use std::time::Duration;

const FAVICON: Asset = asset!("/assets/favicon.ico");
const MAIN_CSS: Asset = asset!("/assets/main.css");

fn main() {
    dioxus::launch(App);
}

#[component]
fn App() -> Element {
    rsx! {
        document::Link { rel: "icon", href: FAVICON }
        document::Link { rel: "stylesheet", href: MAIN_CSS }
        Memo {}

    }
}

#[component]
fn Memo() -> Element {
    let mut synced_text = use_signal(String::new); // プレビュー側（サーバーで確定済み）
    let mut draft_text = use_signal(String::new); // 編集内容（textarea の中身）
    let mut msg_tx: Signal<Option<UnboundedSender<Message>>> = use_signal(|| None); // WebSocket の送信専用
    let mut debounce_task: Signal<Option<Task>> = use_signal(|| None); // デバウンス用 spawn タスクのハンドル。新しい入力がある場合、これで前のタスクをキャンセルする
    let mut my_name = use_signal(String::new);
    let mut editor_name: Signal<Option<String>> = use_signal(|| None);
    let mut requesting_lock = use_signal(|| false); // Editing 送信に関するフラグ

    use_future(move || async move {
        loop {
            match WebSocket::open("ws://127.0.0.1:8080/note") {
                Ok(ws) => {
                    tracing::info!("connected");
                    let (mut sink, mut stream) = ws.split();
                    let (tx, mut rx) = futures_channel::mpsc::unbounded();
                    msg_tx.set(Some(tx)); // 送信機は外部からも使えるようにする
                    spawn(async move {
                        while let Some(msg) = rx.next().await {
                            if sink.send(msg).await.is_err() {
                                break;
                            }
                        }
                    });
                    while let Some(msg) = stream.next().await {
                        if let Ok(Message::Text(json)) = msg {
                            if let Ok(json_text) = serde_json::from_str::<OutboundMessage>(&json) {
                                match json_text {
                                    OutboundMessage::Content { text: new_text } => {
                                        synced_text.set(new_text.clone());
                                        draft_text.set(new_text);
                                    }
                                    OutboundMessage::Editing { name } => {
                                        editor_name.set(Some(name));
                                    }
                                    OutboundMessage::Released => {
                                        editor_name.set(None);
                                    }
                                    OutboundMessage::Assigned { name } => {
                                        my_name.set(name);
                                    }
                                }
                            } else {
                                tracing::warn!("deserialize failed");
                            }
                        }
                    }
                }
                Err(_) => {
                    tracing::info!("failed to connect");
                }
            }
            editor_name.set(None);
            msg_tx.set(None);
            gloo_timers::future::sleep(Duration::from_millis(3000)).await;
        }
    });

    let html = use_memo(move || {
        let temp_text = synced_text.read();
        let parser = Parser::new(&temp_text);
        let mut html_buf = String::new();
        pulldown_cmark::html::push_html(&mut html_buf, parser);
        ammonia::clean(&html_buf)
    });
    rsx! {
        div { id: "body", display: "flex",
            div { id: "editor-wrapper", position: "relative",
                if is_locked_by_other(&my_name(), editor_name().as_deref()) {
                    div { id: "overlay", "{editor_name().unwrap_or_default()}さんが編集中..." }
                }
                textarea {
                    id: "editor",
                    flex: "1",
                    value: draft_text,
                    disabled: is_locked_by_other(&my_name(), editor_name().as_deref()),
                    oninput: move |evt| {
                        draft_text.set(evt.value());

                        if editor_name().is_none() && !requesting_lock() {
                            requesting_lock.set(true);
                            let inbound = InboundMessage::Editing;
                            let json_text = serde_json::to_string(&inbound).unwrap();

                            if let Some(tx) = msg_tx()
                                && tx.unbounded_send(Message::Text(json_text)).is_err()
                            {
                                tracing::warn!("send failed");
                            }
                            requesting_lock.set(false);
                        }

                        if let Some(t) = debounce_task() {
                            t.cancel();
                        }
                        let task = spawn(async move {
                            gloo_timers::future::sleep(Duration::from_millis(1000)).await;
                            // （破棄されず sleep を抜けた場合のみ、先の処理が実行される）
                            let inbound = InboundMessage::Content {
                                text: draft_text(),
                            };
                            let json_text = serde_json::to_string(&inbound).unwrap();
                            if let Some(tx) = msg_tx()
                                && tx.unbounded_send(Message::Text(json_text)).is_err()
                            {
                                tracing::warn!("send failed");
                            }
                        });
                        debounce_task.set(Some(task));
                    },
                }
            }
            div { id: "preview", flex: "1", dangerous_inner_html: html }
        }
    }
}

/// 編集者が自分かどうかの判定
fn is_me_editing(my_name: &str, editor_name: Option<&str>) -> bool {
    match editor_name {
        Some(editor) => my_name == editor,
        None => false,
    }
}

/// 他の人によってロックされているかの判定
fn is_locked_by_other(my_name: &str, editor_name: Option<&str>) -> bool {
    editor_name.is_some() && !is_me_editing(my_name, editor_name)
}
