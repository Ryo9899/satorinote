pub mod event;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct Note {
    pub content: String,
}

/// クライアントから受け取るメッセージ
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum InboundMessage {
    Editing,                  // 自分が編集中
    Content { text: String }, // 自分が書き終えたテキストを受け取る
}

/// クライアントに送るメッセージ
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum OutboundMessage {
    Editing { name: String },  // 編集中の人がいる
    Content { text: String },  // 編集が完了したので中身を送る
    Released,                  // 編集権が空いた
    Assigned { name: String }, // 接続直後に自分の名前を教えるため
}

/// 編集権を持つ人
pub struct EditorState {
    pub name: String,
}
