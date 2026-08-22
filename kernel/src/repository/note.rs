use crate::model::note::{Note, event::UpdateContent};
use async_trait::async_trait;
use shared::AppResult;

#[async_trait]
pub trait NoteStore: Send + Sync {
    /// ノート内容を取得
    async fn get_content(&self) -> AppResult<Note>;

    /// ノートを更新
    async fn update_content(&self, event: UpdateContent) -> AppResult<()>;
}
