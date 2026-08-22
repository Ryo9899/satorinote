use async_trait::async_trait;
use kernel::model::note::Note;
use kernel::model::note::event::UpdateContent;
use kernel::repository::note::NoteStore;
use shared::AppResult;
use std::sync::{Arc, RwLock};

pub struct InMemoryNoteStore {
    pub note: Arc<RwLock<Note>>,
}

#[async_trait]
impl NoteStore for InMemoryNoteStore {
    async fn get_content(&self) -> AppResult<Note> {
        let guard = self.note.read().expect("RwLock poisoned");
        Ok(guard.clone())
    }

    async fn update_content(&self, event: UpdateContent) -> AppResult<()> {
        let mut guard = self.note.write().expect("RwLock poisoned");
        *guard = Note {
            content: event.content,
        };
        Ok(())
    }
}

impl Default for InMemoryNoteStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryNoteStore {
    pub fn new() -> Self {
        let note = Arc::new(RwLock::new(Note {
            content: "".to_string(),
        }));
        Self { note }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_get_content() {
        let note = Note {
            content: "".to_string(),
        };
        let store = InMemoryNoteStore {
            note: Arc::new(RwLock::new(note)),
        };
        let new_note = store.get_content().await.unwrap();
        assert_eq!(new_note.content, "")
    }

    #[tokio::test]
    async fn test_update_content() {
        let note = Note {
            content: "".to_string(),
        };
        let store = InMemoryNoteStore {
            note: Arc::new(RwLock::new(note)),
        };
        let event = UpdateContent {
            content: "hello!".to_string(),
        };
        store.update_content(event).await.unwrap();
        let new_note = store.get_content().await.unwrap();
        assert_eq!(new_note.content, "hello!")
    }
}
