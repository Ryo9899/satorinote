use adapter::repository::note::InMemoryNoteStore;
use kernel::model::note::EditorState;
use kernel::repository::note::NoteStore;
use rand::{self, seq::IndexedRandom};
use std::sync::Arc;
use tokio::sync::{Mutex, broadcast};

#[derive(Clone)]
pub struct AppRegistry {
    note_store: Arc<dyn NoteStore>,
    sender: broadcast::Sender<String>,
    editor_state: Arc<Mutex<Option<EditorState>>>,
    connected_names: Arc<Mutex<Vec<String>>>,
}

impl Default for AppRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl AppRegistry {
    pub fn new() -> Self {
        let note_store = Arc::new(InMemoryNoteStore::new());
        let (sender, _) = broadcast::channel::<String>(16);
        let editor_state = Arc::new(Mutex::new(None));
        let connected_names: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        Self {
            note_store,
            sender,
            editor_state,
            connected_names,
        }
    }

    pub fn note_store(&self) -> Arc<dyn NoteStore> {
        self.note_store.clone()
    }

    pub fn sender(&self) -> broadcast::Sender<String> {
        self.sender.clone()
    }

    pub fn editor_state(&self) -> Arc<Mutex<Option<EditorState>>> {
        self.editor_state.clone()
    }

    pub fn connected_names(&self) -> Arc<Mutex<Vec<String>>> {
        self.connected_names.clone()
    }

    /// 接続開始した名前をリストに追加
    pub async fn assign_name(&self) -> String {
        let mut guard = self.connected_names.lock().await;
        let name = get_random_name(&guard);
        guard.push(name.clone());
        name
    }

    /// 切断された名前をリストから削除
    pub async fn remove_connected_name(&self, name: &str) {
        let mut guard = self.connected_names.lock().await;
        if let Some(index) = guard.iter().position(|x| x == name) {
            guard.remove(index);
        }
    }
}

const NAMES: [&str; 18] = [
    "カブト",
    "クワガタ",
    "トカゲモドキ",
    "アマガエル",
    "クマノミ",
    "コチドリ",
    "キヌゲネズミ",
    "メダカ",
    "シロチョウ",
    "イナゴ",
    "タマムシ",
    "スナメリ",
    "ハクビシン",
    "イノシシ",
    "テナガザル",
    "スズメ",
    "ボーイ",
    "ガール",
];

/// 名前を生成
fn get_random_name(used: &[String]) -> String {
    let rest = NAMES
        .iter()
        .filter(|&&name| !used.contains(&name.to_string()))
        .collect::<Vec<_>>();
    rest.choose(&mut rand::rng())
        .map(|r| format!("匿名{r}"))
        .unwrap_or(String::from("匿名？"))
}
