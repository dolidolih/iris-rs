//! Chat room model with lazy-cached type lookup and modern Iris helpers.

use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::api::{IrisApi, MessagePage, RoomMember, RoomMessagesQuery};
use crate::error::Result;

/// Normalized KakaoTalk chat room type bridging KakaoDB wire codes (`"OM"`, `"OD"`, `"MultiChat"`, ...)
/// and KakaoLink picker room types (`"OpenMultiChat"`, `"OpenDirectChat"`, ...).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RoomType {
    /// OpenChat group room (`"OM"` / `"OpenMultiChat"`).
    OpenMultiChat,
    /// OpenChat 1:1 room (`"OD"` / `"OpenDirectChat"`).
    OpenDirectChat,
    /// Standard group chat (`"MultiChat"`).
    MultiChat,
    /// Standard 1:1 chat (`"DirectChat"`).
    DirectChat,
    /// KakaoTalk Channel / PlusFriend chat (`"PlusChat"`).
    PlusChat,
    /// Chat with self (`"MemoChat"`).
    MemoChat,
    /// Any other unrecognized wire string.
    Other(String),
}

impl RoomType {
    /// Parse a room type string from KakaoDB (`chat_rooms.type`), Iris `/rooms`, or KakaoLink.
    pub fn from_wire(raw: &str) -> Self {
        match raw.trim() {
            "OM" | "OpenMultiChat" => Self::OpenMultiChat,
            "OD" | "OpenDirectChat" => Self::OpenDirectChat,
            "MultiChat" => Self::MultiChat,
            "DirectChat" => Self::DirectChat,
            "PlusChat" => Self::PlusChat,
            "MemoChat" => Self::MemoChat,
            other => Self::Other(other.to_owned()),
        }
    }

    /// Canonical KakaoDB `chat_rooms.type` wire string.
    pub fn as_db_str(&self) -> &str {
        match self {
            Self::OpenMultiChat => "OM",
            Self::OpenDirectChat => "OD",
            Self::MultiChat => "MultiChat",
            Self::DirectChat => "DirectChat",
            Self::PlusChat => "PlusChat",
            Self::MemoChat => "MemoChat",
            Self::Other(s) => s.as_str(),
        }
    }

    /// Returns `true` if `raw` normalizes to the same [`RoomType`] (e.g. `"OM"` matches `"OpenMultiChat"`).
    pub fn matches_wire(&self, raw: &str) -> bool {
        Self::from_wire(raw) == *self
    }

    /// Returns `true` for OpenChat rooms (`OpenMultiChat` or `OpenDirectChat`).
    pub const fn is_openchat(&self) -> bool {
        matches!(self, Self::OpenMultiChat | Self::OpenDirectChat)
    }
}

impl fmt::Display for RoomType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_db_str())
    }
}

impl From<&str> for RoomType {
    fn from(value: &str) -> Self {
        Self::from_wire(value)
    }
}

impl From<RoomType> for String {
    fn from(value: RoomType) -> Self {
        value.as_db_str().to_owned()
    }
}

/// A KakaoTalk chat room.
#[derive(Debug, Clone)]
pub struct Room {
    /// Chat room ID (`chat_rooms.id`).
    pub id: i64,
    /// Chat room display name (for 1:1 chats, the other user's name).
    pub name: String,
    api: IrisApi,
    room_type: Arc<OnceCell<Option<String>>>,
}

impl Room {
    pub(crate) fn new(id: i64, name: String, api: IrisApi) -> Self {
        Self {
            id,
            name,
            api,
            room_type: Arc::new(OnceCell::new()),
        }
    }

    /// Lazy-cached chat room type (e.g. `"MultiChat"`, `"DirectChat"`, `"OM"`).
    ///
    /// Queries `SELECT type FROM db1.chat_rooms WHERE id = ?` via Iris `/query`,
    /// mirroring `Room.type` in `irispy-client`. Transient transport errors are not permanently cached.
    pub async fn room_type(&self) -> Option<&str> {
        self.room_type
            .get_or_try_init(|| async {
                match self
                    .api
                    .query(
                        "SELECT type FROM db1.chat_rooms WHERE id = ? LIMIT 1",
                        vec![json!(self.id)],
                    )
                    .await
                {
                    Ok(rows) => {
                        let rt = rows
                            .first()
                            .and_then(|row| row.get("type"))
                            .and_then(|v| v.clone());
                        Ok(rt)
                    }
                    Err(err) => {
                        tracing::debug!(
                            room_id = self.id,
                            %err,
                            "Room::room_type query failed; will retry on next call"
                        );
                        Err(())
                    }
                }
            })
            .await
            .ok()
            .and_then(|opt| opt.as_deref())
    }

    /// Lazy-cached normalized [`RoomType`] enum (`OpenMultiChat`, `MultiChat`, `DirectChat`, etc.).
    pub async fn room_type_enum(&self) -> Option<RoomType> {
        self.room_type().await.map(RoomType::from_wire)
    }

    /// Fetch full room metadata (`GET /room/{id}`, Iris v0.36+).
    pub async fn meta(&self) -> Result<Option<Value>> {
        self.api.get_room_meta(self.id).await
    }

    /// List room members (`GET /room/{id}/members`, Iris v0.36+).
    pub async fn members(&self) -> Result<Vec<RoomMember>> {
        self.api.get_room_members(self.id).await
    }

    /// Fetch open-chat link metadata for this room (`GET /room/{id}/links`, Iris v0.36+).
    pub async fn links(&self) -> Result<Option<Value>> {
        self.api.get_room_links(self.id).await
    }

    /// Fetch paginated messages in this room (`GET /chat/{id}/messages`, Iris v0.36+).
    pub async fn messages(&self, query: &RoomMessagesQuery) -> Result<MessagePage> {
        self.api.get_room_messages(self.id, query).await
    }
}
