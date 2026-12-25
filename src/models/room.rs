//! Chat room model with lazy-cached type lookup and modern Iris helpers.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::api::{IrisApi, MessagePage, RoomMember, RoomMessagesQuery};
use crate::error::Result;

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
