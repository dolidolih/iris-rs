//! Typed KakaoTalk Android (26.10.1+) database schema hints and safe query helpers.
//!
//! # Why This Module Exists
//! Iris exposes KakaoTalk's SQLite files over `POST /query` using an in-memory connection with:
//! - `db1` = `KakaoTalk.db` (`chat_logs`, `chat_rooms`, `chat_threads`, `warehouse_info`, ...)
//! - `db2` = `KakaoTalk2.db` (`open_link`, `open_profile`, `open_chat_member`, `chat_log_meta`, ...)
//! - `db3` = `multi_profile_database.db` (`multi_profiles`, `multi_profile_designated`, `ddays`)
//!
//! Two classic pitfalls when writing raw SQL for Iris:
//! 1. **Auto-decryption requires metadata columns**: `db1.chat_logs` only auto-decrypts `message`
//!    and `attachment` when `user_id` AND `v` are selected; `db2.open_chat_member` only
//!    auto-decrypts `nickname`/avatar URLs when `enc` is selected.
//! 2. **KakaoTalk 26.7.2+ / 26.10.1 removed `db2.friends`**: Friend names/avatars moved to
//!    SQLCipher `crypto_user_database` (use `api.get_user(id)` / `api.get_user_name(id)`), and
//!    full-text search lives in `crypto_database` (use `api.search(...)`).
//!
//! [`KakaoDb`] (accessible via `ctx.db()`, `app.db()`, or `api.db()`) provides typed,
//! decryption-safe helpers plus live schema introspection (`attached_databases`, `tables`,
//! `table_columns`).

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::api::{IrisApi, QueryRow};
use crate::error::Result;
use crate::models::{MemberType, MessageType};

/// Embedded KakaoTalk 26.10.1 + Iris DB schema handbook (`docs/kakao_db_schema.md`).
pub const KAKAO_DB_SCHEMA_MD: &str = include_str!("../docs/kakao_db_schema.md");

/// Schema-qualified KakaoTalk SQLite table names verified on KakaoTalk Android 26.10.1.
pub mod tables {
    // ── db1 (KakaoTalk.db) ─────────────────────────────────────────────────────
    /// Chat message rows (`_id`, `id` snowflake, `type`, `chat_id`, `user_id`, `message`, `attachment`, `v`, ...).
    pub const CHAT_LOGS: &str = "db1.chat_logs";
    /// Chat room rows (`id`, `type`, `active_member_ids`, `active_members_count`, `link_id`, `meta`, `private_meta`, ...).
    pub const CHAT_ROOMS: &str = "db1.chat_rooms";
    /// Message threads (`chat_id`, `thread_id`, `last_chat_log_id`, `count`, ...).
    pub const CHAT_THREADS: &str = "db1.chat_threads";
    /// Outgoing message sending queue.
    pub const CHAT_SENDING_LOGS: &str = "db1.chat_sending_logs";
    /// Talk drawer / warehouse metadata (`chat_id`, `name`, `host_id`, `accessible_log_id`, ...).
    pub const WAREHOUSE_INFO: &str = "db1.warehouse_info";
    /// Inactive room info.
    pub const INACTIVE_CHAT_ROOM_INFO: &str = "db1.inactive_chat_room_info";

    // ── db2 (KakaoTalk2.db) ────────────────────────────────────────────────────
    /// OpenChat link metadata (`id` = `link_id`, `name`, `url`, `image_url`, `member_limit`, `description`, ...).
    pub const OPEN_LINK: &str = "db2.open_link";
    /// Bot account's own OpenChat profiles (`link_id` PK, `user_id`, `link_member_type`, `nickname`, ...).
    pub const OPEN_PROFILE: &str = "db2.open_profile";
    /// OpenChat members (`link_id`, `user_id`, `link_member_type`, `nickname`, `profile_image_url`, `privilege`, `enc`).
    pub const OPEN_CHAT_MEMBER: &str = "db2.open_chat_member";
    /// Per-message metadata including emoji reactions (`type = 2`, joined on snowflake `log_id = chat_logs.id`).
    pub const CHAT_LOG_META: &str = "db2.chat_log_meta";
    /// Bookmarked chat logs.
    pub const CHAT_LOG_BOOKMARKS: &str = "db2.chat_log_bookmarks";
    /// OpenChat bot command definitions.
    pub const OPENCHAT_BOT_COMMAND: &str = "db2.openchat_bot_command";
    /// Recommended friends (fallback profile store).
    pub const RECOMMENDED_FRIENDS: &str = "db2.recommended_friends";
    /// Shared URL history.
    pub const URL_LOG: &str = "db2.url_log";
    /// Recently sent files.
    pub const RECENT_SENT_FILE: &str = "db2.recent_sent_file";
    /// Talk board notices.
    pub const TALK_BOARD_NOTICES: &str = "db2.talk_board_notices";
    /// Call history log.
    pub const CALL_LOG: &str = "db2.call_log";
    /// Emoticon usage / favorites.
    pub const FAVORITE_EMOTICONS: &str = "db2.favorite_emoticons";
    pub const RECENTLY_EMOTICONS: &str = "db2.recently_emoticons";
    pub const RECENTLY_REACTIONS: &str = "db2.recently_reactions";

    // ── db3 (multi_profile_database.db) ────────────────────────────────────────
    pub const MULTI_PROFILES: &str = "db3.multi_profiles";
    pub const MULTI_PROFILE_DESIGNATED: &str = "db3.multi_profile_designated";
    pub const DDAYS: &str = "db3.ddays";
}

/// Column name constants for core KakaoTalk tables.
pub mod cols {
    pub mod chat_logs {
        pub const ROW_ID: &str = "_id";
        pub const ID: &str = "id";
        pub const TYPE: &str = "type";
        pub const CHAT_ID: &str = "chat_id";
        pub const THREAD_ID: &str = "thread_id";
        pub const SCOPE: &str = "scope";
        pub const USER_ID: &str = "user_id";
        pub const MESSAGE: &str = "message";
        pub const ATTACHMENT: &str = "attachment";
        pub const CREATED_AT: &str = "created_at";
        pub const DELETED_AT: &str = "deleted_at";
        pub const CLIENT_MESSAGE_ID: &str = "client_message_id";
        pub const PREV_ID: &str = "prev_id";
        pub const REFERER: &str = "referer";
        pub const SUPPLEMENT: &str = "supplement";
        pub const V: &str = "v";
    }

    pub mod chat_rooms {
        pub const ID: &str = "id";
        pub const TYPE: &str = "type";
        pub const MEMBERS: &str = "members";
        pub const ACTIVE_MEMBER_IDS: &str = "active_member_ids";
        pub const ACTIVE_MEMBERS_COUNT: &str = "active_members_count";
        pub const LAST_LOG_ID: &str = "last_log_id";
        pub const LAST_MESSAGE: &str = "last_message";
        pub const LAST_UPDATED_AT: &str = "last_updated_at";
        pub const UNREAD_COUNT: &str = "unread_count";
        pub const WATERMARKS: &str = "watermarks";
        pub const META: &str = "meta";
        pub const PRIVATE_META: &str = "private_meta";
        pub const LINK_ID: &str = "link_id";
        pub const MOIM_META: &str = "moim_meta";
        pub const BLINDED_MEMBER_IDS: &str = "blinded_member_ids";
        pub const MUTE_UNTIL_AT: &str = "mute_until_at";
        pub const LAST_JOINED_LOG_ID: &str = "last_joined_log_id";
    }

    pub mod open_chat_member {
        pub const LINK_ID: &str = "link_id";
        pub const USER_ID: &str = "user_id";
        pub const LINK_MEMBER_TYPE: &str = "link_member_type";
        pub const NICKNAME: &str = "nickname";
        pub const PROFILE_IMAGE_URL: &str = "profile_image_url";
        pub const ORIGINAL_PROFILE_IMAGE_URL: &str = "original_profile_image_url";
        pub const INVOLVED_CHAT_ID: &str = "involved_chat_id";
        pub const PRIVILEGE: &str = "privilege";
        pub const ENC: &str = "enc";
    }
}

/// Decrypted row from `db1.chat_logs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatLogRecord {
    pub row_id: i64,
    /// Snowflake `log_id` (`chat_logs.id`).
    pub id: i64,
    pub msg_type: i32,
    pub chat_id: i64,
    pub user_id: i64,
    pub message: String,
    pub attachment: Value,
    pub created_at: i64,
    pub deleted_at: i64,
    pub prev_id: Option<i64>,
    pub thread_id: Option<i64>,
    pub v: Value,
}

impl ChatLogRecord {
    pub const fn base_type(&self) -> i32 {
        MessageType::base_type(self.msg_type)
    }

    pub const fn is_openchat(&self) -> bool {
        MessageType::is_openchat(self.msg_type)
    }

    pub fn origin(&self) -> &str {
        self.v.get("origin").and_then(Value::as_str).unwrap_or("")
    }

    pub fn type_name(&self) -> &'static str {
        MessageType::classify(self.msg_type, self.origin())
    }

    pub fn is_mine(&self) -> bool {
        self.v
            .get("isMine")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    fn from_row(row: &QueryRow) -> Self {
        let v = parse_json_opt(get_str(row, "v"));
        let attachment = parse_json_opt(get_str(row, "attachment"));
        Self {
            row_id: get_i64(row, "_id").unwrap_or(0),
            id: get_i64(row, "id").unwrap_or(0),
            msg_type: get_i64(row, "type").unwrap_or(0) as i32,
            chat_id: get_i64(row, "chat_id").unwrap_or(0),
            user_id: get_i64(row, "user_id").unwrap_or(0),
            message: get_str(row, "message").unwrap_or("").to_owned(),
            attachment,
            created_at: get_i64(row, "created_at").unwrap_or(0),
            deleted_at: get_i64(row, "deleted_at").unwrap_or(0),
            prev_id: get_i64(row, "prev_id").filter(|&n| n != 0),
            thread_id: get_i64(row, "thread_id").filter(|&n| n != 0),
            v,
        }
    }
}

/// Typed row from `db1.chat_rooms`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatRoomRecord {
    pub id: i64,
    /// `"DirectChat"`, `"MultiChat"`, `"OM"`, `"OD"`, `"PlusChat"`, `"MemoChat"`, etc.
    pub room_type: String,
    /// Parsed `active_member_ids` JSON array (non-self member IDs).
    pub active_member_ids: Vec<i64>,
    /// Total active members including this bot account.
    pub active_members_count: i32,
    pub last_log_id: Option<i64>,
    pub last_updated_at: i64,
    pub unread_count: i32,
    /// OpenChat `link_id` (`None` if null or `-1`).
    pub link_id: Option<i64>,
    /// Custom user-set room name from `private_meta.name`, if any.
    pub private_name: Option<String>,
    pub meta: Value,
    pub private_meta: Value,
    pub watermarks: Value,
}

impl ChatRoomRecord {
    fn from_row(row: &QueryRow) -> Self {
        let active_member_ids = get_str(row, "active_member_ids")
            .and_then(|s| serde_json::from_str::<Vec<i64>>(s).ok())
            .unwrap_or_default();
        let meta = parse_json_opt(get_str(row, "meta"));
        let private_meta = parse_json_opt(get_str(row, "private_meta"));
        let watermarks = parse_json_opt(get_str(row, "watermarks"));
        let private_name = private_meta
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let link_id = get_i64(row, "link_id").filter(|&id| id > 0);
        Self {
            id: get_i64(row, "id").unwrap_or(0),
            room_type: get_str(row, "type").unwrap_or("").to_owned(),
            active_member_ids,
            active_members_count: get_i64(row, "active_members_count").unwrap_or(0) as i32,
            last_log_id: get_i64(row, "last_log_id"),
            last_updated_at: get_i64(row, "last_updated_at").unwrap_or(0),
            unread_count: get_i64(row, "unread_count").unwrap_or(0) as i32,
            link_id,
            private_name,
            meta,
            private_meta,
            watermarks,
        }
    }
}

/// Typed row from `db1.chat_threads`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatThreadRecord {
    pub chat_id: i64,
    pub thread_id: i64,
    pub last_chat_log_id: i64,
    pub last_read_log_id: i64,
    pub count: i32,
    pub has_mention: bool,
    pub has_new: bool,
    pub is_participating: bool,
    pub alarm_enabled: bool,
}

impl ChatThreadRecord {
    fn from_row(row: &QueryRow) -> Self {
        Self {
            chat_id: get_i64(row, "chat_id").unwrap_or(0),
            thread_id: get_i64(row, "thread_id").unwrap_or(0),
            last_chat_log_id: get_i64(row, "last_chat_log_id").unwrap_or(0),
            last_read_log_id: get_i64(row, "last_read_log_id").unwrap_or(0),
            count: get_i64(row, "count").unwrap_or(0) as i32,
            has_mention: get_i64(row, "has_mention").unwrap_or(0) != 0,
            has_new: get_i64(row, "has_new").unwrap_or(0) != 0,
            is_participating: get_i64(row, "is_participating").unwrap_or(0) != 0,
            alarm_enabled: get_i64(row, "alarm_enabled").unwrap_or(0) != 0,
        }
    }
}

/// Typed row from `db2.open_link`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenLinkRecord {
    pub id: i64,
    pub user_id: i64,
    pub name: String,
    pub url: String,
    pub image_url: Option<String>,
    pub description: Option<String>,
    pub link_type: i32,
    pub member_limit: Option<i32>,
    pub searchable: bool,
    pub active: bool,
    pub expired: bool,
    pub created_at: i64,
}

impl OpenLinkRecord {
    fn from_row(row: &QueryRow) -> Self {
        Self {
            id: get_i64(row, "id").unwrap_or(0),
            user_id: get_i64(row, "user_id").unwrap_or(0),
            name: get_str(row, "name").unwrap_or("").to_owned(),
            url: get_str(row, "url").unwrap_or("").to_owned(),
            image_url: get_str(row, "image_url").map(ToOwned::to_owned),
            description: get_str(row, "description").map(ToOwned::to_owned),
            link_type: get_i64(row, "type").unwrap_or(0) as i32,
            member_limit: get_i64(row, "member_limit").map(|n| n as i32),
            searchable: get_i64(row, "searchable").unwrap_or(0) != 0,
            active: get_i64(row, "active").unwrap_or(1) != 0,
            expired: get_i64(row, "expired").unwrap_or(0) != 0,
            created_at: get_i64(row, "created_at").unwrap_or(0),
        }
    }
}

/// Bot's own OpenChat profile row from `db2.open_profile`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenProfileRecord {
    pub link_id: i64,
    pub user_id: i64,
    pub nickname: Option<String>,
    pub profile_image_url: Option<String>,
    pub original_profile_image_url: Option<String>,
    pub link_member_type: i32,
}

impl OpenProfileRecord {
    pub const fn member_type(&self) -> MemberType {
        MemberType::from_link_member_type(self.link_member_type)
    }

    fn from_row(row: &QueryRow) -> Self {
        Self {
            link_id: get_i64(row, "link_id").unwrap_or(0),
            user_id: get_i64(row, "user_id").unwrap_or(0),
            nickname: get_str(row, "nickname").map(ToOwned::to_owned),
            profile_image_url: get_str(row, "profile_image_url").map(ToOwned::to_owned),
            original_profile_image_url: get_str(row, "o_profile_image_url").map(ToOwned::to_owned),
            link_member_type: get_i64(row, "link_member_type").unwrap_or(0) as i32,
        }
    }
}

/// Auto-decrypted row from `db2.open_chat_member`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenChatMemberRecord {
    pub link_id: i64,
    pub user_id: i64,
    pub nickname: Option<String>,
    pub profile_image_url: Option<String>,
    pub original_profile_image_url: Option<String>,
    pub link_member_type: i32,
    pub privilege: Option<i64>,
}

impl OpenChatMemberRecord {
    pub const fn member_type(&self) -> MemberType {
        MemberType::from_link_member_type(self.link_member_type)
    }

    fn from_row(row: &QueryRow) -> Self {
        Self {
            link_id: get_i64(row, "link_id").unwrap_or(0),
            user_id: get_i64(row, "user_id").unwrap_or(0),
            nickname: get_str(row, "nickname").map(ToOwned::to_owned),
            profile_image_url: get_str(row, "profile_image_url").map(ToOwned::to_owned),
            original_profile_image_url: get_str(row, "original_profile_image_url")
                .map(ToOwned::to_owned),
            link_member_type: get_i64(row, "link_member_type").unwrap_or(0) as i32,
            privilege: get_i64(row, "privilege"),
        }
    }
}

/// Typed row from `db2.chat_log_meta` (`meta_type == 2` is emoji reactions).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatLogMetaRecord {
    pub chat_id: i64,
    pub log_id: i64,
    pub meta_type: i32,
    pub content: Value,
    pub revision: i64,
}

impl ChatLogMetaRecord {
    fn from_row(row: &QueryRow) -> Self {
        Self {
            chat_id: get_i64(row, "chat_id").unwrap_or(0),
            log_id: get_i64(row, "log_id").unwrap_or(0),
            meta_type: get_i64(row, "type").unwrap_or(0) as i32,
            content: parse_json_opt(get_str(row, "content")),
            revision: get_i64(row, "revision").unwrap_or(0),
        }
    }
}

/// Aggregated message count per user in a room.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserMessageCount {
    pub user_id: i64,
    pub msg_count: i64,
    pub last_created_at: i64,
}

/// Attached SQLite database entry returned by `PRAGMA database_list`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttachedDb {
    pub seq: i64,
    pub name: String,
    pub file: String,
}

/// SQLite column definition returned by `PRAGMA <schema>.table_info(<table>)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnInfo {
    pub cid: i64,
    pub name: String,
    pub col_type: String,
    pub not_null: bool,
    pub pk: i64,
    pub default_value: Option<String>,
}

/// High-level, decryption-safe query facade over KakaoTalk's attached SQLite databases.
///
/// Obtained from `ctx.db()`, `app.db()`, or `api.db()`.
#[derive(Debug, Clone)]
pub struct KakaoDb {
    api: IrisApi,
}

impl KakaoDb {
    pub fn new(api: IrisApi) -> Self {
        Self { api }
    }

    /// Access the underlying [`IrisApi`].
    pub fn api(&self) -> &IrisApi {
        &self.api
    }

    /// Fetch the most recent active (non-deleted) messages in a room, auto-decrypted.
    pub async fn recent_logs(&self, room_id: i64, limit: u32) -> Result<Vec<ChatLogRecord>> {
        let rows = self
            .api
            .query(
                "SELECT _id, id, type, chat_id, user_id, message, attachment, created_at, deleted_at, prev_id, thread_id, v \
                 FROM db1.chat_logs \
                 WHERE chat_id = ? AND deleted_at = 0 \
                 ORDER BY _id DESC LIMIT ?",
                vec![json!(room_id), json!(limit)],
            )
            .await?;
        Ok(rows.iter().map(ChatLogRecord::from_row).collect())
    }

    /// Fetch recent messages sent by a specific user in a room, auto-decrypted.
    pub async fn logs_by_user(
        &self,
        room_id: i64,
        user_id: i64,
        limit: u32,
    ) -> Result<Vec<ChatLogRecord>> {
        let rows = self
            .api
            .query(
                "SELECT _id, id, type, chat_id, user_id, message, attachment, created_at, deleted_at, prev_id, thread_id, v \
                 FROM db1.chat_logs \
                 WHERE chat_id = ? AND user_id = ? AND deleted_at = 0 \
                 ORDER BY _id DESC LIMIT ?",
                vec![json!(room_id), json!(user_id), json!(limit)],
            )
            .await?;
        Ok(rows.iter().map(ChatLogRecord::from_row).collect())
    }

    /// Fetch messages in a room with `created_at >= since_epoch_sec`, oldest first, auto-decrypted.
    pub async fn logs_since(
        &self,
        room_id: i64,
        since_epoch_sec: i64,
        limit: u32,
    ) -> Result<Vec<ChatLogRecord>> {
        let rows = self
            .api
            .query(
                "SELECT _id, id, type, chat_id, user_id, message, attachment, created_at, deleted_at, prev_id, thread_id, v \
                 FROM db1.chat_logs \
                 WHERE chat_id = ? AND deleted_at = 0 AND created_at >= ? \
                 ORDER BY _id ASC LIMIT ?",
                vec![json!(room_id), json!(since_epoch_sec), json!(limit)],
            )
            .await?;
        Ok(rows.iter().map(ChatLogRecord::from_row).collect())
    }

    /// Fetch a typed [`ChatRoomRecord`] from `db1.chat_rooms`.
    pub async fn room_info(&self, room_id: i64) -> Result<Option<ChatRoomRecord>> {
        let rows = self
            .api
            .query(
                "SELECT id, type, active_member_ids, active_members_count, last_log_id, \
                        last_updated_at, unread_count, link_id, meta, private_meta, watermarks \
                 FROM db1.chat_rooms WHERE id = ? LIMIT 1",
                vec![json!(room_id)],
            )
            .await?;
        Ok(rows.first().map(ChatRoomRecord::from_row))
    }

    /// Fetch active threads in a room from `db1.chat_threads`.
    pub async fn room_threads(&self, room_id: i64, limit: u32) -> Result<Vec<ChatThreadRecord>> {
        let rows = self
            .api
            .query(
                "SELECT chat_id, thread_id, last_chat_log_id, last_read_log_id, count, \
                        has_mention, has_new, is_participating, alarm_enabled \
                 FROM db1.chat_threads \
                 WHERE chat_id = ? \
                 ORDER BY last_chat_log_id DESC LIMIT ?",
                vec![json!(room_id), json!(limit)],
            )
            .await?;
        Ok(rows.iter().map(ChatThreadRecord::from_row).collect())
    }

    /// Fetch OpenChat link metadata from `db2.open_link`.
    pub async fn open_link(&self, link_id: i64) -> Result<Option<OpenLinkRecord>> {
        let rows = self
            .api
            .query(
                "SELECT id, user_id, name, url, image_url, description, type, member_limit, \
                        searchable, active, expired, created_at \
                 FROM db2.open_link WHERE id = ? LIMIT 1",
                vec![json!(link_id)],
            )
            .await?;
        Ok(rows.first().map(OpenLinkRecord::from_row))
    }

    /// Fetch the bot account's own OpenChat profile from `db2.open_profile`.
    pub async fn open_profile(&self, link_id: i64) -> Result<Option<OpenProfileRecord>> {
        let rows = self
            .api
            .query(
                "SELECT link_id, user_id, nickname, profile_image_url, o_profile_image_url, link_member_type \
                 FROM db2.open_profile \
                 WHERE link_id = ? LIMIT 1",
                vec![json!(link_id)],
            )
            .await?;
        Ok(rows.first().map(OpenProfileRecord::from_row))
    }

    /// Fetch OpenChat members from `db2.open_chat_member` (auto-decrypts nicknames & profile URLs).
    ///
    /// Note: the bot account's own profile is stored separately in `db2.open_profile`
    /// (see [`KakaoDb::open_profile`]).
    pub async fn open_chat_members(
        &self,
        link_id: i64,
        limit: u32,
    ) -> Result<Vec<OpenChatMemberRecord>> {
        let rows = self
            .api
            .query(
                "SELECT link_id, user_id, nickname, profile_image_url, original_profile_image_url, \
                        link_member_type, privilege, enc \
                 FROM db2.open_chat_member \
                 WHERE link_id = ? \
                 ORDER BY _id DESC LIMIT ?",
                vec![json!(link_id), json!(limit)],
            )
            .await?;
        Ok(rows.iter().map(OpenChatMemberRecord::from_row).collect())
    }

    /// Fetch per-message metadata rows (including `meta_type == 2` reactions) from `db2.chat_log_meta`.
    pub async fn log_meta(&self, room_id: i64, log_id: i64) -> Result<Vec<ChatLogMetaRecord>> {
        let rows = self
            .api
            .query(
                "SELECT chat_id, log_id, type, content, revision \
                 FROM db2.chat_log_meta \
                 WHERE chat_id = ? AND log_id = ?",
                vec![json!(room_id), json!(log_id)],
            )
            .await?;
        Ok(rows.iter().map(ChatLogMetaRecord::from_row).collect())
    }

    /// Aggregate top talkers in a room since `since_epoch_sec` (`0` for all time),
    /// counting only user/bot messages (`MSG`, `WRITE`, `POST`) and excluding system/feed logs.
    pub async fn room_message_stats(
        &self,
        room_id: i64,
        since_epoch_sec: i64,
        limit: u32,
    ) -> Result<Vec<UserMessageCount>> {
        let rows = self
            .api
            .query(
                "SELECT user_id, COUNT(*) AS msg_count, MAX(created_at) AS last_at \
                 FROM db1.chat_logs \
                 WHERE chat_id = ? AND deleted_at = 0 AND created_at >= ? \
                   AND (v LIKE '%\"origin\":\"MSG\"%' OR v LIKE '%\"origin\":\"WRITE\"%' OR v LIKE '%\"origin\":\"POST\"%') \
                 GROUP BY user_id \
                 ORDER BY msg_count DESC LIMIT ?",
                vec![json!(room_id), json!(since_epoch_sec), json!(limit)],
            )
            .await?;
        Ok(rows
            .iter()
            .map(|r| UserMessageCount {
                user_id: get_i64(r, "user_id").unwrap_or(0),
                msg_count: get_i64(r, "msg_count").unwrap_or(0),
                last_created_at: get_i64(r, "last_at").unwrap_or(0),
            })
            .collect())
    }

    // ── Live Schema Introspection ──────────────────────────────────────────────

    /// List all attached SQLite databases (`PRAGMA database_list`).
    pub async fn attached_databases(&self) -> Result<Vec<AttachedDb>> {
        let rows = self.api.query("PRAGMA database_list", vec![]).await?;
        Ok(rows
            .iter()
            .map(|r| AttachedDb {
                seq: get_i64(r, "seq").unwrap_or(0),
                name: get_str(r, "name").unwrap_or("").to_owned(),
                file: get_str(r, "file").unwrap_or("").to_owned(),
            })
            .collect())
    }

    /// List table names inside a specific attached schema (`"db1"`, `"db2"`, `"db3"`).
    pub async fn tables(&self, schema: &str) -> Result<Vec<String>> {
        validate_ident(schema)?;
        let sql =
            format!("SELECT name FROM {schema}.sqlite_master WHERE type = 'table' ORDER BY name");
        let rows = self.api.query(&sql, vec![]).await?;
        Ok(rows
            .iter()
            .filter_map(|r| get_str(r, "name").map(ToOwned::to_owned))
            .collect())
    }

    /// List column definitions for a table inside `schema` (`PRAGMA <schema>.table_info(<table>)`).
    pub async fn table_columns(&self, schema: &str, table: &str) -> Result<Vec<ColumnInfo>> {
        validate_ident(schema)?;
        validate_ident(table)?;
        let sql = format!("PRAGMA {schema}.table_info({table})");
        let rows = self.api.query(&sql, vec![]).await?;
        Ok(rows
            .iter()
            .map(|r| ColumnInfo {
                cid: get_i64(r, "cid").unwrap_or(0),
                name: get_str(r, "name").unwrap_or("").to_owned(),
                col_type: get_str(r, "type").unwrap_or("").to_owned(),
                not_null: get_i64(r, "notnull").unwrap_or(0) != 0,
                pk: get_i64(r, "pk").unwrap_or(0),
                default_value: get_str(r, "dflt_value").map(ToOwned::to_owned),
            })
            .collect())
    }
}

fn validate_ident(ident: &str) -> Result<()> {
    if ident.is_empty()
        || !ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(crate::Error::InvalidInput(format!(
            "invalid SQLite identifier '{ident}'"
        )));
    }
    Ok(())
}

fn get_str<'a>(row: &'a QueryRow, key: &str) -> Option<&'a str> {
    row.get(key).and_then(|v| v.as_deref())
}

fn get_i64(row: &QueryRow, key: &str) -> Option<i64> {
    get_str(row, key).and_then(|s| s.trim().parse::<i64>().ok())
}

fn parse_json_opt(raw: Option<&str>) -> Value {
    raw.and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null)
}
