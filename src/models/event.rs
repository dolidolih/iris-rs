//! WebSocket event frames, event classification, and KakaoTalk message type helpers.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::api::Reaction;

/// Bitmask indicating an OpenChat message type in KakaoTalk's `chat_logs.type`.
pub const OPEN_CHAT_BIT: i32 = 16384;

/// Raw event payload sent by Iris over `/ws` (or returned by `/chat/{id}`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawIrisEvent {
    #[serde(default)]
    pub msg: String,
    #[serde(default)]
    pub room: Option<String>,
    #[serde(default)]
    pub sender: Option<String>,
    /// Raw `chat_logs` database row (`json` field on the wire).
    #[serde(rename = "json", default)]
    pub raw: Value,
    /// Optional Iris v0.36+ extension metadata (enabled via `POST /config/extension`).
    #[serde(default)]
    pub extension: Option<MessageExtension>,
}

/// Optional structured metadata added by Iris v0.36+ when `enable_extension` is true.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageExtension {
    #[serde(default)]
    pub type_code: Option<i32>,
    #[serde(default)]
    pub type_base: Option<i32>,
    #[serde(default)]
    pub is_openchat: Option<bool>,
    #[serde(default)]
    pub type_name: Option<String>,
    #[serde(default)]
    pub log_id: Option<String>,
    #[serde(default)]
    pub is_mine: Option<bool>,
    #[serde(default)]
    pub reactions: Vec<Reaction>,
    #[serde(default)]
    pub is_deleted: Option<bool>,
    #[serde(default)]
    pub deleted_by: Option<String>,
}

/// High-level event categories emitted by [`crate::Bot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventKind {
    /// Fired for every incoming chat event before origin-specific dispatch.
    Chat,
    /// Standard message (`v.origin == "MSG"`).
    Message,
    /// New member joined (`v.origin == "NEWMEM"`).
    NewMember,
    /// Member left or was removed (`v.origin == "DELMEM"`).
    DelMember,
    /// Message deletion marker (`v.origin` is `"SYNCDLMSG"` or `"SYNCMODMSG"`).
    Deleted,
    /// Bot's own outgoing message stored in DB (`v.origin == "WRITE"` or `"POST"`).
    SelfMessage,
    /// Feed/system notice (`v.origin == "FEED"`).
    Feed,
    /// Any other unrecognized origin.
    Unknown,
    /// Handler error event (handled via `bot.on_error`).
    Error,
}

impl EventKind {
    /// Classify an incoming event from its `v.origin` string.
    pub fn from_origin(origin: Option<&str>) -> Self {
        match origin.unwrap_or("") {
            "MSG" => Self::Message,
            "NEWMEM" => Self::NewMember,
            "DELMEM" => Self::DelMember,
            "SYNCDLMSG" | "SYNCMODMSG" => Self::Deleted,
            "WRITE" | "POST" => Self::SelfMessage,
            "FEED" => Self::Feed,
            _ => Self::Unknown,
        }
    }

    /// Lowercase event name matching `irispy-client` (`"chat"`, `"message"`, etc.).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Message => "message",
            Self::NewMember => "new_member",
            Self::DelMember => "del_member",
            Self::Deleted => "deleted",
            Self::SelfMessage => "self_message",
            Self::Feed => "feed",
            Self::Unknown => "unknown",
            Self::Error => "error",
        }
    }
}

impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// KakaoTalk `chat_logs.type` + `v.origin` classification helpers.
///
/// Mirrors `KakaoMessageType.kt` in the Iris server.
pub struct MessageType;

impl MessageType {
    /// Strip the OpenChat bit (`16384`) to obtain the base KakaoTalk message type.
    pub const fn base_type(type_code: i32) -> i32 {
        type_code & !OPEN_CHAT_BIT
    }

    /// Returns `true` if `type_code` has the OpenChat bit (`16384`) set.
    pub const fn is_openchat(type_code: i32) -> bool {
        (type_code & OPEN_CHAT_BIT) != 0
    }

    /// Returns `true` if `origin` represents a deletion marker.
    pub fn is_deletion_origin(origin: &str) -> bool {
        matches!(origin, "SYNCDLMSG" | "SYNCMODMSG")
    }

    /// Human-readable classification matching Iris's `extension.type_name` and `/config/types`.
    pub fn classify(type_code: i32, origin: &str) -> &'static str {
        if Self::is_deletion_origin(origin) {
            return "deleted";
        }
        if origin.is_empty() {
            return "unknown";
        }
        match origin {
            "WRITE" | "POST" => "current_user",
            "MCHATLOGS" => "mchatlog",
            "SYNCMSG" => "syncmsg",
            "MSG" => match Self::base_type(type_code) {
                1 => "text",
                2 => "photo",
                3 => "video",
                5 => "audio",
                6 => "file",
                7 => "contact",
                11 => "photo_animation",
                12 => "contact",
                16 => "long_app",
                18 => "gif",
                20 => "emoticon",
                23 => "talk_memo",
                25 => "app",
                26 => "app_feed",
                27 => "list",
                61 => "in_link",
                71 => "feed",
                72 => "feed_share",
                93 => "current_user",
                _ => "unknown",
            },
            _ => "system",
        }
    }
}
