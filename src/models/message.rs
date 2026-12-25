//! Chat message and image attachment models.

use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;
use tokio::sync::OnceCell;

use crate::api::{IrisApi, json_as_i64};
use crate::error::Result;
use crate::models::event::{MessageExtension, MessageType};

/// KakaoTalk CDN prefix for messages truncated past 3900 characters.
const KAKAO_LONG_MSG_CDN: &str = "https://dn-m.talk.kakao.com/";

/// A KakaoTalk message received from Iris.
#[derive(Debug, Clone)]
pub struct Message {
    /// Snowflake message ID (`chat_logs.id`).
    pub id: i64,
    /// Raw KakaoTalk message type code (may include OpenChat bit `16384`).
    pub msg_type: i32,
    /// Decrypted message text (full text if auto-fetched for long messages >= 3900 chars).
    pub msg: String,
    /// Parsed `attachment` JSON (`Value::Object` or `Value::Null` if not JSON).
    pub attachment: Value,
    /// Original unparsed `attachment` string.
    pub raw_attachment: String,
    /// Parsed `v` JSON (contains `origin`, `enc`, etc.).
    pub v: Value,
    /// First space-separated token of `msg` (matching `irispy-client`'s `msg.split(" ", 1)[0]`).
    pub command: String,
    /// Remainder of `msg` after the first space, if present.
    pub param: Option<String>,
    /// Whether `param` is present (`Some`).
    pub has_param: bool,
    /// Image attachment helper if this message is a photo/list/feed image type (`2`, `27`, `71`).
    pub image: Option<ChatImage>,
    /// Optional Iris v0.36+ extension metadata.
    pub extension: Option<MessageExtension>,
}

impl Message {
    /// Construct a `Message` from raw row fields without network I/O.
    pub fn from_raw_parts(
        id: i64,
        msg_type: i32,
        msg: String,
        raw_attachment: String,
        v: Value,
        extension: Option<MessageExtension>,
        api: IrisApi,
    ) -> Self {
        let (command, param) = split_command_param(&msg);
        let has_param = param.as_deref().is_some_and(|p| !p.trim().is_empty());

        let attachment = parse_attachment(&raw_attachment);
        let base = MessageType::base_type(msg_type);
        let image = if matches!(base, 2 | 27 | 71) {
            let urls = extract_photo_urls(base, &attachment);
            Some(ChatImage::new(urls, api))
        } else {
            None
        };

        Self {
            id,
            msg_type,
            msg,
            attachment,
            raw_attachment,
            v,
            command,
            param,
            has_param,
            image,
            extension,
        }
    }

    /// If the message is truncated (>= 3900 chars) and has `attachment["path"]`,
    /// download the full UTF-8 message body from KakaoTalk's CDN.
    pub(crate) async fn maybe_fetch_long_message(&mut self, api: &IrisApi) {
        if self.msg.chars().count() < 3900 {
            return;
        }
        let Some(path) = self.attachment.get("path").and_then(Value::as_str) else {
            return;
        };
        if path.is_empty() {
            return;
        }
        let url = format!("{KAKAO_LONG_MSG_CDN}{path}");
        match api.fetch_text(&url).await {
            Ok(full) => {
                let (command, param) = split_command_param(&full);
                self.msg = full;
                self.command = command;
                self.has_param = param.as_deref().is_some_and(|p| !p.trim().is_empty());
                self.param = param;
            }
            Err(err) => {
                tracing::warn!(%err, url, "failed to fetch full long message from Kakao CDN");
            }
        }
    }

    /// Base message type with the OpenChat bit (`16384`) masked out.
    pub const fn base_type(&self) -> i32 {
        MessageType::base_type(self.msg_type)
    }

    /// Whether this message was sent in an OpenChat room (`type & 16384 != 0`).
    pub const fn is_openchat(&self) -> bool {
        MessageType::is_openchat(self.msg_type)
    }

    /// Raw `v.origin` string if present (e.g. `"MSG"`, `"NEWMEM"`, `"DELMEM"`).
    pub fn origin(&self) -> Option<&str> {
        self.v.get("origin").and_then(Value::as_str)
    }

    /// Human-readable message type name (e.g. `"text"`, `"photo"`, `"video"`, `"deleted"`).
    pub fn type_name(&self) -> &str {
        if let Some(name) = self
            .extension
            .as_ref()
            .and_then(|ext| ext.type_name.as_deref())
        {
            return name;
        }
        MessageType::classify(self.msg_type, self.origin().unwrap_or(""))
    }

    /// Returns `true` if this message is a reply (`base_type == 26`) or thread reply (`attachment.src_isThread == true`).
    pub fn is_reply(&self) -> bool {
        self.base_type() == 26 || self.is_thread()
    }

    /// Returns `true` if Iris marked this message as a thread reply (`attachment.src_isThread == true`).
    pub fn is_thread(&self) -> bool {
        self.attachment
            .get("src_isThread")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }

    /// Snowflake log ID of the message being replied to (`attachment.src_logId`), if any.
    pub fn src_log_id(&self) -> Option<i64> {
        self.attachment.get("src_logId").and_then(json_as_i64)
    }

    /// Convenience slice of image URLs attached to this message (empty if none).
    pub fn image_urls(&self) -> &[String] {
        self.image
            .as_ref()
            .map(|img| img.urls.as_slice())
            .unwrap_or(&[])
    }

    /// Returns `true` if this message carries a file attachment (`base_type == 6`,
    /// or `base_type == 18` with file metadata as seen on KakaoTalk 26.10+).
    pub fn is_file_attachment(&self) -> bool {
        match self.base_type() {
            6 => true,
            18 => self.attachment.get("name").is_some() || self.attachment.get("size").is_some(),
            _ => false,
        }
    }

    /// Split `param` by ASCII/Unicode whitespace into argument tokens.
    pub fn args(&self) -> Vec<&str> {
        self.param
            .as_deref()
            .map(|p| p.split_whitespace().collect())
            .unwrap_or_default()
    }
}

/// Image attachments on a KakaoTalk photo/list/feed message.
#[derive(Debug, Clone)]
pub struct ChatImage {
    /// Image URLs extracted from the message attachment.
    pub urls: Vec<String>,
    api: IrisApi,
    bytes_cache: Arc<OnceCell<Vec<Bytes>>>,
}

impl ChatImage {
    pub(crate) fn new(urls: Vec<String>, api: IrisApi) -> Self {
        Self {
            urls,
            api,
            bytes_cache: Arc::new(OnceCell::new()),
        }
    }

    /// Download all image bytes lazily (cached after the first call).
    pub async fn download_all(&self) -> Result<&[Bytes]> {
        let cached = self
            .bytes_cache
            .get_or_try_init(|| async {
                let mut out = Vec::with_capacity(self.urls.len());
                for url in &self.urls {
                    out.push(self.api.fetch_bytes(url).await?);
                }
                Ok::<_, crate::Error>(out)
            })
            .await?;
        Ok(cached.as_slice())
    }

    /// Download a single image by index.
    pub async fn download(&self, index: usize) -> Result<Option<Bytes>> {
        let Some(url) = self.urls.get(index) else {
            return Ok(None);
        };
        Ok(Some(self.api.fetch_bytes(url).await?))
    }

    /// Decode all images into `image::DynamicImage` (requires the `image` Cargo feature).
    #[cfg(feature = "image")]
    pub async fn decode_all(&self) -> Result<Vec<image::DynamicImage>> {
        let raw_list = self.download_all().await?;
        let mut decoded = Vec::with_capacity(raw_list.len());
        for raw in raw_list {
            let img = image::load_from_memory(raw).map_err(crate::Error::other)?;
            decoded.push(img);
        }
        Ok(decoded)
    }
}

fn split_command_param(msg: &str) -> (String, Option<String>) {
    match msg.split_once(char::is_whitespace) {
        Some((cmd, rest)) => (cmd.to_owned(), Some(rest.to_owned())),
        None => (msg.to_owned(), None),
    }
}

fn parse_attachment(raw: &str) -> Value {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Value::Object(serde_json::Map::new());
    }
    match serde_json::from_str::<Value>(trimmed) {
        Ok(val) if !val.is_null() => val,
        _ => Value::Object(serde_json::Map::new()),
    }
}

fn extract_photo_urls(base_type: i32, attachment: &Value) -> Vec<String> {
    let mut urls = Vec::new();
    match base_type {
        71 => {
            if let Some(thl) = attachment
                .get("C")
                .and_then(|c| c.get("THL"))
                .and_then(Value::as_array)
            {
                for item in thl {
                    if let Some(u) = item
                        .get("TH")
                        .and_then(|th| th.get("THU"))
                        .and_then(Value::as_str)
                    {
                        urls.push(u.to_owned());
                    }
                }
            }
        }
        27 => {
            if let Some(arr) = attachment.get("imageUrls").and_then(Value::as_array) {
                for item in arr {
                    if let Some(u) = item.as_str() {
                        urls.push(u.to_owned());
                    }
                }
            }
        }
        _ => {
            if let Some(u) = attachment.get("url").and_then(Value::as_str) {
                urls.push(u.to_owned());
            }
        }
    }
    urls
}
