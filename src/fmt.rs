//! Rich message formatting and Discord-inspired [`Reply`] / [`MessageBuilder`] helpers for KakaoTalk.
//!
//! Includes KakaoTalk's `"전체보기"` (Read More) zero-width space fold helper so long
//! outputs stay compact in chat rooms.

use crate::api::{ApiResponse, MediaInput};
use crate::error::Result;
use crate::models::ChatContext;

/// Build KakaoTalk's collapsible `"전체보기"` (Read More) fold separator (`\u{200b}` × 500).
pub fn see_more_separator() -> String {
    "\u{200b}".repeat(500)
}

/// Format a message with a visible summary header and a collapsed `"전체보기"` body.
pub fn read_more(summary: impl AsRef<str>, body: impl AsRef<str>) -> String {
    format!(
        "{}{}\n{}",
        summary.as_ref(),
        see_more_separator(),
        body.as_ref()
    )
}

/// Fluent, Discord-embed-inspired text message builder tailored for KakaoTalk.
///
/// # Example
/// ```rust
/// use iris_rs::fmt::MessageBuilder;
///
/// let text = MessageBuilder::new()
///     .title("서버 상태")
///     .field("CPU", "14%")
///     .field("메모리", "2.1 GB")
///     .bullet("DB 정상")
///     .bullet("WS 연결됨")
///     .build();
/// assert!(text.contains("서버 상태"));
/// assert!(text.contains("CPU: 14%"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct MessageBuilder {
    lines: Vec<String>,
    read_more_body: Option<String>,
}

impl MessageBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a prominent header line (`[title]`).
    pub fn title(mut self, title: impl AsRef<str>) -> Self {
        self.lines.push(format!("[{}]", title.as_ref()));
        self
    }

    /// Add a raw text line.
    pub fn line(mut self, text: impl Into<String>) -> Self {
        self.lines.push(text.into());
        self
    }

    /// Add a blank line.
    pub fn blank(mut self) -> Self {
        self.lines.push(String::new());
        self
    }

    /// Add a `key: value` field line.
    pub fn field(mut self, name: impl AsRef<str>, value: impl std::fmt::Display) -> Self {
        self.lines.push(format!("{}: {}", name.as_ref(), value));
        self
    }

    /// Add a bulleted line (`• text`).
    pub fn bullet(mut self, text: impl AsRef<str>) -> Self {
        self.lines.push(format!("• {}", text.as_ref()));
        self
    }

    /// Add a subtle visual divider.
    pub fn divider(mut self) -> Self {
        self.lines.push("──────────".to_string());
        self
    }

    /// Collapse `body` behind KakaoTalk's `"전체보기"` fold below the preceding summary lines.
    pub fn read_more(mut self, body: impl Into<String>) -> Self {
        self.read_more_body = Some(body.into());
        self
    }

    /// Finalize the message string.
    pub fn build(self) -> String {
        let head = self.lines.join("\n");
        match self.read_more_body {
            Some(body) => read_more(head, body),
            None => head,
        }
    }
}

/// Fluent reply builder supporting text, thread targeting, room override, images, and files.
#[derive(Debug, Clone)]
pub struct Reply {
    room_id: Option<i64>,
    thread_id: Option<i64>,
    text: Option<String>,
    images: Vec<MediaInput>,
    media: Option<MediaInput>,
}

impl Reply {
    /// Start a text reply.
    pub fn text(content: impl Into<String>) -> Self {
        Self {
            room_id: None,
            thread_id: None,
            text: Some(content.into()),
            images: Vec::new(),
            media: None,
        }
    }

    /// Start a text reply from a [`MessageBuilder`].
    pub fn builder(builder: MessageBuilder) -> Self {
        Self::text(builder.build())
    }

    /// Start a reply with a collapsible `"전체보기"` section.
    pub fn read_more(summary: impl AsRef<str>, body: impl AsRef<str>) -> Self {
        Self::text(read_more(summary, body))
    }

    /// Start an image reply.
    pub fn image(image: impl Into<MediaInput>) -> Self {
        Self {
            room_id: None,
            thread_id: None,
            text: None,
            images: vec![image.into()],
            media: None,
        }
    }

    /// Start a single video/audio/file media reply.
    pub fn media(media: MediaInput) -> Self {
        Self {
            room_id: None,
            thread_id: None,
            text: None,
            images: Vec::new(),
            media: Some(media),
        }
    }

    /// Attach an additional image to this reply.
    pub fn add_image(mut self, image: impl Into<MediaInput>) -> Self {
        self.images.push(image.into());
        self
    }

    /// Target a specific room instead of `ctx.room.id`.
    pub fn room(mut self, room_id: i64) -> Self {
        self.room_id = Some(room_id);
        self
    }

    /// Target a specific KakaoTalk thread ID.
    pub fn thread(mut self, thread_id: i64) -> Self {
        self.thread_id = Some(thread_id);
        self
    }

    /// Send this reply using `ctx`.
    pub async fn send(self, ctx: &ChatContext) -> Result<ApiResponse> {
        let room_id = self.room_id.unwrap_or(ctx.room.id);
        let mut last_resp = None;

        if let Some(text) = self.text {
            last_resp = Some(ctx.api().reply(room_id, text, self.thread_id).await?);
        }
        if !self.images.is_empty() {
            last_resp = Some(
                ctx.api()
                    .reply_images(room_id, self.images, self.thread_id)
                    .await?,
            );
        }
        if let Some(media) = self.media {
            last_resp = Some(
                ctx.api()
                    .reply_media(room_id, media, self.thread_id)
                    .await?,
            );
        }

        Ok(last_resp.unwrap_or(ApiResponse {
            success: true,
            message: Some("No-op empty reply".into()),
        }))
    }
}
