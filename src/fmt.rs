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

/// Split `text` into UTF-8 char-safe chunks of at most `max_chars` Unicode scalar values,
/// preferring newline (`\n` / `\r\n`) boundaries, then whitespace boundaries, and finally exact
/// character boundaries when a single token exceeds `max_chars`.
///
/// Normalizes `\r\n` to `\n`, avoids emitting blank whitespace-only chunks, and treats
/// `max_chars == 0` as `1`. Returns an empty `Vec` for empty input.
pub fn split_chunks(text: &str, max_chars: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let normalized = if text.contains('\r') {
        std::borrow::Cow::Owned(text.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        std::borrow::Cow::Borrowed(text)
    };
    let max_chars = max_chars.max(1);
    let mut chunks = Vec::new();
    let mut remaining = normalized.as_ref();

    while !remaining.is_empty() {
        let Some((limit_byte, next_ch)) = remaining.char_indices().nth(max_chars) else {
            let tail = remaining.trim_end_matches('\r');
            if !tail.trim().is_empty() || chunks.is_empty() {
                chunks.push(tail.to_owned());
            }
            break;
        };

        // If the character immediately after the max_chars window is a newline or whitespace,
        // split cleanly right at limit_byte without breaking a word or line.
        if next_ch == '\n' {
            let part = remaining[..limit_byte].trim_end_matches('\r');
            if !part.trim().is_empty() {
                chunks.push(part.to_owned());
            }
            remaining = &remaining[limit_byte + 1..];
            continue;
        }
        if next_ch.is_whitespace() {
            let part = remaining[..limit_byte].trim_end();
            if !part.is_empty() {
                chunks.push(part.to_owned());
            }
            let after = &remaining[limit_byte..];
            let trimmed = after.trim_start_matches(|c: char| c.is_whitespace() && c != '\n');
            remaining = trimmed.strip_prefix('\n').unwrap_or(trimmed);
            continue;
        }

        let window = &remaining[..limit_byte];

        // 1. Prefer splitting at the last newline inside the window.
        if let Some(nl_pos) = window.rfind('\n')
            && nl_pos > 0
            && !window[..nl_pos].trim().is_empty()
        {
            chunks.push(window[..nl_pos].trim_end_matches('\r').to_owned());
            remaining = &remaining[nl_pos + 1..];
            continue;
        }

        // 2. Next prefer splitting at the last whitespace boundary inside the window.
        if let Some((ws_pos, ws_ch)) = window.char_indices().rev().find(|(_, c)| c.is_whitespace())
            && !window[..ws_pos].trim_end().is_empty()
        {
            chunks.push(window[..ws_pos].trim_end().to_owned());
            let after = &remaining[ws_pos + ws_ch.len_utf8()..];
            let trimmed = after.trim_start_matches(|c: char| c.is_whitespace() && c != '\n');
            remaining = trimmed.strip_prefix('\n').unwrap_or(trimmed);
            continue;
        }

        // If the entire window is only whitespace, skip it rather than emitting a blank chunk.
        if window.trim().is_empty() {
            remaining = remaining[limit_byte..].trim_start_matches(|c: char| c.is_whitespace());
            continue;
        }

        // 3. Fall back to the exact UTF-8 character boundary at `max_chars`.
        chunks.push(window.to_owned());
        remaining = &remaining[limit_byte..];
    }

    chunks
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
    auto_fold_threshold: Option<usize>,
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

    /// Automatically fold the built message behind KakaoTalk's `"전체보기"` separator when
    /// its character length exceeds `threshold_chars` (`>= 1`) and no explicit [`Self::read_more`]
    /// body was configured. Passing `0` disables auto-folding.
    pub fn auto_fold(mut self, threshold_chars: usize) -> Self {
        self.auto_fold_threshold = if threshold_chars == 0 {
            None
        } else {
            Some(threshold_chars)
        };
        self
    }

    /// Finalize the message string.
    pub fn build(self) -> String {
        let head = self.lines.join("\n");
        if let Some(body) = self.read_more_body {
            return read_more(head, body);
        }
        if let Some(threshold) = self.auto_fold_threshold
            && let Some((split_byte, _)) = head.char_indices().nth(threshold)
        {
            let prefix = &head[..split_byte];
            if let Some(nl_pos) = prefix.rfind('\n')
                && nl_pos > 0
            {
                return read_more(&head[..nl_pos], &head[nl_pos + 1..]);
            }
            if let Some((ws_pos, ws_ch)) =
                prefix.char_indices().rev().find(|(_, c)| c.is_whitespace())
                && !prefix[..ws_pos].trim_end().is_empty()
            {
                let summary = prefix[..ws_pos].trim_end();
                let body = head[ws_pos + ws_ch.len_utf8()..].trim_start();
                return read_more(summary, body);
            }
            return read_more(prefix, &head[split_byte..]);
        }
        head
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
    max_chunk_chars: Option<usize>,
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
            max_chunk_chars: None,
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
            max_chunk_chars: None,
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
            max_chunk_chars: None,
        }
    }

    /// Set or replace the text content of this reply (allows combining text with images or media).
    pub fn with_text(mut self, content: impl Into<String>) -> Self {
        self.text = Some(content.into());
        self
    }

    /// Attach a single video/audio/file media payload to this reply.
    pub fn with_media(mut self, media: MediaInput) -> Self {
        self.media = Some(media);
        self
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

    /// Automatically split long text payloads into chunks of at most `max_chars` characters
    /// (passing `0` disables chunking).
    pub fn auto_chunk(mut self, max_chars: usize) -> Self {
        self.max_chunk_chars = if max_chars == 0 {
            None
        } else {
            Some(max_chars)
        };
        self
    }

    /// Send this reply using `ctx`.
    pub async fn send(self, ctx: &ChatContext) -> Result<ApiResponse> {
        let room_id = self.room_id.unwrap_or(ctx.room.id);
        let mut last_resp = None;
        let effective_chunk = self.max_chunk_chars.or_else(|| ctx.app.max_reply_chars());

        if let Some(text) = self.text {
            if let Some(limit) = effective_chunk
                && text.chars().count() > limit
            {
                for chunk in split_chunks(&text, limit) {
                    last_resp = Some(ctx.api().reply(room_id, chunk, self.thread_id).await?);
                }
            } else {
                last_resp = Some(ctx.api().reply(room_id, text, self.thread_id).await?);
            }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_builder_auto_fold() {
        let short = MessageBuilder::new()
            .title("Status")
            .line("OK")
            .auto_fold(50)
            .build();
        assert!(!short.contains(&see_more_separator()));
        assert_eq!(short, "[Status]\nOK");

        let long = MessageBuilder::new()
            .title("Report")
            .line("First detail line")
            .line("Second detail line")
            .auto_fold(15)
            .build();
        assert!(long.starts_with("[Report]"));
        assert!(long.contains(&see_more_separator()));
        assert!(long.ends_with("First detail line\nSecond detail line"));

        // Explicit read_more takes precedence over auto_fold.
        let explicit = MessageBuilder::new()
            .line("A".repeat(40))
            .read_more("Hidden")
            .auto_fold(10)
            .build();
        assert_eq!(explicit.matches(&see_more_separator()).count(), 1);
        assert!(explicit.ends_with("Hidden"));

        // Multi-byte UTF-8 without spaces or newlines folds safely on char boundaries.
        let korean = MessageBuilder::new()
            .line("가나다라마바사아자차")
            .auto_fold(4)
            .build();
        assert!(korean.starts_with("가나다라"));
        assert!(korean.contains(&see_more_separator()));
        assert!(korean.ends_with("마바사아자차"));
    }

    #[test]
    fn test_split_chunks_boundaries_and_utf8() {
        assert!(split_chunks("", 10).is_empty());
        assert_eq!(split_chunks("short", 10), vec!["short"]);
        assert_eq!(
            split_chunks("line1\nline2\nline3", 8),
            vec!["line1", "line2", "line3"]
        );
        assert_eq!(
            split_chunks("line1\nline2\nline3", 11),
            vec!["line1\nline2", "line3"]
        );
        assert_eq!(
            split_chunks("hello world again", 8),
            vec!["hello", "world", "again"]
        );
        assert_eq!(split_chunks("hello world", 5), vec!["hello", "world"]);
        assert_eq!(
            split_chunks("가나다라마바사아자차", 4),
            vec!["가나다라", "마바사아", "자차"]
        );
        assert_eq!(
            split_chunks("😀😁😂😃😄😅", 2),
            vec!["😀😁", "😂😃", "😄😅"]
        );
        assert_eq!(split_chunks("abc", 0), vec!["a", "b", "c"]);
    }

    #[test]
    fn test_reply_with_text_and_with_media_composition() {
        let reply = Reply::text("첨부파일입니다")
            .with_media(MediaInput::document("report.pdf", vec![1, 2, 3]));
        assert_eq!(reply.text.as_deref(), Some("첨부파일입니다"));
        assert!(reply.media.is_some());

        let reply2 = Reply::media(MediaInput::document("a.txt", vec![9]))
            .with_text("설명")
            .room(2001)
            .thread(55);
        assert_eq!(reply2.text.as_deref(), Some("설명"));
        assert!(reply2.media.is_some());
        assert_eq!(reply2.room_id, Some(2001));
        assert_eq!(reply2.thread_id, Some(55));
    }
}
