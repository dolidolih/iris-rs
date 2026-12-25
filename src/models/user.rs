//! User, member role, and avatar models with lazy-cached async lookups.

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use serde_json::json;
use tokio::sync::OnceCell;

use crate::api::IrisApi;
#[cfg(feature = "image")]
use crate::error::Result;

/// Threshold separating real KakaoTalk user IDs from OpenChat link-member IDs.
const OPENCHAT_USER_ID_THRESHOLD: i64 = 10_000_000_000;

/// User role in an OpenChat room (mirrors `User.type` in `irispy-client`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemberType {
    /// OpenChat room host (`link_member_type == 1`).
    Host,
    /// Normal OpenChat participant (`link_member_type == 2`).
    Normal,
    /// OpenChat co-host / manager (`link_member_type == 4`).
    Manager,
    /// OpenChat bot (`link_member_type == 8`).
    Bot,
    /// Non-OpenChat / real profile (query returned no `open_chat_member` entry).
    RealProfile,
    /// Unrecognized `link_member_type` code.
    Unknown(i32),
}

impl MemberType {
    pub const fn from_link_member_type(code: i32) -> Self {
        match code {
            1 => Self::Host,
            2 => Self::Normal,
            4 => Self::Manager,
            8 => Self::Bot,
            other => Self::Unknown(other),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Host => "HOST",
            Self::Normal => "NORMAL",
            Self::Manager => "MANAGER",
            Self::Bot => "BOT",
            Self::RealProfile => "REAL_PROFILE",
            Self::Unknown(_) => "UNKNOWN",
        }
    }

    /// Returns `true` for `Host` or `Manager`.
    pub const fn is_room_staff(self) -> bool {
        matches!(self, Self::Host | Self::Manager)
    }
}

impl fmt::Display for MemberType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A KakaoTalk user (sender of a message).
#[derive(Debug, Clone)]
pub struct User {
    /// KakaoTalk user ID (or OpenChat member user ID).
    pub id: i64,
    /// Room ID where this user was observed.
    pub chat_id: i64,
    /// Immediate sender name from the WebSocket frame, if provided.
    initial_name: Option<String>,
    bot_id: Option<i64>,
    api: IrisApi,
    avatar: Avatar,
    resolved_name: Arc<OnceCell<Option<String>>>,
    member_type: Arc<OnceCell<MemberType>>,
}

impl User {
    pub(crate) fn new(
        id: i64,
        chat_id: i64,
        initial_name: Option<String>,
        bot_id: Option<i64>,
        api: IrisApi,
    ) -> Self {
        let initial_name = initial_name.filter(|s| !s.is_empty());
        let avatar = Avatar::new(id, chat_id, bot_id, api.clone());
        Self {
            id,
            chat_id,
            initial_name,
            bot_id,
            api,
            avatar,
            resolved_name: Arc::new(OnceCell::new()),
            member_type: Arc::new(OnceCell::new()),
        }
    }

    /// Immediate display name from the incoming event payload (without performing I/O).
    pub fn cached_name(&self) -> Option<&str> {
        self.initial_name
            .as_deref()
            .or_else(|| self.resolved_name.get().and_then(|opt| opt.as_deref()))
    }

    /// Resolve the user's display name (cached only on non-transient lookups).
    ///
    /// Uses the immediate event name if present; otherwise prefers Iris v0.36+ `/user/name/{id}`
    /// and falls back to room-scoped SQL queries on older Iris servers.
    pub async fn name(&self) -> Option<&str> {
        if let Some(ref name) = self.initial_name {
            return Some(name.as_str());
        }
        self.resolved_name
            .get_or_try_init(|| async {
                // Prefer Iris v0.36+ /user/name/{id} (supports KakaoTalk 26.10+ SQLCipher crypto_user_database).
                match self.api.get_user_name(self.id).await {
                    Ok(Some(name)) if !name.is_empty() => return Ok(Some(name)),
                    Ok(_) => {}
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.id,
                            %err,
                            "User::name /user/name lookup failed; falling back to SQL"
                        );
                    }
                }

                // Fallback to legacy SQL queries (scoped to this room for OpenChat members).
                let sql_res = if self.bot_id == Some(self.id) {
                    self.api
                        .query(
                            "SELECT T2.nickname FROM db1.chat_rooms AS T1 \
                             JOIN db2.open_profile AS T2 ON T1.link_id = T2.link_id \
                             WHERE T1.id = ? LIMIT 1",
                            vec![json!(self.chat_id)],
                        )
                        .await
                        .map(|r| r.first().and_then(|row| row.get("nickname")?.clone()))
                } else if self.id < OPENCHAT_USER_ID_THRESHOLD {
                    self.api
                        .query(
                            "SELECT name, enc FROM db2.friends WHERE id = ? LIMIT 1",
                            vec![json!(self.id)],
                        )
                        .await
                        .map(|r| r.first().and_then(|row| row.get("name")?.clone()))
                } else {
                    self.api
                        .query(
                            "SELECT T2.nickname, T2.enc \
                             FROM db1.chat_rooms AS T1 \
                             INNER JOIN db2.open_chat_member AS T2 ON T1.link_id = T2.link_id \
                             WHERE T2.user_id = ? AND T1.id = ? LIMIT 1",
                            vec![json!(self.id), json!(self.chat_id)],
                        )
                        .await
                        .map(|r| r.first().and_then(|row| row.get("nickname")?.clone()))
                };

                match sql_res {
                    Ok(Some(name)) if !name.is_empty() => Ok(Some(name)),
                    Ok(_) => Ok(None),
                    // KakaoTalk 26.7.2+ / 26.10+ removed `db2.friends`; cache `None` instead of
                    // re-running both HTTP requests on every subsequent call.
                    Err(ref err) if is_missing_table_error(err) => Ok(None),
                    // Transient SQL/transport failure: do NOT permanently cache `None` even if
                    // `/user/name/{id}` returned `Ok(None)`.
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.id,
                            chat_id = self.chat_id,
                            %err,
                            "User::name SQL fallback failed; will retry on next call"
                        );
                        Err(())
                    }
                }
            })
            .await
            .ok()
            .and_then(|opt| opt.as_deref())
    }

    /// Resolve the user's OpenChat role (`HOST`, `MANAGER`, `NORMAL`, `BOT`, `REAL_PROFILE`).
    ///
    /// Scoped to `self.chat_id`'s OpenChat `link_id` so a user's role in one OpenChat room
    /// never leaks into another room. Transient transport errors are not permanently cached.
    pub async fn member_type(&self) -> MemberType {
        match self
            .member_type
            .get_or_try_init(|| async {
                let rows = if self.bot_id == Some(self.id) {
                    self.api
                        .query(
                            "SELECT T2.link_member_type \
                             FROM db1.chat_rooms AS T1 \
                             INNER JOIN db2.open_profile AS T2 ON T1.link_id = T2.link_id \
                             WHERE T1.id = ? LIMIT 1",
                            vec![json!(self.chat_id)],
                        )
                        .await
                } else {
                    self.api
                        .query(
                            "SELECT T2.link_member_type \
                             FROM db1.chat_rooms AS T1 \
                             INNER JOIN db2.open_chat_member AS T2 ON T1.link_id = T2.link_id \
                             WHERE T2.user_id = ? AND T1.id = ? LIMIT 1",
                            vec![json!(self.id), json!(self.chat_id)],
                        )
                        .await
                };

                match rows {
                    Ok(r) => {
                        let mt = r
                            .first()
                            .and_then(|row| {
                                row.get("link_member_type")?.as_deref()?.parse::<i32>().ok()
                            })
                            .map(MemberType::from_link_member_type)
                            .unwrap_or(MemberType::RealProfile);
                        Ok(mt)
                    }
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.id,
                            chat_id = self.chat_id,
                            %err,
                            "User::member_type query failed; will retry on next call"
                        );
                        Err(())
                    }
                }
            })
            .await
        {
            Ok(mt) => *mt,
            Err(()) => MemberType::RealProfile,
        }
    }

    /// Access the user's [`Avatar`] helper.
    pub fn avatar(&self) -> &Avatar {
        &self.avatar
    }
}

/// User profile avatar helper (lazy-cached URL and downloaded image bytes).
#[derive(Debug, Clone)]
pub struct Avatar {
    user_id: i64,
    chat_id: i64,
    bot_id: Option<i64>,
    api: IrisApi,
    url_cache: Arc<OnceCell<Option<String>>>,
    bytes_cache: Arc<OnceCell<Option<Bytes>>>,
}

impl Avatar {
    pub(crate) fn new(user_id: i64, chat_id: i64, bot_id: Option<i64>, api: IrisApi) -> Self {
        Self {
            user_id,
            chat_id,
            bot_id,
            api,
            url_cache: Arc::new(OnceCell::new()),
            bytes_cache: Arc::new(OnceCell::new()),
        }
    }

    /// Lazy-cached original profile image URL (transient network errors are not permanently cached).
    pub async fn url(&self) -> Option<&str> {
        self.url_cache
            .get_or_try_init(|| async {
                // Prefer Iris v0.36+ /user/{id} (supports KakaoTalk 26.10+ encrypted user DB).
                match self.api.get_user(self.user_id).await {
                    Ok(Some(profile)) => {
                        if let Some(url) = profile.profile_image_url.filter(|s| !s.is_empty()) {
                            return Ok(Some(url));
                        }
                    }
                    Ok(None) => {}
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.user_id,
                            %err,
                            "Avatar::url /user lookup failed; falling back to SQL"
                        );
                    }
                }

                // Fallback to SQL: query db2.open_profile ONLY for the bot's own user_id;
                // query db2.friends for other real profile IDs, or room-scoped db2.open_chat_member.
                let sql_res = if self.bot_id == Some(self.user_id) {
                    self.api
                        .query(
                            "SELECT T2.o_profile_image_url \
                             FROM db1.chat_rooms AS T1 \
                             JOIN db2.open_profile AS T2 ON T1.link_id = T2.link_id \
                             WHERE T1.id = ? LIMIT 1",
                            vec![json!(self.chat_id)],
                        )
                        .await
                        .map(|r| {
                            r.first()
                                .and_then(|row| row.get("o_profile_image_url")?.clone())
                        })
                } else if self.user_id < OPENCHAT_USER_ID_THRESHOLD {
                    self.api
                        .query(
                            "SELECT original_profile_image_url, enc FROM db2.friends WHERE id = ? LIMIT 1",
                            vec![json!(self.user_id)],
                        )
                        .await
                        .map(|r| {
                            r.first()
                                .and_then(|row| row.get("original_profile_image_url")?.clone())
                        })
                } else {
                    self.api
                        .query(
                            "SELECT T2.original_profile_image_url, T2.enc \
                             FROM db1.chat_rooms AS T1 \
                             INNER JOIN db2.open_chat_member AS T2 ON T1.link_id = T2.link_id \
                             WHERE T2.user_id = ? AND T1.id = ? LIMIT 1",
                            vec![json!(self.user_id), json!(self.chat_id)],
                        )
                        .await
                        .map(|r| {
                            r.first()
                                .and_then(|row| row.get("original_profile_image_url")?.clone())
                        })
                };

                match sql_res {
                    Ok(Some(u)) if !u.is_empty() => Ok(Some(u)),
                    Ok(_) => Ok(None),
                    Err(ref err) if is_missing_table_error(err) => Ok(None),
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.user_id,
                            chat_id = self.chat_id,
                            %err,
                            "Avatar::url SQL fallback failed; will retry on next call"
                        );
                        Err(())
                    }
                }
            })
            .await
            .ok()
            .and_then(|opt| opt.as_deref())
    }

    /// Lazy-cached raw avatar image bytes downloaded from [`Avatar::url`].
    ///
    /// Transient download failures are not permanently cached.
    pub async fn bytes(&self) -> Option<&Bytes> {
        let url = self.url().await?.to_owned();
        self.bytes_cache
            .get_or_try_init(|| async move {
                match self.api.fetch_bytes(&url).await {
                    Ok(b) => Ok(Some(b)),
                    Err(err) => {
                        tracing::debug!(
                            user_id = self.user_id,
                            %url,
                            %err,
                            "Avatar::bytes fetch failed; will retry on next call"
                        );
                        Err(())
                    }
                }
            })
            .await
            .ok()
            .and_then(|opt| opt.as_ref())
    }

    /// Decode avatar bytes into `image::DynamicImage` (requires the `image` Cargo feature).
    #[cfg(feature = "image")]
    pub async fn decode(&self) -> Result<Option<image::DynamicImage>> {
        let Some(bytes) = self.bytes().await else {
            return Ok(None);
        };
        let img = image::load_from_memory(bytes).map_err(crate::Error::other)?;
        Ok(Some(img))
    }
}

fn is_missing_table_error(err: &crate::Error) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("no such table")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::QueryRow;
    use crate::error::Result;
    use crate::testing::MockIrisServer;

    #[tokio::test]
    async fn test_avatar_url_bot_vs_friend_vs_openchat_and_oncecell_retry() -> Result<()> {
        let server = MockIrisServer::start().await?;
        let api = IrisApi::new(server.endpoint().clone()).with_max_get_retries(0);

        let mut bot_row = QueryRow::new();
        bot_row.insert(
            "o_profile_image_url".into(),
            Some("https://cdn.example/bot.png".into()),
        );
        server.mock_query("db2.open_profile", vec![bot_row]);

        let mut friend_row = QueryRow::new();
        friend_row.insert(
            "original_profile_image_url".into(),
            Some("https://cdn.example/friend.png".into()),
        );
        server.mock_query("db2.friends", vec![friend_row]);

        let mut oc_row = QueryRow::new();
        oc_row.insert(
            "original_profile_image_url".into(),
            Some("https://cdn.example/openchat.png".into()),
        );
        server.mock_query("db2.open_chat_member", vec![oc_row]);

        // 1. Bot user -> db2.open_profile
        let bot_user = User::new(999_999, 2001, None, Some(999_999), api.clone());
        assert_eq!(
            bot_user.avatar().url().await,
            Some("https://cdn.example/bot.png")
        );

        // 2. Non-bot real-profile user (< 10_000_000_000) -> db2.friends (NOT bot's open_profile!)
        let friend_user = User::new(12345, 2001, None, Some(999_999), api.clone());
        assert_eq!(
            friend_user.avatar().url().await,
            Some("https://cdn.example/friend.png")
        );

        // 3. OpenChat member (>= 10_000_000_000) -> db2.open_chat_member
        let oc_user = User::new(10_000_000_042, 2001, None, Some(999_999), api.clone());
        assert_eq!(
            oc_user.avatar().url().await,
            Some("https://cdn.example/openchat.png")
        );

        // 4. OnceCell non-poisoning: when `/user/name/{id}` returns Ok(None) (unknown user)
        //    AND the SQL fallback hits a transient transport error (500/connection refused),
        //    OnceCell must NOT permanently cache None!
        //    Test with a dead endpoint first, then verify a live user with `/user/name/{id}` -> None
        //    doesn't poison if we point to a failing query mock.
        let mut name_row = QueryRow::new();
        name_row.insert("name".into(), Some("RecoveredFriend".into()));
        let server2 = MockIrisServer::start().await?;
        let api2 = IrisApi::new(server2.endpoint().clone()).with_max_get_retries(0);
        // Simulate `/query` returning HTTP 400 error via legacy mode? Instead use a raw tiny HTTP
        // server where first `/query` returns 500 and second returns the row!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let srv_handle = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut query_calls = 0usize;
            for _ in 0..4 {
                let Ok((mut s, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let n = s.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let (status, body) = if req.starts_with("GET /user/") {
                    ("200 OK", r#"{"success":true,"data":null}"#)
                } else {
                    query_calls += 1;
                    if query_calls == 1 {
                        ("500 Internal Server Error", r#"{"error":"transient"}"#)
                    } else {
                        (
                            "200 OK",
                            r#"{"data":[{"name":"RecoveredFriend","original_profile_image_url":"https://cdn.example/rec.png"}]}"#,
                        )
                    }
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            }
        });
        let ep = crate::IrisEndpoint::parse(&addr.to_string())?;
        let retry_api = IrisApi::new(ep).with_max_get_retries(0);
        let u = User::new(4242, 2001, None, Some(999_999), retry_api);
        // First call: /user/name/4242 -> Ok(None), /query -> 500 Err => returns None WITHOUT poisoning
        assert_eq!(u.name().await, None);
        // Second call: /user/name/4242 -> Ok(None), /query -> 200 => succeeds!
        assert_eq!(u.name().await, Some("RecoveredFriend"));
        srv_handle.abort();
        drop(api2);
        drop(server2);
        Ok(())
    }
}
