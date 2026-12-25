//! Async KakaoLink v4.0 template sender (Rust port of `iris.kakaolink`).
//!
//! Uses Iris's `GET /aot` endpoint to obtain the KakaoTalk session token, exchanges
//! it for a Kakao account TGT cookie, handles automatic TMS 2FA confirmation if
//! prompted, and dispatches custom template messages through `sharer.kakao.com`.

mod error;

use std::sync::Arc;
use std::time::Duration;

use base64::Engine;
use reqwest::Client;
use reqwest::cookie::Jar;
use reqwest::header::{HeaderMap, HeaderValue, REFERER, USER_AGENT};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::api::IrisApi;
use crate::endpoint::IrisEndpoint;
use crate::error::Result;
use crate::kv::KvStore;

pub use error::KakaoLinkError;

const DEFAULT_KAKAOTALK_VERSION: &str = "26.10.1";
const ANDROID_SDK_VER: u32 = 34;
const ANDROID_WEBVIEW_UA: &str = "Mozilla/5.0 (Linux; Android 14; SM-S918B Build/UP1A.231005.007; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/126.0.6478.122 Mobile Safari/537.36";

fn default_kakaotalk_version() -> String {
    std::env::var("IRIS_KAKAOTALK_VERSION")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_KAKAOTALK_VERSION.to_owned())
}

/// Where to search for the target receiver name in KakaoLink picker results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchFrom {
    #[default]
    All,
    Friends,
    Chatrooms,
}

/// Optional chat room type filter when searching KakaoLink picker results.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SearchRoomType {
    #[default]
    All,
    OpenMultiChat,
    MultiChat,
    DirectChat,
}

impl SearchRoomType {
    fn as_wire_str(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::OpenMultiChat => Some("OpenMultiChat"),
            Self::MultiChat => Some("MultiChat"),
            Self::DirectChat => Some("DirectChat"),
        }
    }
}

/// Request builder for sending a KakaoLink custom template message.
#[derive(Debug, Clone)]
pub struct KakaoLinkSendRequest {
    pub receiver_name: String,
    pub template_id: i64,
    pub template_args: Value,
    pub app_key: Option<String>,
    pub origin: Option<String>,
    pub search_exact: bool,
    pub search_from: SearchFrom,
    pub search_room_type: SearchRoomType,
}

impl KakaoLinkSendRequest {
    /// Create a send request with default search options (`search_exact = true`, `SearchFrom::All`, `SearchRoomType::All`).
    pub fn new(receiver_name: impl Into<String>, template_id: i64, template_args: Value) -> Self {
        Self {
            receiver_name: receiver_name.into(),
            template_id,
            template_args,
            app_key: None,
            origin: None,
            search_exact: true,
            search_from: SearchFrom::All,
            search_room_type: SearchRoomType::All,
        }
    }

    pub fn app_key(mut self, app_key: impl Into<String>) -> Self {
        self.app_key = Some(app_key.into());
        self
    }

    pub fn origin(mut self, origin: impl Into<String>) -> Self {
        self.origin = Some(origin.into());
        self
    }

    pub fn search_exact(mut self, exact: bool) -> Self {
        self.search_exact = exact;
        self
    }

    pub fn search_from(mut self, from: SearchFrom) -> Self {
        self.search_from = from;
        self
    }

    pub fn search_room_type(mut self, room_type: SearchRoomType) -> Self {
        self.search_room_type = room_type;
        self
    }
}

struct SessionState {
    client: Client,
}

impl SessionState {
    fn fresh(kakaotalk_version: &str) -> std::result::Result<Self, KakaoLinkError> {
        let jar = Arc::new(Jar::default());
        let client = Client::builder()
            .cookie_provider(jar)
            .default_headers(web_headers(kakaotalk_version)?)
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { client })
    }
}

/// Low-level async KakaoLink client (Rust port of `KakaoLinkModule.KakaoLink`).
#[derive(Clone)]
pub struct KakaoLink {
    iris_api: IrisApi,
    default_app_key: Option<String>,
    default_origin: Option<String>,
    kakaotalk_version: String,
    session: Arc<Mutex<SessionState>>,
}

impl std::fmt::Debug for KakaoLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KakaoLink")
            .field("iris_url", &self.iris_api.endpoint().authority())
            .field("has_default_app_key", &self.default_app_key.is_some())
            .field("default_origin", &self.default_origin)
            .field("kakaotalk_version", &self.kakaotalk_version)
            .finish()
    }
}

impl KakaoLink {
    /// Create a new `KakaoLink` client targeting an Iris server.
    pub fn new(
        iris_url: &str,
        default_app_key: Option<String>,
        default_origin: Option<String>,
    ) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        let kakaotalk_version = default_kakaotalk_version();
        let session = SessionState::fresh(&kakaotalk_version)?;
        Ok(Self {
            iris_api: IrisApi::new(endpoint),
            default_app_key,
            default_origin,
            kakaotalk_version,
            session: Arc::new(Mutex::new(session)),
        })
    }

    /// Override the KakaoTalk Android client version sent in KakaoLink auth headers
    /// (defaults to `IRIS_KAKAOTALK_VERSION` env var or `"26.10.1"`).
    pub fn with_kakaotalk_version(mut self, version: impl Into<String>) -> Result<Self> {
        self.kakaotalk_version = version.into();
        let fresh = SessionState::fresh(&self.kakaotalk_version)?;
        self.session = Arc::new(Mutex::new(fresh));
        Ok(self)
    }

    /// Pre-authenticate with Kakao account servers using Iris's `/aot` token.
    pub async fn init(&self) -> std::result::Result<(), KakaoLinkError> {
        let mut session = self.session.lock().await;
        self.login_locked(&mut session).await
    }

    /// Send a KakaoLink custom template message.
    pub async fn send(&self, req: KakaoLinkSendRequest) -> std::result::Result<(), KakaoLinkError> {
        let app_key = req
            .app_key
            .or_else(|| self.default_app_key.clone())
            .filter(|s| !s.is_empty())
            .ok_or(KakaoLinkError::MissingConfig)?;
        let origin = req
            .origin
            .or_else(|| self.default_origin.clone())
            .filter(|s| !s.is_empty())
            .ok_or(KakaoLinkError::MissingConfig)?;

        let ka = build_ka(&origin);
        let mut session = self.session.lock().await;

        let picker_data = self
            .get_picker_data_locked(
                &mut session,
                &app_key,
                &ka,
                req.template_id,
                &req.template_args,
            )
            .await?;

        let checksum = picker_data
            .get("checksum")
            .and_then(Value::as_str)
            .ok_or_else(|| KakaoLinkError::SendFailed("missing checksum in picker data".into()))?;
        let csrf = picker_data
            .get("csrfToken")
            .and_then(Value::as_str)
            .ok_or_else(|| KakaoLinkError::SendFailed("missing csrfToken in picker data".into()))?;
        let short_key = picker_data
            .get("shortKey")
            .and_then(Value::as_str)
            .ok_or_else(|| KakaoLinkError::SendFailed("missing shortKey in picker data".into()))?;

        let receiver = search_picker_receiver(
            &req.receiver_name,
            &picker_data,
            req.search_exact,
            req.search_from,
            req.search_room_type,
        )?;

        self.picker_send_locked(
            &session.client,
            &app_key,
            short_key,
            checksum,
            csrf,
            &receiver,
        )
        .await
    }

    async fn picker_send_locked(
        &self,
        client: &Client,
        app_key: &str,
        short_key: &str,
        checksum: &str,
        csrf: &str,
        receiver: &Value,
    ) -> std::result::Result<(), KakaoLinkError> {
        let receiver_json = serde_json::to_string(receiver)?;
        let receiver_b64 =
            base64::engine::general_purpose::URL_SAFE.encode(receiver_json.as_bytes());

        let res = client
            .post("https://sharer.kakao.com/picker/send")
            .form(&[
                ("app_key", app_key),
                ("short_key", short_key),
                ("checksum", checksum),
                ("_csrf", csrf),
                ("receiver", receiver_b64.as_str()),
            ])
            .send()
            .await?;

        if res.status().as_u16() == 400 || !res.status().is_success() {
            return Err(KakaoLinkError::SendFailed(format!(
                "picker/send returned HTTP {}",
                res.status()
            )));
        }
        Ok(())
    }

    async fn get_picker_data_locked(
        &self,
        session: &mut SessionState,
        app_key: &str,
        ka: &str,
        template_id: i64,
        template_args: &Value,
    ) -> std::result::Result<Value, KakaoLinkError> {
        let validation_params = serde_json::to_string(&json!({
            "link_ver": "4.0",
            "template_id": template_id,
            "template_args": template_args,
        }))?;

        let mut logged_in_this_attempt = false;
        let mut res = session
            .client
            .post("https://sharer.kakao.com/picker/link")
            .form(&[
                ("app_key", app_key),
                ("ka", ka),
                ("validation_action", "custom"),
                ("validation_params", validation_params.as_str()),
            ])
            .send()
            .await?;

        if res.url().path().starts_with("/login") || matches!(res.status().as_u16(), 401 | 403) {
            let continue_url = res
                .url()
                .query_pairs()
                .find(|(k, _)| k == "continue")
                .map(|(_, v)| v.into_owned());

            self.login_locked(session).await?;
            logged_in_this_attempt = true;

            res = if let Some(next_url) = continue_url {
                session.client.get(&next_url).send().await?
            } else {
                session
                    .client
                    .post("https://sharer.kakao.com/picker/link")
                    .form(&[
                        ("app_key", app_key),
                        ("ka", ka),
                        ("validation_action", "custom"),
                        ("validation_params", validation_params.as_str()),
                    ])
                    .send()
                    .await?
            };
        }

        if res.url().path().starts_with("/talk_tms_auth/service") {
            tracing::info!("KakaoLink: solving additional 2FA verification");
            let tfa_html = res.text().await?;
            let continue_url = self
                .solve_two_factor_auth(&session.client, &tfa_html)
                .await?;
            res = session.client.get(&continue_url).send().await?;
        }

        let html = res.text().await?;
        match parse_server_data(&html) {
            Ok(data) => Ok(data),
            Err(_) if !logged_in_this_attempt => {
                // Cookie may have expired without redirecting to `/login`; re-login once and retry.
                self.login_locked(session).await?;
                let mut retry_res = session
                    .client
                    .post("https://sharer.kakao.com/picker/link")
                    .form(&[
                        ("app_key", app_key),
                        ("ka", ka),
                        ("validation_action", "custom"),
                        ("validation_params", validation_params.as_str()),
                    ])
                    .send()
                    .await?;
                if retry_res.url().path().starts_with("/talk_tms_auth/service") {
                    let tfa_html = retry_res.text().await?;
                    let continue_url = self
                        .solve_two_factor_auth(&session.client, &tfa_html)
                        .await?;
                    retry_res = session.client.get(&continue_url).send().await?;
                }
                let retry_html = retry_res.text().await?;
                parse_server_data(&retry_html)
            }
            Err(err) => Err(err),
        }
    }

    async fn login_locked(
        &self,
        session: &mut SessionState,
    ) -> std::result::Result<(), KakaoLinkError> {
        let aot = self
            .iris_api
            .get_aot()
            .await
            .map_err(|e| KakaoLinkError::Authorization(e.to_string()))?;
        let authorization = aot.authorization();

        // Reset cookie jar cleanly before re-authenticating (no redundant check_authorized beforehand).
        *session = SessionState::fresh(&self.kakaotalk_version)?;

        let tgt_token = self.get_tgt_token(&session.client, &authorization).await?;
        self.submit_tgt_token(&session.client, &tgt_token).await?;

        if !self.check_authorized(&session.client).await? {
            tracing::warn!("KakaoLink: users/me check did not return VALID after TGT submission");
        }
        Ok(())
    }

    async fn solve_two_factor_auth(
        &self,
        client: &Client,
        tfa_html: &str,
    ) -> std::result::Result<String, KakaoLinkError> {
        let next_data_str = extract_between(
            tfa_html,
            r#"<script id="__NEXT_DATA__" type="application/json">"#,
            "</script>",
        )
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing __NEXT_DATA__ script".into()))?;

        let props: Value = serde_json::from_str(next_data_str.trim())
            .map_err(|e| KakaoLinkError::TwoFactorAuth(e.to_string()))?;

        let page_ctx = &props["props"]["pageProps"]["pageContext"];
        let token = page_ctx["context"]["token"]
            .as_str()
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA token".into()))?;
        let continue_url = page_ctx["context"]["continueUrl"]
            .as_str()
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA continueUrl".into()))?
            .to_owned();
        let csrf = page_ctx["commonContext"]["_csrf"]
            .as_str()
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA _csrf".into()))?;

        self.confirm_token(client, token).await?;

        let res = client
            .post("https://accounts.kakao.com/api/v2/talk_tms_auth/poll_from_service.json")
            .json(&json!({
                "_csrf": csrf,
                "token": token,
            }))
            .send()
            .await?;

        let body: Value = res.json().await?;
        if body.get("status").and_then(Value::as_i64) != Some(0) {
            return Err(KakaoLinkError::TwoFactorAuth(format!(
                "poll_from_service returned unexpected status: {body}"
            )));
        }

        Ok(continue_url)
    }

    async fn confirm_token(
        &self,
        client: &Client,
        two_factor_token: &str,
    ) -> std::result::Result<(), KakaoLinkError> {
        let sdk = ANDROID_SDK_VER.to_string();
        let res = client
            .get("https://auth.kakao.com/fa/main.html")
            .query(&[
                ("os", "android"),
                ("country_iso", "KR"),
                ("lang", "ko"),
                ("v", self.kakaotalk_version.as_str()),
                ("os_version", sdk.as_str()),
                ("page", "additional_auth_with_token"),
                ("additional_auth_token", two_factor_token),
                ("close_on_completion", "true"),
                ("talk_tms_auth_type", "from_service"),
            ])
            .send()
            .await?;

        let html = res.text().await?;
        let csrf = extract_between(&html, r#"<meta name="csrf-token" content=""#, "\"")
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing csrf-token meta tag".into()))?
            .trim();
        let options_raw = extract_between(&html, "var options =", "new PageBuilder()")
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing options JSON block".into()))?
            .trim_matches(|c: char| c.is_whitespace() || c == ';');

        let options: Value = serde_json::from_str(options_raw)
            .map_err(|e| KakaoLinkError::TwoFactorAuth(e.to_string()))?;
        let client_id = options["client_id"]
            .as_str()
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing client_id".into()))?;
        let additional_auth_token = options["additionalAuthToken"]
            .as_str()
            .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing additionalAuthToken".into()))?;

        let confirm_res = client
            .post("https://auth.kakao.com/talk_tms_auth/confirm_token.json")
            .form(&[
                ("client_id", client_id),
                ("lang", "ko"),
                ("os", "android"),
                ("v", self.kakaotalk_version.as_str()),
                ("webview_v", "2"),
                ("token", additional_auth_token),
                ("talk_tms_auth_type", "from_service"),
                ("authenticity_token", csrf),
            ])
            .send()
            .await?;

        let confirm_json: Value = confirm_res.json().await?;
        if confirm_json.get("status").and_then(Value::as_i64) != Some(0) {
            return Err(KakaoLinkError::TwoFactorAuth(format!(
                "confirm_token returned unexpected status: {confirm_json}"
            )));
        }
        Ok(())
    }

    async fn check_authorized(&self, client: &Client) -> std::result::Result<bool, KakaoLinkError> {
        let res = client
            .get("https://e.kakao.com/api/v1/users/me")
            .header(REFERER, HeaderValue::from_static("https://e.kakao.com/"))
            .send()
            .await?;
        if !res.status().is_success() {
            return Ok(false);
        }
        let Ok(body) = res.json::<Value>().await else {
            return Ok(false);
        };
        Ok(body["result"]["status"].as_str() == Some("VALID"))
    }

    async fn submit_tgt_token(
        &self,
        client: &Client,
        tgt_token: &str,
    ) -> std::result::Result<(), KakaoLinkError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "ka-tgt",
            HeaderValue::from_str(tgt_token)
                .map_err(|e| KakaoLinkError::Login(format!("invalid ka-tgt header: {e}")))?,
        );
        let res = client
            .get("https://e.kakao.com")
            .headers(headers)
            .send()
            .await?;
        res.error_for_status()?;
        Ok(())
    }

    async fn get_tgt_token(
        &self,
        client: &Client,
        token: &str,
    ) -> std::result::Result<String, KakaoLinkError> {
        let res = client
            .post("https://api-account.kakao.com/v1/auth/tgt")
            .headers(app_headers(token, &self.kakaotalk_version)?)
            .form(&[
                ("key_type", "talk_session_info"),
                ("key", token),
                ("referer", "talk"),
            ])
            .send()
            .await?;

        let body: Value = res.json().await?;
        if body.get("code").and_then(Value::as_i64) != Some(0) {
            return Err(KakaoLinkError::Login(format!(
                "TGT issuance failed: {body}"
            )));
        }
        body.get("token")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| KakaoLinkError::Login("missing token in TGT response".into()))
    }
}

/// High-level KakaoLink facade mirroring `iris.kakaolink.IrisLink` in `irispy-client`.
#[derive(Debug, Clone)]
pub struct IrisLink {
    iris_url: String,
    client: KakaoLink,
}

impl IrisLink {
    /// Create an `IrisLink` loading `kakaolink_config` (`app_key`, `origin`) from [`KvStore`].
    pub fn from_kv(iris_url: &str, kv: &KvStore) -> Result<Self> {
        let cfg = kv
            .kakaolink_config()?
            .ok_or(KakaoLinkError::MissingConfig)?;
        Self::new(iris_url, cfg.app_key, cfg.origin)
    }

    /// Create an `IrisLink` loading `kakaolink_config` from the default `iris.db`.
    pub fn from_default_kv(iris_url: &str) -> Result<Self> {
        let kv = KvStore::open_default()?;
        Self::from_kv(iris_url, &kv)
    }

    /// Create an `IrisLink` with explicit `app_key` and `origin`.
    pub fn new(
        iris_url: &str,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        let client = KakaoLink::new(
            endpoint.authority(),
            Some(app_key.into()),
            Some(origin.into()),
        )?;
        Ok(Self {
            iris_url: endpoint.authority().to_owned(),
            client,
        })
    }

    /// Override the KakaoTalk Android client version used in KakaoLink auth headers.
    pub fn with_kakaotalk_version(mut self, version: impl Into<String>) -> Result<Self> {
        self.client = self.client.with_kakaotalk_version(version)?;
        Ok(self)
    }

    /// Iris endpoint authority (`host:port`).
    pub fn iris_url(&self) -> &str {
        &self.iris_url
    }

    /// Pre-initialize Kakao account login session.
    pub async fn init(&self) -> Result<()> {
        self.client.init().await?;
        Ok(())
    }

    /// Send a KakaoLink custom template with full options.
    pub async fn send(&self, req: KakaoLinkSendRequest) -> Result<()> {
        self.client.send(req).await?;
        Ok(())
    }

    /// Shorthand to send a KakaoLink template using default exact matching across all chats/friends.
    pub async fn send_simple(
        &self,
        receiver_name: impl Into<String>,
        template_id: i64,
        template_args: Value,
    ) -> Result<()> {
        self.send(KakaoLinkSendRequest::new(
            receiver_name,
            template_id,
            template_args,
        ))
        .await
    }
}

// ── Internal Parsing & Encoding Helpers ────────────────────────────────────────

pub(crate) fn build_ka(origin: &str) -> String {
    let encoded_origin = quote_like_python(origin);
    format!(
        "sdk/1.43.5 os/javascript sdk_type/javascript lang/ko-KR device/Linux armv7l origin/{encoded_origin}"
    )
}

/// Matches Python `urllib.parse.quote(s)` (keeps unreserved ASCII + `/`).
fn quote_like_python(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.as_bytes() {
        let b = *byte;
        let is_safe = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/');
        if is_safe {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn app_headers(
    token: &str,
    kakaotalk_version: &str,
) -> std::result::Result<HeaderMap, KakaoLinkError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "A",
        HeaderValue::from_str(&format!("android/{kakaotalk_version}/ko"))
            .map_err(|e| KakaoLinkError::Login(e.to_string()))?,
    );
    headers.insert(
        "C",
        HeaderValue::from_str(&Uuid::new_v4().to_string())
            .map_err(|e| KakaoLinkError::Login(e.to_string()))?,
    );
    headers.insert(
        USER_AGENT,
        HeaderValue::from_str(&format!("KT/{kakaotalk_version} An/14 ko"))
            .map_err(|e| KakaoLinkError::Login(e.to_string()))?,
    );
    headers.insert(
        "Authorization",
        HeaderValue::from_str(token).map_err(|e| KakaoLinkError::Login(e.to_string()))?,
    );
    Ok(headers)
}

fn web_headers(kakaotalk_version: &str) -> std::result::Result<HeaderMap, KakaoLinkError> {
    let mut headers = HeaderMap::new();
    let ua = format!("{ANDROID_WEBVIEW_UA} KAKAOTALK/{kakaotalk_version} (INAPP)");
    headers.insert(
        USER_AGENT,
        HeaderValue::from_str(&ua).map_err(|e| KakaoLinkError::Login(e.to_string()))?,
    );
    headers.insert(
        "X-Requested-With",
        HeaderValue::from_static("com.kakao.talk"),
    );
    Ok(headers)
}

pub(crate) fn extract_between<'a>(haystack: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let after_start = haystack.split_once(start)?.1;
    Some(after_start.split_once(end)?.0)
}

pub(crate) fn parse_server_data(html: &str) -> std::result::Result<Value, KakaoLinkError> {
    let b64 = extract_between(html, r#"window.serverData = ""#, "\"")
        .ok_or_else(|| KakaoLinkError::Parse("missing window.serverData in picker HTML".into()))?
        .trim()
        .trim_end_matches('=');

    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(b64)
        .map_err(|e| KakaoLinkError::Parse(format!("invalid serverData base64: {e}")))?;

    let root: Value = serde_json::from_slice(&decoded)?;
    root.get("data")
        .cloned()
        .ok_or_else(|| KakaoLinkError::Parse("missing 'data' field in serverData".into()))
}

pub(crate) fn search_picker_receiver(
    receiver_name: &str,
    picker_data: &Value,
    search_exact: bool,
    search_from: SearchFrom,
    search_room_type: SearchRoomType,
) -> std::result::Result<Value, KakaoLinkError> {
    let mut candidates: Vec<&Value> = Vec::new();
    if matches!(search_from, SearchFrom::All | SearchFrom::Chatrooms)
        && let Some(chats) = picker_data.get("chats").and_then(Value::as_array)
    {
        candidates.extend(chats.iter());
    }
    if matches!(search_from, SearchFrom::All | SearchFrom::Friends)
        && let Some(friends) = picker_data.get("friends").and_then(Value::as_array)
    {
        candidates.extend(friends.iter());
    }

    let wanted_room_type = search_room_type.as_wire_str();

    for receiver in candidates {
        if let Some(wanted) = wanted_room_type {
            // When a specific room type is requested, candidates without a matching
            // `chat_room_type` (including `friends` entries) must NOT match.
            let chat_type = receiver.get("chat_room_type").and_then(Value::as_str);
            if chat_type != Some(wanted) {
                continue;
            }
        }

        let current_title = receiver
            .get("title")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| receiver.get("profile_nickname").and_then(Value::as_str))
            .unwrap_or("");

        let matched = if search_exact {
            current_title == receiver_name
        } else {
            current_title.contains(receiver_name)
        };

        if matched {
            return Ok(receiver.clone());
        }
    }

    Err(KakaoLinkError::ReceiverNotFound(receiver_name.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_ka_matches_python_quote() {
        let ka = build_ka("https://example.com");
        assert!(ka.ends_with("origin/https%3A//example.com"));
    }

    #[test]
    fn test_parse_server_data_and_receiver_search() {
        let payload = json!({
            "data": {
                "checksum": "chk",
                "csrfToken": "csrf",
                "shortKey": "sk",
                "chats": [
                    { "title": "개발팀", "chat_room_type": "MultiChat", "id": 1 },
                    { "title": "오픈채팅 개발방", "chat_room_type": "OpenMultiChat", "id": 2 }
                ],
                "friends": [
                    { "profile_nickname": "홍길동", "id": 3 }
                ]
            }
        });
        let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap());
        let html = format!(r#"<html><script>window.serverData = "{b64}"</script></html>"#);

        let data = parse_server_data(&html).unwrap();
        assert_eq!(data["shortKey"], "sk");

        let exact = search_picker_receiver(
            "개발팀",
            &data,
            true,
            SearchFrom::Chatrooms,
            SearchRoomType::MultiChat,
        )
        .unwrap();
        assert_eq!(exact["id"], 1);

        let partial_open = search_picker_receiver(
            "개발",
            &data,
            false,
            SearchFrom::Chatrooms,
            SearchRoomType::OpenMultiChat,
        )
        .unwrap();
        assert_eq!(partial_open["id"], 2);

        let friend = search_picker_receiver(
            "홍길동",
            &data,
            true,
            SearchFrom::Friends,
            SearchRoomType::All,
        )
        .unwrap();
        assert_eq!(friend["id"], 3);

        // Friends lack `chat_room_type` and must NOT bypass an explicit SearchRoomType filter.
        assert!(matches!(
            search_picker_receiver(
                "홍길동",
                &data,
                true,
                SearchFrom::All,
                SearchRoomType::OpenMultiChat
            ),
            Err(KakaoLinkError::ReceiverNotFound(_))
        ));

        assert!(matches!(
            search_picker_receiver("없는방", &data, true, SearchFrom::All, SearchRoomType::All),
            Err(KakaoLinkError::ReceiverNotFound(_))
        ));
    }
}
