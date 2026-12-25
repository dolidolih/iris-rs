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
use reqwest::cookie::{CookieStore, Jar};
use reqwest::header::{HeaderMap, HeaderValue, ORIGIN, REFERER, USER_AGENT};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::api::{IrisApi, json_as_i64};
use crate::endpoint::IrisEndpoint;
use crate::error::Result;
use crate::kv::KvStore;

pub use error::KakaoLinkError;

const DEFAULT_KAKAOTALK_VERSION: &str = "26.10.1";
const ANDROID_SDK_VER: u32 = 34;
const ANDROID_WEBVIEW_UA: &str = "Mozilla/5.0 (Linux; Android 14; SM-S918B Build/UP1A.231005.007; wv) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/126.0.6478.122 Mobile Safari/537.36";

#[derive(Debug, Clone)]
pub(crate) struct KakaoLinkEndpoints {
    pub api_account_base: String,
    pub e_kakao_base: String,
    pub sharer_base: String,
    pub accounts_base: String,
    pub auth_base: String,
    pub allow_insecure_continue_host: Option<String>,
}

impl Default for KakaoLinkEndpoints {
    fn default() -> Self {
        Self {
            api_account_base: "https://api-account.kakao.com".into(),
            e_kakao_base: "https://e.kakao.com".into(),
            sharer_base: "https://sharer.kakao.com".into(),
            accounts_base: "https://accounts.kakao.com".into(),
            auth_base: "https://auth.kakao.com".into(),
            allow_insecure_continue_host: None,
        }
    }
}

impl KakaoLinkEndpoints {
    /// Point all KakaoLink HTTP calls to a single local mock server (used by `MockIrisServer` / `TestApp`).
    pub(crate) fn mock_local(base: &str) -> Self {
        let trimmed = base.trim_end_matches('/').to_owned();
        let host = url::Url::parse(&trimmed)
            .ok()
            .and_then(|u| u.host_str().map(str::to_ascii_lowercase));
        Self {
            api_account_base: trimmed.clone(),
            e_kakao_base: trimmed.clone(),
            sharer_base: trimmed.clone(),
            accounts_base: trimmed.clone(),
            auth_base: trimmed,
            allow_insecure_continue_host: host,
        }
    }
}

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
    OpenDirectChat,
    MultiChat,
    DirectChat,
    MemoChat,
}

impl SearchRoomType {
    fn as_wire_str(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::OpenMultiChat => Some("OpenMultiChat"),
            Self::OpenDirectChat => Some("OpenDirectChat"),
            Self::MultiChat => Some("MultiChat"),
            Self::DirectChat => Some("DirectChat"),
            Self::MemoChat => Some("MemoChat"),
        }
    }
}

/// Request builder for sending a KakaoLink custom/default/scrap template message.
#[derive(Debug, Clone)]
pub struct KakaoLinkSendRequest {
    pub receiver_name: String,
    /// Optional KakaoTalk room/receiver ID matched before falling back to `receiver_name`
    /// (prevents collisions when multiple chat rooms share the same title).
    pub receiver_id: Option<i64>,
    pub template_id: i64,
    pub template_args: Value,
    /// Kakao sharer `validation_action` (`"custom"`, `"default"`, or `"scrap"`; default `"custom"`).
    pub validation_action: String,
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
            receiver_id: None,
            template_id,
            template_args,
            validation_action: "custom".into(),
            app_key: None,
            origin: None,
            search_exact: true,
            search_from: SearchFrom::All,
            search_room_type: SearchRoomType::All,
        }
    }

    /// Match a specific receiver/room ID first before falling back to `receiver_name`.
    pub fn receiver_id(mut self, receiver_id: i64) -> Self {
        self.receiver_id = Some(receiver_id);
        self
    }

    /// Override `validation_action` (defaults to `"custom"`; e.g. `"default"` or `"scrap"`).
    pub fn validation_action(mut self, action: impl Into<String>) -> Self {
        self.validation_action = action.into();
        self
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
    jar: Arc<Jar>,
}

impl SessionState {
    fn fresh(kakaotalk_version: &str) -> std::result::Result<Self, KakaoLinkError> {
        let jar = Arc::new(Jar::default());
        let client = Client::builder()
            .cookie_provider(Arc::clone(&jar))
            .default_headers(web_headers(kakaotalk_version)?)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { client, jar })
    }
}

/// Low-level async KakaoLink client (Rust port of `KakaoLinkModule.KakaoLink`).
#[derive(Clone)]
pub struct KakaoLink {
    iris_api: IrisApi,
    default_app_key: Option<String>,
    default_origin: Option<String>,
    kakaotalk_version: String,
    urls: KakaoLinkEndpoints,
    session: Arc<Mutex<SessionState>>,
}

impl std::fmt::Debug for KakaoLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KakaoLink")
            .field("iris_url", &self.iris_api.endpoint().http_base())
            .field("has_default_app_key", &self.default_app_key.is_some())
            .field("default_origin", &self.default_origin)
            .field("kakaotalk_version", &self.kakaotalk_version)
            .finish()
    }
}

impl KakaoLink {
    /// Create a new `KakaoLink` client reusing an existing [`IrisApi`] (preserving timeout,
    /// retries, and custom HTTP client settings).
    pub fn with_api(
        iris_api: IrisApi,
        default_app_key: Option<String>,
        default_origin: Option<String>,
    ) -> Result<Self> {
        let kakaotalk_version = default_kakaotalk_version();
        let session = SessionState::fresh(&kakaotalk_version)?;
        Ok(Self {
            iris_api,
            default_app_key,
            default_origin,
            kakaotalk_version,
            urls: KakaoLinkEndpoints::default(),
            session: Arc::new(Mutex::new(session)),
        })
    }

    /// Create a new `KakaoLink` client targeting an already-parsed [`IrisEndpoint`].
    pub fn from_endpoint(
        endpoint: IrisEndpoint,
        default_app_key: Option<String>,
        default_origin: Option<String>,
    ) -> Result<Self> {
        Self::with_api(IrisApi::new(endpoint), default_app_key, default_origin)
    }

    pub(crate) fn with_mock_local_endpoints(mut self, mock_base: &str) -> Self {
        self.urls = KakaoLinkEndpoints::mock_local(mock_base);
        self
    }

    pub(crate) fn with_iris_api(mut self, api: IrisApi) -> Self {
        self.iris_api = api;
        self
    }

    /// Create a new `KakaoLink` client targeting an Iris server.
    pub fn new(
        iris_url: &str,
        default_app_key: Option<String>,
        default_origin: Option<String>,
    ) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        Self::from_endpoint(endpoint, default_app_key, default_origin)
    }

    /// Access the normalized [`IrisEndpoint`] used for `/aot` requests.
    pub fn endpoint(&self) -> &IrisEndpoint {
        self.iris_api.endpoint()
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

        for attempt in 0..2 {
            let picker_data = self
                .get_picker_data_locked(
                    &mut session,
                    &app_key,
                    &ka,
                    &req.validation_action,
                    req.template_id,
                    &req.template_args,
                )
                .await?;

            let checksum = picker_data
                .get("checksum")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    KakaoLinkError::SendFailed("missing checksum in picker data".into())
                })?;
            let csrf = picker_data
                .get("csrfToken")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    KakaoLinkError::SendFailed("missing csrfToken in picker data".into())
                })?;
            let short_key = picker_data
                .get("shortKey")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    KakaoLinkError::SendFailed("missing shortKey in picker data".into())
                })?;

            let receiver = search_picker_receiver_with_id(
                &req.receiver_name,
                req.receiver_id,
                &picker_data,
                req.search_exact,
                req.search_from,
                req.search_room_type,
            )?;

            match self
                .picker_send_locked(
                    &session.client,
                    &app_key,
                    short_key,
                    checksum,
                    csrf,
                    &receiver,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(KakaoLinkError::Login(_)) if attempt == 0 => {
                    // Session expired between `/picker/link` and `/picker/send`; re-login once and retry.
                    self.login_locked(&mut session).await?;
                }
                Err(err) => return Err(err),
            }
        }

        Err(KakaoLinkError::Login(
            "picker/send redirected to authentication page after re-login".into(),
        ))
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
        let send_url = format!("{}/picker/send", self.urls.sharer_base);
        let origin_hdr = HeaderValue::from_str(&self.urls.sharer_base)
            .unwrap_or_else(|_| HeaderValue::from_static("https://sharer.kakao.com"));
        let referer_hdr = HeaderValue::from_str(&format!("{}/picker/link", self.urls.sharer_base))
            .unwrap_or_else(|_| HeaderValue::from_static("https://sharer.kakao.com/picker/link"));

        let res = client
            .post(send_url)
            .header(ORIGIN, origin_hdr)
            .header(REFERER, referer_hdr)
            .form(&[
                ("app_key", app_key),
                ("short_key", short_key),
                ("checksum", checksum),
                ("_csrf", csrf),
                ("receiver", receiver_b64.as_str()),
            ])
            .send()
            .await?;

        let final_url = res.url().clone();
        let status = res.status();
        if final_url.path().starts_with("/login") || final_url.path().starts_with("/talk_tms_auth")
        {
            return Err(KakaoLinkError::Login(format!(
                "picker/send redirected to authentication page: {}",
                final_url.as_str()
            )));
        }
        if !status.is_success() {
            let body = res.text().await.unwrap_or_default();
            let snippet = truncate_snippet(&body, 240);
            let msg = if snippet.is_empty() {
                format!("picker/send returned HTTP {status}")
            } else {
                format!("picker/send returned HTTP {status}: {snippet}")
            };
            return Err(KakaoLinkError::SendFailed(msg));
        }
        Ok(())
    }

    async fn get_picker_data_locked(
        &self,
        session: &mut SessionState,
        app_key: &str,
        ka: &str,
        validation_action: &str,
        template_id: i64,
        template_args: &Value,
    ) -> std::result::Result<Value, KakaoLinkError> {
        let validation_params = if validation_action == "custom" {
            serde_json::to_string(&json!({
                "link_ver": "4.0",
                "template_id": template_id,
                "template_args": template_args,
            }))?
        } else {
            serde_json::to_string(&json!({
                "link_ver": "4.0",
                "template_object": template_args,
            }))?
        };

        // Cold start: authenticate first before sending `app_key` & `template_args` to sharer.
        let mut logged_in_this_attempt = false;
        if !has_kakao_session_cookies_for(&session.jar, &self.urls.sharer_base) {
            self.login_locked(session).await?;
            logged_in_this_attempt = true;
        }

        let picker_url = format!("{}/picker/link", self.urls.sharer_base);
        let origin_hdr = HeaderValue::from_str(&self.urls.sharer_base)
            .unwrap_or_else(|_| HeaderValue::from_static("https://sharer.kakao.com"));
        let referer_hdr = HeaderValue::from_str(&format!("{}/", self.urls.sharer_base))
            .unwrap_or_else(|_| HeaderValue::from_static("https://sharer.kakao.com/"));

        let mut res = session
            .client
            .post(&picker_url)
            .header(ORIGIN, origin_hdr.clone())
            .header(REFERER, referer_hdr.clone())
            .form(&[
                ("app_key", app_key),
                ("ka", ka),
                ("validation_action", validation_action),
                ("validation_params", validation_params.as_str()),
            ])
            .send()
            .await?;

        if res.url().path().starts_with("/login") || matches!(res.status().as_u16(), 401 | 403) {
            let login_url = res.url().clone();
            let continue_url = login_url
                .query_pairs()
                .find(|(k, _)| k == "continue")
                .map(|(_, v)| v.into_owned());

            self.login_locked(session).await?;
            logged_in_this_attempt = true;

            res = if let Some(next_url) = continue_url {
                let safe_url = self.validate_continue_url(&next_url, &login_url)?;
                let mut req = session.client.get(safe_url);
                if let Ok(referer) = HeaderValue::from_str(login_url.as_str()) {
                    req = req.header(REFERER, referer);
                }
                req.send().await?
            } else {
                session
                    .client
                    .post(&picker_url)
                    .header(ORIGIN, origin_hdr.clone())
                    .header(REFERER, referer_hdr.clone())
                    .form(&[
                        ("app_key", app_key),
                        ("ka", ka),
                        ("validation_action", validation_action),
                        ("validation_params", validation_params.as_str()),
                    ])
                    .send()
                    .await?
            };
        }

        if res.url().path().starts_with("/talk_tms_auth/service") {
            tracing::info!("KakaoLink: solving additional 2FA verification");
            let tfa_url = res.url().clone();
            if !res.status().is_success() {
                let status = res.status();
                let body = res.text().await.unwrap_or_default();
                let snippet = truncate_snippet(&body, 240);
                return Err(KakaoLinkError::TwoFactorAuth(format!(
                    "2FA page returned HTTP {status}: {snippet}"
                )));
            }
            let tfa_html = res.text().await?;
            let continue_url = self
                .solve_two_factor_auth(&session.client, &tfa_url, &tfa_html)
                .await?;
            let mut req = session.client.get(continue_url);
            if let Ok(referer) = HeaderValue::from_str(tfa_url.as_str()) {
                req = req.header(REFERER, referer);
            }
            res = req.send().await?;
        }

        if res.url().path().starts_with("/login") {
            return Err(KakaoLinkError::Login(format!(
                "picker/link redirected to login page: {}",
                res.url().as_str()
            )));
        }

        let status = res.status();
        if !status.is_success() {
            let body = res.text().await.unwrap_or_default();
            let snippet = truncate_snippet(&body, 240);
            let msg = if snippet.is_empty() {
                format!("picker/link returned HTTP {status}")
            } else {
                format!("picker/link returned HTTP {status}: {snippet}")
            };
            return Err(KakaoLinkError::SendFailed(msg));
        }

        let html = res.text().await?;
        match parse_server_data(&html) {
            Ok(data) => Ok(data),
            Err(_) if !logged_in_this_attempt => {
                // Cookie may have expired without redirecting to `/login`; re-login once and retry.
                self.login_locked(session).await?;
                let mut retry_res = session
                    .client
                    .post(&picker_url)
                    .header(ORIGIN, origin_hdr)
                    .header(REFERER, referer_hdr)
                    .form(&[
                        ("app_key", app_key),
                        ("ka", ka),
                        ("validation_action", validation_action),
                        ("validation_params", validation_params.as_str()),
                    ])
                    .send()
                    .await?;
                if retry_res.url().path().starts_with("/login") {
                    return Err(KakaoLinkError::Login(format!(
                        "picker/link redirected to login after re-login: {}",
                        retry_res.url().as_str()
                    )));
                }
                if retry_res.url().path().starts_with("/talk_tms_auth/service") {
                    let tfa_url = retry_res.url().clone();
                    if !retry_res.status().is_success() {
                        let status = retry_res.status();
                        let body = retry_res.text().await.unwrap_or_default();
                        let snippet = truncate_snippet(&body, 240);
                        return Err(KakaoLinkError::TwoFactorAuth(format!(
                            "2FA page returned HTTP {status}: {snippet}"
                        )));
                    }
                    let tfa_html = retry_res.text().await?;
                    let continue_url = self
                        .solve_two_factor_auth(&session.client, &tfa_url, &tfa_html)
                        .await?;
                    let mut req = session.client.get(continue_url);
                    if let Ok(referer) = HeaderValue::from_str(tfa_url.as_str()) {
                        req = req.header(REFERER, referer);
                    }
                    retry_res = req.send().await?;
                }
                let retry_status = retry_res.status();
                if !retry_status.is_success() {
                    let body = retry_res.text().await.unwrap_or_default();
                    let snippet = truncate_snippet(&body, 240);
                    let msg = if snippet.is_empty() {
                        format!("picker/link retry returned HTTP {retry_status}")
                    } else {
                        format!("picker/link retry returned HTTP {retry_status}: {snippet}")
                    };
                    return Err(KakaoLinkError::SendFailed(msg));
                }
                let retry_html = retry_res.text().await?;
                parse_server_data(&retry_html)
            }
            Err(err) => Err(err),
        }
    }

    fn validate_continue_url(
        &self,
        raw: &str,
        base_url: &url::Url,
    ) -> std::result::Result<url::Url, KakaoLinkError> {
        if let Some(ref allowed_host) = self.urls.allow_insecure_continue_host {
            let trimmed = raw.trim();
            let resolved = if trimmed.starts_with('/') {
                base_url.join(trimmed)
            } else {
                url::Url::parse(trimmed)
            }
            .map_err(|e| KakaoLinkError::Login(format!("invalid continue URL '{trimmed}': {e}")))?;
            if resolved.host_str().map(str::to_ascii_lowercase).as_deref()
                == Some(allowed_host.as_str())
            {
                return Ok(resolved);
            }
        }
        validate_kakao_continue_url(raw, base_url)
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

        // Verify that `e.kakao.com` issued `.kakao.com` auth cookies (e.g. `_kawlt`, `_karmt`)
        // visible to `sharer.kakao.com`. Note: Kakao removed `e.kakao.com/api/v1/users/me` (404),
        // so cookie issuance is both faster and reliable.
        if !has_kakao_session_cookies_for(&session.jar, &self.urls.sharer_base) {
            return Err(KakaoLinkError::Login(
                "e.kakao.com did not issue Kakao session cookies after TGT submission".into(),
            ));
        }
        Ok(())
    }

    async fn solve_two_factor_auth(
        &self,
        client: &Client,
        tfa_url: &url::Url,
        tfa_html: &str,
    ) -> std::result::Result<url::Url, KakaoLinkError> {
        let tfa = parse_tfa_next_data(tfa_html)?;
        let validated_continue = self.validate_continue_url(&tfa.continue_url, tfa_url)?;

        self.confirm_token(client, &tfa.token).await?;

        const MAX_POLL_ATTEMPTS: usize = 3;
        let referer = HeaderValue::from_str(tfa_url.as_str())
            .unwrap_or_else(|_| HeaderValue::from_static("https://accounts.kakao.com/"));
        let origin_hdr = HeaderValue::from_str(&self.urls.accounts_base)
            .unwrap_or_else(|_| HeaderValue::from_static("https://accounts.kakao.com"));
        let poll_url = format!(
            "{}/api/v2/talk_tms_auth/poll_from_service.json",
            self.urls.accounts_base
        );
        let mut last_err = None;

        for attempt in 0..MAX_POLL_ATTEMPTS {
            let res = client
                .post(&poll_url)
                .header(ORIGIN, origin_hdr.clone())
                .header(REFERER, referer.clone())
                .json(&json!({
                    "_csrf": tfa.csrf,
                    "token": tfa.token,
                }))
                .send()
                .await?;

            let status = res.status();
            if !status.is_success() {
                let body = res.text().await.unwrap_or_default();
                let snippet = truncate_snippet(&body, 240);
                last_err = Some(if snippet.is_empty() {
                    format!("poll_from_service returned HTTP {status}")
                } else {
                    format!("poll_from_service returned HTTP {status}: {snippet}")
                });
            } else {
                let body: Value = res.json().await?;
                if body.get("status").and_then(Value::as_i64) == Some(0) {
                    return Ok(validated_continue);
                }
                last_err = Some(format!(
                    "poll_from_service returned unexpected status: {body}"
                ));
            }

            if attempt + 1 < MAX_POLL_ATTEMPTS {
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        }

        Err(KakaoLinkError::TwoFactorAuth(
            last_err.unwrap_or_else(|| "poll_from_service failed".into()),
        ))
    }

    async fn confirm_token(
        &self,
        client: &Client,
        two_factor_token: &str,
    ) -> std::result::Result<(), KakaoLinkError> {
        let sdk = ANDROID_SDK_VER.to_string();
        let main_html_url = format!("{}/fa/main.html", self.urls.auth_base);
        let accounts_referer = HeaderValue::from_str(&format!("{}/", self.urls.accounts_base))
            .unwrap_or_else(|_| HeaderValue::from_static("https://accounts.kakao.com/"));
        let res = client
            .get(&main_html_url)
            .header(REFERER, accounts_referer)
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

        let main_url = res.url().clone();
        let status = res.status();
        if !status.is_success() {
            let body = res.text().await.unwrap_or_default();
            let snippet = truncate_snippet(&body, 240);
            let msg = if snippet.is_empty() {
                format!("fa/main.html returned HTTP {status}")
            } else {
                format!("fa/main.html returned HTTP {status}: {snippet}")
            };
            return Err(KakaoLinkError::TwoFactorAuth(msg));
        }

        let html = res.text().await?;
        let confirm_data = parse_confirm_page(&html)?;
        let confirm_referer = HeaderValue::from_str(main_url.as_str())
            .unwrap_or_else(|_| HeaderValue::from_static("https://auth.kakao.com/fa/main.html"));
        let auth_origin = HeaderValue::from_str(&self.urls.auth_base)
            .unwrap_or_else(|_| HeaderValue::from_static("https://auth.kakao.com"));
        let confirm_url = format!("{}/talk_tms_auth/confirm_token.json", self.urls.auth_base);

        let confirm_res = client
            .post(confirm_url)
            .header(ORIGIN, auth_origin)
            .header(REFERER, confirm_referer)
            .form(&[
                ("client_id", confirm_data.client_id.as_str()),
                ("lang", "ko"),
                ("os", "android"),
                ("v", self.kakaotalk_version.as_str()),
                ("webview_v", "2"),
                ("token", confirm_data.additional_auth_token.as_str()),
                ("talk_tms_auth_type", "from_service"),
                ("authenticity_token", confirm_data.csrf.as_str()),
            ])
            .send()
            .await?;

        let confirm_status = confirm_res.status();
        if !confirm_status.is_success() {
            let body = confirm_res.text().await.unwrap_or_default();
            let snippet = truncate_snippet(&body, 240);
            let msg = if snippet.is_empty() {
                format!("confirm_token returned HTTP {confirm_status}")
            } else {
                format!("confirm_token returned HTTP {confirm_status}: {snippet}")
            };
            return Err(KakaoLinkError::TwoFactorAuth(msg));
        }

        let confirm_json: Value = confirm_res.json().await?;
        if confirm_json.get("status").and_then(Value::as_i64) != Some(0) {
            return Err(KakaoLinkError::TwoFactorAuth(format!(
                "confirm_token returned unexpected status: {confirm_json}"
            )));
        }
        Ok(())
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
            .get(&self.urls.e_kakao_base)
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
        let tgt_url = format!("{}/v1/auth/tgt", self.urls.api_account_base);
        let res = client
            .post(tgt_url)
            .headers(app_headers(token, &self.kakaotalk_version)?)
            .form(&[
                ("key_type", "talk_session_info"),
                ("key", token),
                ("referer", "talk"),
            ])
            .send()
            .await?;

        let status = res.status();
        if !status.is_success() {
            let body = res.text().await.unwrap_or_default();
            let snippet = truncate_snippet(&body, 240);
            let msg = if snippet.is_empty() {
                format!("TGT endpoint returned HTTP {status}")
            } else {
                format!("TGT endpoint returned HTTP {status}: {snippet}")
            };
            return Err(KakaoLinkError::Login(msg));
        }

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

    /// Create an `IrisLink` reusing an existing [`IrisApi`] with explicit `app_key` and `origin`.
    pub fn with_api(
        api: IrisApi,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<Self> {
        let authority = api.endpoint().authority().to_owned();
        let client = KakaoLink::with_api(api, Some(app_key.into()), Some(origin.into()))?;
        Ok(Self {
            iris_url: authority,
            client,
        })
    }

    /// Re-target this `IrisLink` to a new [`IrisApi`] (preserving credentials & version).
    pub(crate) fn retarget_api(&self, api: IrisApi) -> Self {
        let authority = api.endpoint().authority().to_owned();
        Self {
            iris_url: authority,
            client: self.client.clone().with_iris_api(api),
        }
    }

    /// Re-target all KakaoLink HTTP hosts to a local mock server (used by `TestApp`).
    pub(crate) fn with_mock_local_endpoints(&self, mock_base: &str) -> Self {
        Self {
            iris_url: self.iris_url.clone(),
            client: self.client.clone().with_mock_local_endpoints(mock_base),
        }
    }

    /// Create an `IrisLink` with explicit `app_key` and `origin`.
    pub fn new(
        iris_url: &str,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<Self> {
        let endpoint = IrisEndpoint::parse(iris_url)?;
        let authority = endpoint.authority().to_owned();
        let client = KakaoLink::from_endpoint(endpoint, Some(app_key.into()), Some(origin.into()))?;
        Ok(Self {
            iris_url: authority,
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

    /// Access the full normalized [`IrisEndpoint`] (preserving scheme and base path).
    pub fn endpoint(&self) -> &IrisEndpoint {
        self.client.endpoint()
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

fn has_kakao_session_cookies_for(jar: &Jar, sharer_base: &str) -> bool {
    let probe = format!("{}/picker/link", sharer_base.trim_end_matches('/'));
    let Ok(sharer_url) = url::Url::parse(&probe) else {
        return false;
    };
    let Some(header) = jar.cookies(&sharer_url) else {
        return false;
    };
    let Ok(raw) = header.to_str() else {
        return false;
    };
    raw.split(';').any(|pair| {
        let Some((name, value)) = pair.trim().split_once('=') else {
            return false;
        };
        matches!(name.trim(), "_kawlt" | "_karmt" | "_kawltea" | "_karmtea")
            && !value.trim().is_empty()
    })
}

#[cfg(test)]
fn has_kakao_session_cookies(jar: &Jar) -> bool {
    has_kakao_session_cookies_for(jar, "https://sharer.kakao.com")
}

pub(crate) fn extract_between<'a>(haystack: &'a str, start: &str, end: &str) -> Option<&'a str> {
    let after_start = haystack.split_once(start)?.1;
    Some(after_start.split_once(end)?.0)
}

fn truncate_snippet(body: &str, max_chars: usize) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    trimmed.chars().take(max_chars).collect()
}

/// Validate a Kakao redirect/continue URL before sending authenticated session cookies to it.
///
/// Resolves relative `/...` paths safely against `base_url` and enforces `https://` with
/// host `kakao.com` or `*.kakao.com` (preventing open-redirect cookie leaks).
pub(crate) fn validate_kakao_continue_url(
    raw: &str,
    base_url: &url::Url,
) -> std::result::Result<url::Url, KakaoLinkError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(KakaoLinkError::Login("empty continue URL".into()));
    }

    let resolved = if trimmed.starts_with('/') {
        base_url.join(trimmed).map_err(|e| {
            KakaoLinkError::Login(format!("invalid relative continue URL '{trimmed}': {e}"))
        })?
    } else {
        url::Url::parse(trimmed)
            .map_err(|e| KakaoLinkError::Login(format!("invalid continue URL '{trimmed}': {e}")))?
    };

    if resolved.scheme() != "https" {
        return Err(KakaoLinkError::Login(format!(
            "refusing non-HTTPS continue URL: {}",
            resolved.as_str()
        )));
    }
    if !resolved.username().is_empty() || resolved.password().is_some() {
        return Err(KakaoLinkError::Login(format!(
            "refusing continue URL with embedded credentials: {}",
            resolved.as_str()
        )));
    }

    let host = resolved
        .host_str()
        .map(|h| h.trim_end_matches('.').to_ascii_lowercase())
        .unwrap_or_default();
    if host != "kakao.com" && !host.ends_with(".kakao.com") {
        return Err(KakaoLinkError::Login(format!(
            "refusing untrusted continue URL host '{host}'"
        )));
    }

    Ok(resolved)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TfaNextData {
    pub token: String,
    pub continue_url: String,
    pub csrf: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConfirmPageData {
    pub csrf: String,
    pub client_id: String,
    pub additional_auth_token: String,
}

pub(crate) fn parse_tfa_next_data(
    tfa_html: &str,
) -> std::result::Result<TfaNextData, KakaoLinkError> {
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
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA token".into()))?
        .to_owned();
    let continue_url = page_ctx["context"]["continueUrl"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA continueUrl".into()))?
        .to_owned();
    let csrf = page_ctx["commonContext"]["_csrf"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing 2FA _csrf".into()))?
        .to_owned();

    Ok(TfaNextData {
        token,
        continue_url,
        csrf,
    })
}

pub(crate) fn parse_confirm_page(
    html: &str,
) -> std::result::Result<ConfirmPageData, KakaoLinkError> {
    let csrf = extract_between(html, r#"<meta name="csrf-token" content=""#, "\"")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing csrf-token meta tag".into()))?
        .to_owned();
    let options_raw = extract_between(html, "var options =", "new PageBuilder()")
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing options JSON block".into()))?
        .trim_matches(|c: char| c.is_whitespace() || c == ';');

    let options: Value = serde_json::from_str(options_raw)
        .map_err(|e| KakaoLinkError::TwoFactorAuth(e.to_string()))?;
    let client_id = options["client_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing client_id".into()))?
        .to_owned();
    let additional_auth_token = options["additionalAuthToken"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| KakaoLinkError::TwoFactorAuth("missing additionalAuthToken".into()))?
        .to_owned();

    Ok(ConfirmPageData {
        csrf,
        client_id,
        additional_auth_token,
    })
}

pub(crate) fn parse_server_data(html: &str) -> std::result::Result<Value, KakaoLinkError> {
    let b64 = extract_between(html, r#"window.serverData = ""#, "\"")
        .ok_or_else(|| KakaoLinkError::Parse("missing window.serverData in picker HTML".into()))?
        .trim()
        .trim_end_matches('=');

    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(b64)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(b64))
        .map_err(|e| KakaoLinkError::Parse(format!("invalid serverData base64: {e}")))?;

    let root: Value = serde_json::from_slice(&decoded)?;
    root.get("data")
        .cloned()
        .ok_or_else(|| KakaoLinkError::Parse("missing 'data' field in serverData".into()))
}

#[cfg(test)]
pub(crate) fn search_picker_receiver(
    receiver_name: &str,
    picker_data: &Value,
    search_exact: bool,
    search_from: SearchFrom,
    search_room_type: SearchRoomType,
) -> std::result::Result<Value, KakaoLinkError> {
    search_picker_receiver_with_id(
        receiver_name,
        None,
        picker_data,
        search_exact,
        search_from,
        search_room_type,
    )
}

pub(crate) fn search_picker_receiver_with_id(
    receiver_name: &str,
    receiver_id: Option<i64>,
    picker_data: &Value,
    search_exact: bool,
    search_from: SearchFrom,
    search_room_type: SearchRoomType,
) -> std::result::Result<Value, KakaoLinkError> {
    if receiver_id.is_none() && receiver_name.trim().is_empty() {
        return Err(KakaoLinkError::ReceiverNotFound(receiver_name.to_owned()));
    }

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

    // First pass: exact receiver_id match (eliminates duplicate room-name collisions).
    if let Some(target_id) = receiver_id {
        for receiver in &candidates {
            if let Some(wanted) = wanted_room_type
                && receiver.get("chat_room_type").and_then(Value::as_str) != Some(wanted)
            {
                continue;
            }
            let cand_id = receiver
                .get("id")
                .or_else(|| receiver.get("chat_id"))
                .and_then(json_as_i64);
            if cand_id == Some(target_id) {
                return Ok((*receiver).clone());
            }
        }
    }

    if receiver_name.trim().is_empty() {
        return Err(KakaoLinkError::ReceiverNotFound(
            receiver_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| receiver_name.to_owned()),
        ));
    }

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

    #[test]
    fn test_parse_server_data_accepts_standard_base64() {
        let payload = json!({
            "data": {
                "checksum": ">>>???chk",
                "csrfToken": "csrf>>>???",
                "shortKey": "sk"
            }
        });
        let b64 = base64::engine::general_purpose::STANDARD_NO_PAD
            .encode(serde_json::to_vec(&payload).unwrap());
        assert!(
            b64.contains('+') && b64.contains('/'),
            "expected standard base64 with + and /, got {b64}"
        );
        let html = format!(r#"<script>window.serverData = "{b64}=="</script>"#);

        let data = parse_server_data(&html).unwrap();
        assert_eq!(data["shortKey"], "sk");
        assert_eq!(data["checksum"], ">>>???chk");
    }

    #[test]
    fn test_search_picker_receiver_rejects_empty_and_supports_new_room_types() {
        let data = json!({
            "chats": [
                { "title": "1:1 오픈챗", "chat_room_type": "OpenDirectChat", "id": 10 },
                { "title": "나와의 채팅", "chat_room_type": "MemoChat", "id": 11 }
            ]
        });

        assert!(matches!(
            search_picker_receiver("", &data, false, SearchFrom::All, SearchRoomType::All),
            Err(KakaoLinkError::ReceiverNotFound(_))
        ));
        assert!(matches!(
            search_picker_receiver(
                "   \t\n",
                &data,
                false,
                SearchFrom::All,
                SearchRoomType::All
            ),
            Err(KakaoLinkError::ReceiverNotFound(_))
        ));

        let od = search_picker_receiver(
            "1:1 오픈챗",
            &data,
            true,
            SearchFrom::Chatrooms,
            SearchRoomType::OpenDirectChat,
        )
        .unwrap();
        assert_eq!(od["id"], 10);

        let memo = search_picker_receiver(
            "나와의 채팅",
            &data,
            true,
            SearchFrom::Chatrooms,
            SearchRoomType::MemoChat,
        )
        .unwrap();
        assert_eq!(memo["id"], 11);
    }

    #[test]
    fn test_validate_kakao_continue_url() {
        let base = url::Url::parse("https://accounts.kakao.com/login").unwrap();

        let ok_sub =
            validate_kakao_continue_url("https://sharer.kakao.com/picker/link?a=1", &base).unwrap();
        assert_eq!(ok_sub.as_str(), "https://sharer.kakao.com/picker/link?a=1");

        let ok_root = validate_kakao_continue_url("https://kakao.com/home", &base).unwrap();
        assert_eq!(ok_root.as_str(), "https://kakao.com/home");

        let ok_rel = validate_kakao_continue_url("/talk_tms_auth/service?k=v", &base).unwrap();
        assert_eq!(
            ok_rel.as_str(),
            "https://accounts.kakao.com/talk_tms_auth/service?k=v"
        );

        // Reject evil hosts, downgrade to HTTP, protocol-relative evil host, and credentials
        assert!(validate_kakao_continue_url("https://evil.com/phish", &base).is_err());
        assert!(validate_kakao_continue_url("https://evil-kakao.com/phish", &base).is_err());
        assert!(validate_kakao_continue_url("https://kakao.com.evil.com/phish", &base).is_err());
        assert!(validate_kakao_continue_url("//evil.com/steal", &base).is_err());
        assert!(validate_kakao_continue_url("http://sharer.kakao.com/picker/link", &base).is_err());
        assert!(
            validate_kakao_continue_url("https://sharer.kakao.com@evil.com/picker", &base).is_err()
        );
        assert!(validate_kakao_continue_url("   ", &base).is_err());
    }

    #[test]
    fn test_iris_link_new_preserves_https_default_port_and_base_path() {
        let link1 = IrisLink::new("https://iris.example.com", "appkey", "https://origin.test")
            .expect("default-port HTTPS URL must succeed");
        assert!(link1.endpoint().is_secure());
        assert_eq!(link1.endpoint().http_base(), "https://iris.example.com");
        assert_eq!(link1.iris_url(), "iris.example.com");

        let link2 = IrisLink::new(
            "https://iris.example.com:8443/sub",
            "appkey",
            "https://origin.test",
        )
        .expect("HTTPS URL with custom port and subpath must succeed");
        assert!(link2.endpoint().is_secure());
        assert_eq!(
            link2.endpoint().http_base(),
            "https://iris.example.com:8443/sub"
        );
        assert_eq!(
            link2.endpoint().url("/aot"),
            "https://iris.example.com:8443/sub/aot"
        );
    }

    #[test]
    fn test_tfa_html_parsing_helpers() {
        let tfa_html = r#"
            <html><head></head><body>
            <script id="__NEXT_DATA__" type="application/json">
            {
              "props": {
                "pageProps": {
                  "pageContext": {
                    "context": {
                      "token": "tfa-tok-123",
                      "continueUrl": "https://sharer.kakao.com/picker/link?done=1"
                    },
                    "commonContext": {
                      "_csrf": "csrf-xyz"
                    }
                  }
                }
              }
            }
            </script>
            </body></html>
        "#;
        let parsed = parse_tfa_next_data(tfa_html).unwrap();
        assert_eq!(
            parsed,
            TfaNextData {
                token: "tfa-tok-123".into(),
                continue_url: "https://sharer.kakao.com/picker/link?done=1".into(),
                csrf: "csrf-xyz".into(),
            }
        );
        assert!(matches!(
            parse_tfa_next_data("<html>no script</html>"),
            Err(KakaoLinkError::TwoFactorAuth(_))
        ));

        let confirm_html = r#"
            <html>
            <head><meta name="csrf-token" content=" meta-csrf-999 " /></head>
            <body>
            <script>
              var options = {"client_id":"cid-1","additionalAuthToken":"aat-777"};
              new PageBuilder().run();
            </script>
            </body>
            </html>
        "#;
        let confirm = parse_confirm_page(confirm_html).unwrap();
        assert_eq!(
            confirm,
            ConfirmPageData {
                csrf: "meta-csrf-999".into(),
                client_id: "cid-1".into(),
                additional_auth_token: "aat-777".into(),
            }
        );
        assert!(matches!(
            parse_confirm_page("<html>missing meta</html>"),
            Err(KakaoLinkError::TwoFactorAuth(_))
        ));

        assert!(
            KakaoLinkError::MissingConfig
                .to_string()
                .contains("iris-rs kakaolink config <app_key> <origin>")
        );
    }

    #[test]
    fn test_has_kakao_session_cookies() {
        let jar = Jar::default();
        assert!(!has_kakao_session_cookies(&jar));

        let e_url = url::Url::parse("https://e.kakao.com/").unwrap();
        // Unrelated cookie does not count as Kakao auth session.
        jar.add_cookie_str("foo=bar; Path=/; Domain=.kakao.com; Secure", &e_url);
        assert!(!has_kakao_session_cookies(&jar));

        // Empty value does not count.
        jar.add_cookie_str("_kawlt=; Path=/; Domain=.kakao.com; Secure", &e_url);
        assert!(!has_kakao_session_cookies(&jar));

        // Valid `.kakao.com` auth cookie issued by `e.kakao.com` is visible to `sharer.kakao.com`.
        jar.add_cookie_str(
            "_kawlt=token123; Path=/; Domain=.kakao.com; Secure; HttpOnly",
            &e_url,
        );
        assert!(has_kakao_session_cookies(&jar));
    }
}
