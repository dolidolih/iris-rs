//! Error types for the KakaoLink client.

use thiserror::Error;

/// Errors returned by [`crate::kakaolink::KakaoLink`] / [`crate::kakaolink::IrisLink`].
#[derive(Debug, Error)]
pub enum KakaoLinkError {
    /// `app_key` or `origin` was not configured.
    #[error(
        "KakaoLink app_key or origin is missing (run `iris-rs kakaolink config <app_key> <origin>`)"
    )]
    MissingConfig,

    /// Failed to obtain AOT token from the Iris server.
    #[error("failed to fetch AOT token from Iris: {0}")]
    Authorization(String),

    /// Kakao account TGT login failed.
    #[error("KakaoLink login failed: {0}")]
    Login(String),

    /// KakaoLink additional 2FA (`talk_tms_auth`) verification failed.
    #[error("KakaoLink 2FA verification failed: {0}")]
    TwoFactorAuth(String),

    /// No matching chatroom or friend was found in KakaoLink picker data.
    #[error("KakaoLink receiver '{0}' not found")]
    ReceiverNotFound(String),

    /// KakaoLink `/picker/send` rejected the payload or picker response was incomplete.
    #[error("KakaoLink send failed: {0}")]
    SendFailed(String),

    /// Underlying HTTP client error.
    #[error("KakaoLink HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    /// JSON parse error.
    #[error("KakaoLink JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// HTML or Base64 response parsing failure.
    #[error("KakaoLink parse error: {0}")]
    Parse(String),
}
