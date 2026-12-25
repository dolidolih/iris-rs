//! Sending a KakaoLink custom template message via `IrisLink`.
//!
//! Configure credentials first:
//!   `iris-rs kakaolink config <APP_KEY> <ORIGIN>`
//!
//! Run:
//!   `IRIS_URL=127.0.0.1:3000 cargo run --example 05_kakaolink`

use iris_rs::prelude::*;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let iris_url = std::env::var("IRIS_URL").unwrap_or_else(|_| "127.0.0.1:3000".into());

    // Loads `kakaolink_config` from `iris.db` (or use `IrisLink::new(&iris_url, app_key, origin)?`).
    let link = IrisLink::from_default_kv(&iris_url)?;
    link.init().await?;

    link.send(
        KakaoLinkSendRequest::new("내 채팅방", 12345, json!({ "key": "value" }))
            .search_exact(true)
            .search_from(SearchFrom::Chatrooms)
            .search_room_type(SearchRoomType::All),
    )
    .await?;

    println!("KakaoLink sent!");
    Ok(())
}
