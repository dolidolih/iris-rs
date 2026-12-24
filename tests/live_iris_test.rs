//! Opt-in live integration test against a real Iris Android server.
//!
//! Run explicitly with:
//! ```bash
//! IRIS_LIVE_URL=127.0.0.1:3000 IRIS_LIVE_ROOM=<room_id> \
//!   cargo test --test live_iris_test -- --ignored --nocapture
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use iris_rs::api::{IrisApi, RoomMessagesQuery, SearchRequest, SqlQuery};
use iris_rs::prelude::*;
use serde_json::json;

#[tokio::test]
#[ignore = "requires live Iris server via IRIS_LIVE_URL and IRIS_LIVE_ROOM"]
async fn test_live_iris_sdk_end_to_end() -> Result<()> {
    let url = std::env::var("IRIS_LIVE_URL").expect("set IRIS_LIVE_URL");
    let room_id: i64 = std::env::var("IRIS_LIVE_ROOM")
        .expect("set IRIS_LIVE_ROOM")
        .parse()
        .expect("IRIS_LIVE_ROOM must be i64");

    let api = IrisApi::from_url(&url)?;

    // 1. Config, status, dashboard, AOT, rooms, members
    let cfg = api.get_config().await?;
    println!("config: bot_name={} bot_id={}", cfg.bot_name, cfg.bot_id);
    assert!(cfg.bot_id > 0);

    let status = api.process_status().await?;
    assert_eq!(status.server_running, Some(true));

    match api.dashboard_status().await {
        Ok(dash) => println!(
            "dashboard: observing={} msg={}",
            dash.is_observing, dash.status_message
        ),
        Err(e) => println!("dashboard_status: unavailable on this server ({e})"),
    }

    match api.get_aot().await {
        Ok(aot) => println!("aot: ok (d_id len={})", aot.d_id.len()),
        Err(e) => println!("aot: unavailable on this device ({e})"),
    }

    let rooms = api.list_rooms(Some(30)).await?;
    assert!(!rooms.is_empty());
    let members = api.get_room_members(room_id).await?;
    println!("room {room_id} members: {}", members.len());
    assert!(!members.is_empty());

    // 2. Bulk query & history pagination & image download on recent messages
    let bulk = api
        .query_bulk(vec![SqlQuery::new(
            "SELECT type FROM chat_rooms WHERE id = ?",
            vec![json!(room_id)],
        )])
        .await?;
    assert_eq!(bulk.len(), 1);
    println!("room {room_id} SQL type: {:?}", bulk[0].first());

    let page = api
        .get_room_messages(room_id, &RoomMessagesQuery::new().limit(10))
        .await?;
    assert!(!page.items.is_empty());

    // Check if there's a photo message in recent history and verify ChatImage::download_all
    if let Some(photo_frame) = page
        .items
        .iter()
        .find(|it| it.raw["type"].as_str().and_then(|s| s.parse::<i32>().ok()) == Some(2))
    {
        let dummy_bot = Client::with_parts(IrisEndpoint::parse(&url)?, KvStore::in_memory()?);
        dummy_bot.set_bot_id(cfg.bot_id);
        let ctx_holder = Arc::new(tokio::sync::Mutex::new(None));
        let holder_clone = ctx_holder.clone();
        let probe_bot = dummy_bot.on_chat(move |ctx| {
            let holder = holder_clone.clone();
            async move {
                *holder.lock().await = Some(ctx);
                Ok(())
            }
        });
        probe_bot.handle_raw_event(photo_frame.clone()).await?;
        let ctx = ctx_holder.lock().await.take().expect("ctx");
        let img = ctx.message.image.as_ref().expect("ChatImage");
        let downloaded = img.download_all().await?;
        println!(
            "downloaded real KakaoTalk CDN photo: {} file(s), first={} bytes",
            downloaded.len(),
            downloaded[0].len()
        );
        assert!(!downloaded[0].is_empty());

        // Also test Room::room_type, User::member_type, get_previous_chat
        let rtype = ctx.room.room_type().await;
        let mtype = ctx.sender.member_type().await;
        let prev = ctx.get_previous_chat(1).await?;
        println!(
            "models: room_type={rtype:?}, member_type={mtype}, prev_msg={:?}",
            prev.as_ref().map(|p| p.text().to_owned())
        );
        assert!(rtype.is_some());
        assert!(prev.is_some());
    }

    // 3. Full-text search
    let hits = api
        .search(&SearchRequest::new("iris-rs").room(room_id).limit(5))
        .await?;
    println!("search hits in room {room_id}: {}", hits.len());

    // 4. Live WebSocket Client + Check::in_rooms + Command + ctx.reply roundtrip (STRICTLY room_id!)
    let ready = Arc::new(AtomicBool::new(false));
    let ready_c = ready.clone();
    let replied = Arc::new(AtomicBool::new(false));
    let replied_c = replied.clone();

    let bot = Client::with_parts(IrisEndpoint::parse(&url)?, KvStore::in_memory()?)
        .prefix("!")
        .allow_self_commands(true)
        .check(Check::in_rooms([room_id]))
        .on_ready(move |app| {
            let r = ready_c.clone();
            async move {
                println!("live Bot on_ready! bot_id={:?}", app.bot_id());
                r.store(true, Ordering::SeqCst);
                Ok(())
            }
        })
        .command(
            Command::new("iris-sdk-ping", move |ctx| {
                let done = replied_c.clone();
                async move {
                    let arg = ctx.param().unwrap_or("ok");
                    ctx.reply(format!("[iris-rs] SDK live WS pong ({arg})"))
                        .await?;
                    done.store(true, Ordering::SeqCst);
                    Ok(())
                }
            })
            .desc("Live SDK verification command"),
        );

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let run_task = tokio::spawn(async move {
        bot.run_until(async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // Wait for WS ready
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready.load(Ordering::SeqCst) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        ready.load(Ordering::SeqCst),
        "Bot did not connect to live WS"
    );

    // Send trigger ONLY to room_id
    api.reply(room_id, "!iris-sdk-ping verified", None).await?;

    // Wait for Bot to receive WS event, run Command, and reply!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !replied.load(Ordering::SeqCst) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        replied.load(Ordering::SeqCst),
        "Bot did not handle !iris-sdk-ping over live WS within 8s"
    );

    let _ = shutdown_tx.send(());
    run_task.await.unwrap()?;

    // Confirm reply landed in room history
    tokio::time::sleep(Duration::from_millis(500)).await;
    let latest = api
        .get_room_messages(room_id, &RoomMessagesQuery::new().limit(3))
        .await?;
    let saw_pong = latest
        .items
        .iter()
        .any(|m| m.msg.contains("[iris-rs] SDK live WS pong (verified)"));
    assert!(saw_pong, "expected pong message in room history");
    println!("LIVE SDK ROUNDTRIP PASSED!");
    Ok(())
}

#[tokio::test]
#[ignore = "read-only KakaoDb verification against live Iris server via IRIS_LIVE_URL and IRIS_LIVE_ROOM"]
async fn test_live_kakao_db_readonly() -> Result<()> {
    let url = std::env::var("IRIS_LIVE_URL").expect("set IRIS_LIVE_URL");
    let room_id: i64 = std::env::var("IRIS_LIVE_ROOM")
        .expect("set IRIS_LIVE_ROOM")
        .parse()
        .expect("IRIS_LIVE_ROOM must be i64");

    let db = IrisApi::from_url(&url)?.db();

    let attached = db.attached_databases().await?;
    println!(
        "attached DBs: {:?}",
        attached.iter().map(|d| &d.name).collect::<Vec<_>>()
    );
    assert!(attached.iter().any(|d| d.name == "db1"));
    assert!(attached.iter().any(|d| d.name == "db2"));

    let db1_tables = db.tables("db1").await?;
    assert!(db1_tables.contains(&"chat_logs".to_string()));
    assert!(db1_tables.contains(&"chat_rooms".to_string()));

    let cols = db.table_columns("db1", "chat_logs").await?;
    assert!(cols.iter().any(|c| c.name == "v"));
    assert!(cols.iter().any(|c| c.name == "thread_id"));

    let room = db.room_info(room_id).await?.expect("room_info");
    println!(
        "room_info: id={} type={} members_count={} active_ids={:?}",
        room.id, room.room_type, room.active_members_count, room.active_member_ids
    );
    assert_eq!(room.id, room_id);

    let logs = db.recent_logs(room_id, 5).await?;
    assert!(!logs.is_empty());
    println!(
        "recent_logs[0]: id={} type={} msg={:?}",
        logs[0].id,
        logs[0].type_name(),
        logs[0].message
    );

    let stats = db.room_message_stats(room_id, 0, 5).await?;
    println!("room_message_stats: {:?}", stats);
    assert!(!stats.is_empty());

    let threads = db.room_threads(room_id, 5).await?;
    println!("room_threads: {}", threads.len());

    Ok(())
}
