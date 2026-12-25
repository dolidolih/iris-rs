use iris_rs::api::{IrisApi, MediaInput, Reaction, RoomMessagesQuery, SearchRequest, SqlQuery};
use iris_rs::fmt::{MessageBuilder, Reply, read_more};
use iris_rs::models::{Message, MessageType, OPEN_CHAT_BIT};
use iris_rs::prelude::*;
use iris_rs::testing::{MockIrisServer, MockRoom, MockUser, TestApp, TestMessage};
use serde_json::json;

#[test]
fn test_endpoint_parsing() {
    let ep = IrisEndpoint::parse("192.0.2.10:3000").unwrap();
    assert_eq!(ep.authority(), "192.0.2.10:3000");
    assert_eq!(ep.http_base(), "http://192.0.2.10:3000");
    assert_eq!(ep.ws_url(), "ws://192.0.2.10:3000/ws");

    let ep2 = IrisEndpoint::parse("localhost:3000/").unwrap();
    assert_eq!(ep2.http_base(), "http://localhost:3000");

    let ep3 = IrisEndpoint::parse("wss://iris.example.com:8443/ws").unwrap();
    assert!(ep3.is_secure());
    assert_eq!(ep3.http_base(), "https://iris.example.com:8443");
    assert_eq!(ep3.ws_url(), "wss://iris.example.com:8443/ws");

    assert!(IrisEndpoint::parse("").is_err());
    assert!(IrisEndpoint::parse("127.0.0.1").is_err());
    assert!(IrisEndpoint::parse("ftp://127.0.0.1:3000").is_err());
}

#[test]
fn test_message_types_openchat_images_and_formatting() {
    assert_eq!(MessageType::base_type(1 + OPEN_CHAT_BIT), 1);
    assert!(MessageType::is_openchat(2 + OPEN_CHAT_BIT));
    assert!(!MessageType::is_openchat(2));
    assert_eq!(MessageType::classify(1 + OPEN_CHAT_BIT, "MSG"), "text");
    assert_eq!(MessageType::classify(2 + OPEN_CHAT_BIT, "MSG"), "photo");
    assert_eq!(MessageType::classify(0, "SYNCDLMSG"), "deleted");
    assert_eq!(MessageType::classify(1, "WRITE"), "current_user");
    assert_eq!(MessageType::classify(0, "NEWMEM"), "system");

    let api = IrisApi::from_url("127.0.0.1:3000").unwrap();

    // OpenChat photo list (type = 27 + 16384)
    let list_msg = Message::from_raw_parts(
        1,
        27 + OPEN_CHAT_BIT,
        "photos".into(),
        json!({"imageUrls": ["https://a/1.jpg", "https://a/2.jpg"]}).to_string(),
        json!({"origin": "MSG"}),
        None,
        api.clone(),
    );
    assert_eq!(
        list_msg.image_urls(),
        &["https://a/1.jpg", "https://a/2.jpg"]
    );

    // OpenChat feed thumbnails (type = 71 + 16384)
    let feed_msg = Message::from_raw_parts(
        2,
        71 + OPEN_CHAT_BIT,
        "feed".into(),
        json!({"C": {"THL": [{"TH": {"THU": "https://b/thumb.png"}}]}}).to_string(),
        json!({"origin": "MSG"}),
        None,
        api,
    );
    assert_eq!(feed_msg.image_urls(), &["https://b/thumb.png"]);

    // Read-more fold helper
    let folded = read_more("Summary", "Hidden body");
    assert!(folded.starts_with("Summary"));
    assert!(folded.contains(&"\u{200b}".repeat(500)));
    assert!(folded.ends_with("Hidden body"));

    let built = MessageBuilder::new()
        .title("Report")
        .field("Status", "OK")
        .bullet("Item 1")
        .read_more("Details")
        .build();
    assert!(built.contains("[Report]"));
    assert!(built.contains("Status: OK"));
    assert!(built.ends_with("Details"));
}

#[tokio::test]
async fn test_all_iris_http_endpoints_and_context_navigation() -> Result<()> {
    let server = MockIrisServer::start().await?;
    let api = IrisApi::new(server.endpoint().clone());

    server.seed_room(MockRoom {
        id: 2001,
        name: "DevRoom".into(),
        room_type: "MultiChat".into(),
        members: vec![1001, 1002],
    });
    server.seed_user(MockUser {
        id: 1002,
        name: "Bob".into(),
        avatar_url: Some("https://cdn.example/bob.png".into()),
        link_member_type: Some(4), // MANAGER
    });

    // Config GET & POST
    let cfg = api.get_config().await?;
    assert_eq!(cfg.bot_id, 999_999);
    api.set_db_polling_rate(250).await?;
    api.set_message_send_rate(150).await?;
    api.set_bot_port(3005).await?;
    api.set_extension_enabled(true).await?;
    api.set_system_events_enabled(false).await?;
    api.set_broadcast_types(&["text", "photo"]).await?;
    let cfg2 = api.get_config().await?;
    assert_eq!(cfg2.db_polling_rate, 250);
    assert_eq!(cfg2.message_send_rate, 150);
    assert_eq!(cfg2.bot_http_port, 3005);
    assert!(cfg2.enable_extension);
    assert!(!cfg2.include_system_events);
    assert_eq!(
        cfg2.broadcast_types,
        Some(vec!["text".to_string(), "photo".to_string()])
    );

    // AOT & decrypt & bulk query
    let aot = api.get_aot().await?;
    assert_eq!(aot.authorization(), "mock-access-token-mock-device-id");
    assert_eq!(api.decrypt(31, "QUJD", Some(1001)).await?, "decrypted:QUJD");

    let bulk = api
        .query_bulk(vec![
            SqlQuery::new(
                "SELECT type FROM chat_rooms WHERE id = ?",
                vec![json!(2001)],
            ),
            SqlQuery::new(
                "SELECT link_member_type FROM db2.open_chat_member WHERE user_id = ?",
                vec![json!(1002)],
            ),
        ])
        .await?;
    assert_eq!(bulk.len(), 2);
    assert_eq!(bulk[0][0]["type"].as_deref(), Some("MultiChat"));
    assert_eq!(bulk[1][0]["link_member_type"].as_deref(), Some("4"));

    // Replies (text, thread, image, file)
    api.reply(2001, "hello", Some(42)).await?;
    api.reply_images(
        2001,
        vec![MediaInput::named_image("cat.png", vec![1, 2, 3])],
        None,
    )
    .await?;
    api.reply_media(2001, MediaInput::document("doc.pdf", vec![4, 5, 6]), None)
        .await?;
    let recorded = server.drain_replies();
    assert_eq!(recorded.len(), 3);
    assert_eq!(recorded[0].thread_id, Some(42));
    assert_eq!(recorded[1].reply_type, "image_multiple");
    assert_eq!(recorded[1].data[0]["name"], "cat.png");
    assert_eq!(recorded[2].reply_type, "file");
    assert_eq!(recorded[2].data["name"], "doc.pdf");

    // Rooms, users, status, openapi
    let rooms = api.list_rooms(Some(10)).await?;
    assert!(!rooms.is_empty());
    assert_eq!(api.get_room_name(2001).await?.as_deref(), Some("DevRoom"));
    assert_eq!(api.get_room_members(2001).await?.len(), 2);
    assert_eq!(api.get_user_name(1002).await?.as_deref(), Some("Bob"));
    assert_eq!(api.process_status().await?.server_running, Some(true));
    assert!(api.dashboard_status().await?.is_observing);
    assert_eq!(api.openapi_spec().await?["openapi"], "3.1.0");

    // Context history, source, reactions, deleted recovery, search
    let bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .prefix("!")
        .on_command("inspect", |ctx| async move {
            let src = ctx.get_source().await?.expect("source");
            let prev = ctx.get_previous_chat(1).await?.expect("prev");
            let rx = src.get_reactions().await?;
            let del = src.get_deleted_recovery().await?.expect("deleted");
            let hits = ctx
                .api()
                .search(&SearchRequest::new("first").room(ctx.room.id))
                .await?;
            let page = ctx
                .room
                .messages(&RoomMessagesQuery::new().limit(10))
                .await?;
            let mt = ctx.sender.member_type().await;
            let rt = ctx.room.room_type().await.unwrap_or("?");
            ctx.send(Reply::text(format!(
                "src={}|prev={}|rx={}|del={:?}|hits={}|page={}|mt={}|rt={}",
                src.text(),
                prev.text(),
                rx.len(),
                del.who,
                hits.len(),
                page.items.len(),
                mt,
                rt
            )))
            .await?;
            Ok(())
        });

    let app = TestApp::new(bot).await?;
    app.seed_user(MockUser {
        id: 1002,
        name: "Bob".into(),
        avatar_url: None,
        link_member_type: Some(4),
    });
    let id1 = app.seed_chat(TestMessage::new("first message").id(100));
    let _id2 = app.seed_chat(TestMessage::new("second message").id(101));
    app.server().seed_reactions(
        id1,
        vec![Reaction {
            id: Some(3),
            emotion_id: Some("e1".into()),
            count: 2,
            label: Some("👍".into()),
        }],
    );
    app.server().mark_deleted(id1, "writer", 999);

    let replies = app
        .send(
            TestMessage::new("!inspect")
                .id(102)
                .from(1002, "Bob")
                .as_reply_to(id1),
        )
        .await?;
    assert_eq!(
        replies.texts(),
        vec![
            "src=first message|prev=second message|rx=1|del=Some(\"writer\")|hits=1|page=3|mt=MANAGER|rt=MultiChat"
        ]
    );

    Ok(())
}

#[tokio::test]
async fn test_kakao_db_typed_helpers_and_introspection() -> Result<()> {
    let server = MockIrisServer::start().await?;
    let api = IrisApi::new(server.endpoint().clone());

    let mut room_row = iris_rs::api::QueryRow::new();
    room_row.insert("id".into(), Some("2001".into()));
    room_row.insert("type".into(), Some("OM".into()));
    room_row.insert("active_member_ids".into(), Some("[10,20,30]".into()));
    room_row.insert("active_members_count".into(), Some("4".into()));
    room_row.insert("last_log_id".into(), Some("999".into()));
    room_row.insert("last_updated_at".into(), Some("1700000100".into()));
    room_row.insert("unread_count".into(), Some("2".into()));
    room_row.insert("link_id".into(), Some("555".into()));
    room_row.insert("private_meta".into(), Some(r#"{"name":"OpenDev"}"#.into()));
    server.mock_query("FROM db1.chat_rooms", vec![room_row]);

    let mut log_row = iris_rs::api::QueryRow::new();
    log_row.insert("_id".into(), Some("1".into()));
    log_row.insert("id".into(), Some("10001".into()));
    log_row.insert("type".into(), Some("16385".into())); // OpenChat text
    log_row.insert("chat_id".into(), Some("2001".into()));
    log_row.insert("user_id".into(), Some("10".into()));
    log_row.insert("message".into(), Some("hello openchat".into()));
    log_row.insert("attachment".into(), Some("{}".into()));
    log_row.insert("created_at".into(), Some("1700000100".into()));
    log_row.insert("deleted_at".into(), Some("0".into()));
    log_row.insert("v".into(), Some(r#"{"origin":"MSG","enc":31}"#.into()));
    server.mock_query("FROM db1.chat_logs", vec![log_row]);

    let mut member_row = iris_rs::api::QueryRow::new();
    member_row.insert("link_id".into(), Some("555".into()));
    member_row.insert("user_id".into(), Some("10000000001".into()));
    member_row.insert("nickname".into(), Some("Alice".into()));
    member_row.insert("link_member_type".into(), Some("1".into()));
    member_row.insert("enc".into(), Some("31".into()));
    server.mock_query("FROM db2.open_chat_member", vec![member_row]);

    let db = api.db();
    let room = db.room_info(2001).await?.expect("room");
    assert_eq!(room.room_type, "OM");
    assert_eq!(room.active_member_ids, vec![10, 20, 30]);
    assert_eq!(room.link_id, Some(555));
    assert_eq!(room.private_name.as_deref(), Some("OpenDev"));

    let logs = db.recent_logs(2001, 10).await?;
    assert_eq!(logs.len(), 1);
    assert!(logs[0].is_openchat());
    assert_eq!(logs[0].base_type(), 1);
    assert_eq!(logs[0].type_name(), "text");
    assert_eq!(logs[0].message, "hello openchat");

    let members = db.open_chat_members(555, 10).await?;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member_type(), MemberType::Host);

    // Reject SQL injection attempts in schema/table identifier validation
    assert!(db.tables("db1; DROP TABLE chat_logs").await.is_err());
    assert!(db.table_columns("db1", "chat_logs; --").await.is_err());

    // OpenProfile helper & room_message_stats origin filtering
    let mut prof_row = iris_rs::api::QueryRow::new();
    prof_row.insert("link_id".into(), Some("555".into()));
    prof_row.insert("user_id".into(), Some("999999".into()));
    prof_row.insert("nickname".into(), Some("MyBot".into()));
    prof_row.insert("link_member_type".into(), Some("8".into()));
    server.mock_query("FROM db2.open_profile", vec![prof_row]);

    let prof = db.open_profile(555).await?.expect("open_profile");
    assert_eq!(prof.nickname.as_deref(), Some("MyBot"));
    assert_eq!(prof.member_type(), MemberType::Bot);

    let mut stat_row = iris_rs::api::QueryRow::new();
    stat_row.insert("user_id".into(), Some("10".into()));
    stat_row.insert("msg_count".into(), Some("42".into()));
    stat_row.insert("last_at".into(), Some("1700000999".into()));
    server.mock_query("json_extract(v, '$.origin')", vec![stat_row]);
    let stats = db.room_message_stats(2001, 0, 5).await?;
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].msg_count, 42);

    Ok(())
}

#[test]
fn test_args_rest_after_flag_option_and_embedded_quotes() {
    let mut a1 = Args::parse("오늘 회의 --urgent 3시");
    assert!(a1.take_flag("--urgent"));
    assert_eq!(a1.rest(), "오늘 회의 3시");
    assert_eq!(a1.raw(), "오늘 회의 --urgent 3시");

    let mut a2 = Args::parse("회의 --tag work 준비");
    assert_eq!(a2.take_option("--tag").as_deref(), Some("work"));
    assert_eq!(a2.rest(), "회의 준비");

    let mut a3 = Args::parse("회의 준비 --urgent");
    assert!(a3.take_flag("--urgent"));
    assert_eq!(a3.rest(), "회의 준비");

    let mut a4 = Args::parse(r#"--tag="work item" 나머지 텍스트"#);
    assert_eq!(a4.take_option("--tag").as_deref(), Some("work item"));
    assert_eq!(a4.rest(), "나머지 텍스트");
}

#[tokio::test]
async fn test_api_resilience_errors_fallback_retries_bounds_and_2610_events() -> Result<()> {
    let server = MockIrisServer::start().await?;
    let api = IrisApi::new(server.endpoint().clone());

    // 1. ApiResponse { success: false } must be returned as Err(Error::Api)
    server.set_fail_replies(Some("send queue full".into()));
    let err = api.reply(2001, "fail me", None).await.unwrap_err();
    assert!(err.to_string().contains("send queue full"));
    server.set_fail_replies(None);

    // 2. query_bulk falls back even when legacy server responds with HTTP 400 "missing query"
    server.set_legacy_query_mode(true);
    let bulk = api
        .query_bulk(vec![
            SqlQuery::new(
                "SELECT type FROM db1.chat_rooms WHERE id = ?",
                vec![json!(2001)],
            ),
            SqlQuery::new(
                "SELECT type FROM db1.chat_rooms WHERE id = ?",
                vec![json!(2001)],
            ),
        ])
        .await?;
    assert_eq!(bulk.len(), 2);
    assert_eq!(bulk[0][0]["type"].as_deref(), Some("MultiChat"));
    server.set_legacy_query_mode(false);

    // 3. Transient GET 503 errors are automatically retried
    server.fail_next_gets(2);
    let cfg = api.get_config().await?;
    assert_eq!(cfg.bot_id, 999_999);

    // 4. fetch_bytes enforces max_download_bytes
    let bounded = api.clone().with_max_download_bytes(1024);
    let small_url = format!("{}/blob/512", server.endpoint().http_base());
    let big_url = format!("{}/blob/4096", server.endpoint().http_base());
    assert_eq!(bounded.fetch_bytes(&small_url).await?.len(), 512);
    assert!(bounded.fetch_bytes(&big_url).await.is_err());

    // 5. get_source on missing message does NOT perform wasted legacy SQL fallback
    let bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .prefix("!")
        .on_command("checksrc", |ctx| async move {
            assert!(ctx.get_source().await?.is_none());
            ctx.reply("none-ok").await?;
            Ok(())
        });
    let app = TestApp::new(bot).await?;
    app.server().reset_query_count();
    let res = app
        .send(TestMessage::new("!checksrc").as_reply_to(999_999_999))
        .await?;
    assert_eq!(res.texts(), vec!["none-ok"]);
    assert_eq!(app.server().query_count(), 0);

    // 6. KakaoTalk 26.10+ POST origin & type=18 file attachment helper
    assert_eq!(EventKind::from_origin(Some("POST")), EventKind::SelfMessage);
    assert_eq!(MessageType::classify(18, "POST"), "current_user");
    let file_msg = Message::from_raw_parts(
        10,
        18,
        "report.pdf".into(),
        json!({"name": "report.pdf", "size": 1234}).to_string(),
        json!({"origin": "MSG"}),
        None,
        api.clone(),
    );
    assert!(file_msg.is_file_attachment());

    // 7. OnceCell does not permanently cache transient network errors (test via Avatar::bytes)
    let server_for_retry = server.clone();
    let blob_url = format!("{}/blob/64", server.endpoint().http_base());
    let transient_bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .max_get_retries(0)
        .prefix("!")
        .on_command("retryavatar", move |ctx| {
            let srv = server_for_retry.clone();
            async move {
                // Resolve and cache avatar URL first, then fail the first blob download with 503.
                assert!(ctx.sender.avatar().url().await.is_some());
                srv.fail_next_gets(1);
                let first = ctx.sender.avatar().bytes().await.map(|b| b.len());
                // Transient 503 must NOT poison OnceCell; second call succeeds!
                let second = ctx.sender.avatar().bytes().await.map(|b| b.len());
                ctx.reply(format!("{first:?}|{second:?}")).await?;
                Ok(())
            }
        });
    server.seed_user(MockUser {
        id: 777,
        name: "RecoveredUser".into(),
        avatar_url: Some(blob_url),
        link_member_type: None,
    });
    transient_bot
        .handle_raw_event(
            TestMessage::new("!retryavatar")
                .from(777, "RecoveredUser")
                .into_raw_event(55),
        )
        .await?;
    let retry_replies = server.drain_replies();
    assert_eq!(
        retry_replies.last().and_then(|r| r.as_text()),
        Some("None|Some(64)")
    );

    Ok(())
}

#[tokio::test]
async fn test_new_args_endpoint_mentions_formatting_and_kakaodb_helpers() -> Result<()> {
    // 1. Args: apostrophes preserved, quoted flags not stripped, take_option_as::<T>
    let mut args = Args::parse(r#"don't touch "--urgent" --limit=15 Alice's note"#);
    assert!(!args.take_flag("--urgent"));
    assert_eq!(args.take_option_as::<u32>("--limit")?, Some(15));
    assert_eq!(args.next_str().as_deref(), Some("don't"));
    assert_eq!(args.next_str().as_deref(), Some("touch"));
    assert_eq!(args.next_str().as_deref(), Some("--urgent"));
    assert_eq!(args.rest(), "Alice's note");

    // 2. Endpoint: bare :80, uppercase scheme, subpath /ws stripping
    let ep80 = IrisEndpoint::parse("127.0.0.1:80")?;
    assert_eq!(ep80.http_base(), "http://127.0.0.1:80");
    let ep_upper = IrisEndpoint::parse("HTTP://localhost:3000")?;
    assert_eq!(ep_upper.http_base(), "http://localhost:3000");
    let ep_sub = IrisEndpoint::parse("WSS://iris.example.com:8443/sub/ws")?;
    assert_eq!(ep_sub.http_base(), "https://iris.example.com:8443/sub");
    assert_eq!(ep_sub.ws_url(), "wss://iris.example.com:8443/sub/ws");

    // 3. Message mentions + fmt::auto_fold + split_chunks
    let api = IrisApi::from_url("127.0.0.1:3000")?;
    let mention_msg = Message::from_raw_parts(
        1,
        1,
        "@Alice @Bob hello".into(),
        json!({"mentions": [{"user_id": 1001, "at": [1]}, {"user_id": "2002", "at": [2]}]})
            .to_string(),
        json!({"origin": "MSG"}),
        None,
        api,
    );
    assert_eq!(mention_msg.mentioned_user_ids(), vec![1001, 2002]);

    let auto_folded = MessageBuilder::new()
        .title("Long")
        .line("a".repeat(80))
        .auto_fold(20)
        .build();
    assert!(auto_folded.contains(&"\u{200b}".repeat(500)));

    let chunks = split_chunks("hello world foo bar baz", 11);
    assert!(chunks.len() >= 2);
    assert!(chunks.iter().all(|c| c.chars().count() <= 11));

    // 4. KakaoDb new helpers: open_chat_members_for_room, thread_logs, parsed_reactions
    let server = MockIrisServer::start().await?;
    let db = IrisApi::new(server.endpoint().clone()).db();

    let mut mrow = iris_rs::api::QueryRow::new();
    mrow.insert("link_id".into(), Some("555".into()));
    mrow.insert("user_id".into(), Some("10000000009".into()));
    mrow.insert("nickname".into(), Some("RoomStaff".into()));
    mrow.insert("link_member_type".into(), Some("4".into()));
    mrow.insert("enc".into(), Some("31".into()));
    server.mock_query("INNER JOIN db2.open_chat_member", vec![mrow]);
    let room_members = db.open_chat_members_for_room(2001, 10).await?;
    assert_eq!(room_members.len(), 1);
    assert_eq!(room_members[0].member_type(), MemberType::Manager);

    let mut trow = iris_rs::api::QueryRow::new();
    trow.insert("_id".into(), Some("9".into()));
    trow.insert("id".into(), Some("9009".into()));
    trow.insert("type".into(), Some("1".into()));
    trow.insert("chat_id".into(), Some("2001".into()));
    trow.insert("thread_id".into(), Some("5000".into()));
    trow.insert("user_id".into(), Some("1001".into()));
    trow.insert("message".into(), Some("thread reply".into()));
    trow.insert("attachment".into(), Some("{}".into()));
    trow.insert("created_at".into(), Some("1700000200".into()));
    trow.insert("deleted_at".into(), Some("0".into()));
    trow.insert("v".into(), Some(r#"{"origin":"MSG"}"#.into()));
    server.mock_query("AND thread_id = ?", vec![trow]);
    let tlogs = db.thread_logs(2001, 5000, 10).await?;
    assert_eq!(tlogs.len(), 1);
    assert_eq!(tlogs[0].thread_id, Some(5000));

    let mut rx_row = iris_rs::api::QueryRow::new();
    rx_row.insert("chat_id".into(), Some("2001".into()));
    rx_row.insert("log_id".into(), Some("9009".into()));
    rx_row.insert("type".into(), Some("2".into()));
    rx_row.insert(
        "content".into(),
        Some(r#"{"rx":[{"id":1,"count":3,"label":"❤️"}]}"#.into()),
    );
    rx_row.insert("revision".into(), Some("1".into()));
    server.mock_query("FROM db2.chat_log_meta", vec![rx_row]);
    let metas = db.log_meta(2001, 9009).await?;
    let parsed_rx = metas[0].parsed_reactions();
    assert_eq!(parsed_rx.len(), 1);
    assert_eq!(parsed_rx[0].count, 3);

    Ok(())
}

#[tokio::test]
async fn test_room_type_message_helpers_args_kv_db_and_missing_table_cache() -> Result<()> {
    // 1. RoomType alias normalization & Guard::room_type / room_type_is
    assert_eq!(RoomType::from_wire("OM"), RoomType::OpenMultiChat);
    assert_eq!(
        RoomType::from_wire("OpenMultiChat"),
        RoomType::OpenMultiChat
    );
    assert!(RoomType::from_wire("OM").is_openchat());
    assert!(RoomType::from_wire("OD").is_openchat());
    assert!(RoomType::from_wire("OM").matches_wire("OpenMultiChat"));

    let guard_bot = Bot::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .command(
            Command::new("om", |ctx| async move {
                ctx.reply("om-ok").await?;
                Ok(())
            })
            .guard(Guard::room_type("OpenMultiChat")),
        )
        .command(
            Command::new("od", |ctx| async move {
                ctx.reply("od-ok").await?;
                Ok(())
            })
            .guard(Guard::room_type_is(RoomType::OpenDirectChat)),
        );
    let gapp = TestApp::new(guard_bot).await?;
    gapp.seed_room(MockRoom {
        id: 5001,
        name: "OpenMulti".into(),
        room_type: "OM".into(),
        members: vec![1001],
    });
    gapp.seed_room(MockRoom {
        id: 5002,
        name: "OpenDirect".into(),
        room_type: "OD".into(),
        members: vec![1001],
    });
    assert_eq!(
        gapp.send_in_room(5001, "OpenMulti", "!om").await?.texts(),
        vec!["om-ok"]
    );
    assert!(
        gapp.send_in_room(5001, "OpenMulti", "!od")
            .await?
            .is_empty()
    );
    assert_eq!(
        gapp.send_in_room(5002, "OpenDirect", "!od").await?.texts(),
        vec!["od-ok"]
    );

    // 2. Message helpers: file_attachment, video_url, audio_url, reply_preview, feed_event,
    //    base == 71 without URLs, leading whitespace, raw["v"] as Object, is_from_bot()
    let dummy_api = IrisApi::from_url("127.0.0.1:3000")?;
    let file_msg = Message::from_raw_parts(
        10,
        18,
        "report.pdf".into(),
        r#"{"name":"report.pdf","size":1234,"url":"https://cdn.example/report.pdf"}"#.into(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    let fa = file_msg.file_attachment().expect("file attachment");
    assert_eq!(fa.name.as_deref(), Some("report.pdf"));
    assert_eq!(fa.size, Some(1234));
    assert_eq!(fa.url.as_deref(), Some("https://cdn.example/report.pdf"));

    let vid_msg = Message::from_raw_parts(
        11,
        3,
        "video".into(),
        r#"{"url":"https://cdn.example/clip.mp4"}"#.into(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    assert_eq!(vid_msg.video_url(), Some("https://cdn.example/clip.mp4"));

    let aud_msg = Message::from_raw_parts(
        12,
        5,
        "audio".into(),
        r#"{"url":"https://cdn.example/voice.m4a"}"#.into(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    assert_eq!(aud_msg.audio_url(), Some("https://cdn.example/voice.m4a"));

    let rep_msg = Message::from_raw_parts(
        13,
        26,
        "reply text".into(),
        r#"{"src_logId":999,"src_message":"original preview"}"#.into(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    assert_eq!(rep_msg.reply_preview(), Some("original preview"));

    let feed_msg = Message::from_raw_parts(
        14,
        0,
        r#"{"feedType":4,"members":[{"userId":77,"nickName":"Neo"}]}"#.into(),
        String::new(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    let fe = feed_msg.feed_event().expect("feed event");
    assert_eq!(fe.feed_type, Some(4));
    assert_eq!(fe.members.len(), 1);
    assert_eq!(fe.members[0].user_id, Some(77));
    assert_eq!(fe.members[0].nickname.as_deref(), Some("Neo"));

    // base == 71 (Feed/Card) without image URLs must NOT produce Some(empty ChatImage)
    let card_no_img = Message::from_raw_parts(
        15,
        71,
        "card".into(),
        r#"{"C":{}}"#.into(),
        json!({}),
        None,
        dummy_api.clone(),
    );
    assert!(card_no_img.image.is_none());

    // Leading whitespace command parsing
    let ws_msg = Message::from_raw_parts(
        16,
        1,
        "   !ping hello".into(),
        String::new(),
        json!({}),
        None,
        dummy_api,
    );
    assert_eq!(ws_msg.command, "!ping");
    assert_eq!(ws_msg.param.as_deref(), Some("hello"));

    // raw["v"] as JSON Object + is_from_bot() checks
    let obj_bot = Bot::builder("127.0.0.1:3000")?.in_memory_kv()?.on_event(
        EventKind::Message,
        |ctx| async move {
            ctx.reply(format!(
                "bot={}|at={:?}|prev={:?}|th={:?}",
                ctx.is_from_bot(),
                ctx.message.created_at,
                ctx.message.prev_id,
                ctx.message.thread_id
            ))
            .await?;
            Ok(())
        },
    );
    let oapp = TestApp::new(obj_bot).await?;
    let mut raw_ev = TestMessage::new("hi")
        .created_at(1_710_000_000)
        .prev_id(50)
        .thread_id(60)
        .into_raw_event(100);
    raw_ev.raw["v"] = json!({ "origin": "MSG", "isMine": true });
    oapp.server().drain_replies();
    oapp.bot().handle_raw_event(raw_ev).await?;
    let o_rep = oapp.server().drain_replies();
    assert_eq!(
        o_rep[0].as_text(),
        Some("bot=true|at=Some(1710000000)|prev=Some(50)|th=Some(60)")
    );

    // 3. Args: POSIX single quotes, double-quote escapes, duplicate flags/options, dangling take_option_as
    let mut a = Args::parse(r#"'C:\Users\bot' "a\nb" --flag --flag --k 1 --k 2 --dangling"#);
    assert_eq!(a.require_str("path")?, r"C:\Users\bot");
    assert_eq!(a.require_str("text")?, "a\nb");
    assert!(a.take_flag("--flag"));
    assert!(!a.take_flag("--flag"));
    assert_eq!(a.take_option("--k").as_deref(), Some("2"));
    assert!(a.take_option("--k").is_none());
    assert!(matches!(
        a.take_option_as::<u32>("--dangling"),
        Err(Error::InvalidInput(_))
    ));

    // 4. fmt::split_chunks & MessageBuilder::auto_fold(0)
    assert_eq!(split_chunks("a\r\n   \r\nb", 3), vec!["a", "b"]);
    let no_fold = MessageBuilder::new()
        .line("x".repeat(100))
        .auto_fold(0)
        .build();
    assert!(!no_fold.contains('\u{200b}'));

    // 5. KvStore::try_update rollback & NamespacedKv::{entries_async, clear_async, get_raw_async}
    let kv = KvStore::in_memory()?;
    kv.put("counter", &10i64)?;
    let rolled: Result<()> = kv.try_update("counter", |cur: &mut i64| {
        assert_eq!(*cur, 10);
        *cur = 999;
        Err(Error::InvalidInput("abort".into()))
    });
    assert!(rolled.is_err());
    assert_eq!(kv.get::<i64>("counter")?, Some(10));

    let ns = kv.namespace("room:1");
    ns.put_async("a", &1i64).await?;
    ns.put_async("b", &2i64).await?;
    assert_eq!(ns.get_raw_async("a").await?, Some(json!(1)));
    assert_eq!(ns.entries_async::<i64>().await?.len(), 2);
    assert_eq!(ns.clear_async().await?, 2);
    assert!(ns.entries_async::<i64>().await?.is_empty());

    // 6. IrisApi::reply_images rejects non-image payload & RecordedReply media helpers
    let server = MockIrisServer::start().await?;
    let api = IrisApi::new(server.endpoint().clone());
    let non_img = api
        .reply_images(
            2001,
            vec![MediaInput::document("doc.pdf", b"%PDF-1.4".to_vec())],
            None,
        )
        .await;
    assert!(matches!(non_img, Err(Error::InvalidInput(_))));

    api.reply_media(
        2001,
        MediaInput::document("notes.txt", b"hello-bytes".to_vec()),
        None,
    )
    .await?;
    let mrep = server.drain_replies();
    assert_eq!(mrep[0].media_filename(), Some("notes.txt"));
    assert_eq!(
        mrep[0].media_bytes().as_deref(),
        Some(b"hello-bytes".as_slice())
    );

    // 7. SearchHit numeric parsers
    server.seed_chat(
        TestMessage::new("needle text")
            .id(808)
            .from(42, "Neo")
            .in_room(2001, "TestRoom")
            .created_at(1_712_345_678)
            .into_raw_event(808),
    );
    let hits = api.search(&SearchRequest::new("needle")).await?;
    assert_eq!(hits[0].chat_id_i64(), Some(2001));
    assert_eq!(hits[0].user_id_i64(), Some(42));
    assert_eq!(hits[0].created_at_i64(), Some(1_712_345_678));

    // 8. KakaoDb backed natively by MockIrisServer + SQLite malformed JSON safety in room_message_stats
    let db = api.db();
    let recent = db.recent_logs(2001, 5).await?;
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].message, "needle text");
    let rinfo = db.room_info(2001).await?.expect("room_info");
    assert_eq!(rinfo.id, 2001);
    let stats = db.room_message_stats(2001, 0, 5).await?;
    assert_eq!(stats.len(), 1);
    assert_eq!(stats[0].user_id, 42);
    assert_eq!(stats[0].msg_count, 1);

    // Verify room_message_stats SQL directly in real SQLite with malformed `v` column
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "CREATE TABLE chat_logs (chat_id INTEGER, user_id INTEGER, deleted_at INTEGER, created_at INTEGER, v TEXT);
         INSERT INTO chat_logs VALUES (1, 10, 0, 100, '{\"origin\":\"MSG\"}');
         INSERT INTO chat_logs VALUES (1, 20, 0, 200, 'NOT-VALID-JSON');",
    )
    .unwrap();
    let cnt: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM chat_logs WHERE chat_id = 1 AND deleted_at = 0 \
             AND CASE WHEN json_valid(v) THEN json_extract(v, '$.origin') ELSE NULL END IN ('MSG', 'WRITE', 'POST')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cnt, 1);

    // 9. User::name() & Avatar::url() cache Ok(None) on missing `db2.friends` table (no repeated retries!)
    let cache_bot = Bot::builder("127.0.0.1:3000")?.in_memory_kv()?.on_event(
        EventKind::Message,
        |ctx| async move {
            let n1 = ctx.sender.name().await;
            let n2 = ctx.sender.name().await;
            let a1 = ctx.sender.avatar().url().await;
            let a2 = ctx.sender.avatar().url().await;
            ctx.reply(format!("{n1:?}|{n2:?}|{a1:?}|{a2:?}")).await?;
            Ok(())
        },
    );
    let capp = TestApp::new(cache_bot).await?;
    capp.server().simulate_missing_table("db2.friends");
    capp.server().reset_query_count();
    let mut ev_missing = TestMessage::new("ping").from(8888, "").into_raw_event(900);
    ev_missing.sender = None;
    capp.server().drain_replies();
    capp.bot().handle_raw_event(ev_missing).await?;
    let creps = capp.server().drain_replies();
    assert_eq!(creps[0].as_text(), Some("None|None|None|None"));
    // Each of name() and avatar().url() should query db2.open_chat_member + db2.friends ONCE (4 queries max),
    // NOT 8 queries from retrying on the second call!
    assert!(
        capp.server().query_count() <= 4,
        "expected cached None on missing table, got {} queries",
        capp.server().query_count()
    );

    Ok(())
}
