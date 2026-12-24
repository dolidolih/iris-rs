use iris_rs::api::{IrisApi, MediaInput, Reaction, RoomMessagesQuery, SearchRequest, SqlQuery};
use iris_rs::fmt::{MessageBuilder, Reply, read_more};
use iris_rs::models::{Message, MessageType, OPEN_CHAT_BIT};
use iris_rs::prelude::*;
use iris_rs::testing::{MockIrisServer, MockRoom, MockUser, TestApp, TestMessage};
use serde_json::json;

#[test]
fn test_endpoint_parsing() {
    let ep = IrisEndpoint::parse("172.30.10.66:3000").unwrap();
    assert_eq!(ep.authority(), "172.30.10.66:3000");
    assert_eq!(ep.http_base(), "http://172.30.10.66:3000");
    assert_eq!(ep.ws_url(), "ws://172.30.10.66:3000/ws");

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

    Ok(())
}
