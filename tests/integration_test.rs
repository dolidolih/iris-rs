use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use iris_rs::guard::BoxFuture;
use iris_rs::prelude::*;
use iris_rs::testing::{MockIrisServer, MockRoom, MockUser, TestApp, TestMessage};

#[derive(Clone)]
struct CounterState(Arc<AtomicUsize>);

struct CountingEventHandler {
    messages: Arc<AtomicUsize>,
    ready_calls: Arc<AtomicUsize>,
}

impl EventHandler for CountingEventHandler {
    fn on_ready(&self, _app: AppContext) -> BoxFuture<'_, Result<()>> {
        self.ready_calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }

    fn on_message(&self, _ctx: ChatContext) -> BoxFuture<'_, Result<()>> {
        self.messages.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn test_prefixes_routers_subcommands_args_and_help() -> Result<()> {
    let todo_router = Router::named("할일").command(
        Command::group("todo")
            .desc("할 일 관리")
            .subcommand(
                Command::new("add", |ctx| async move {
                    let mut args = ctx.args();
                    let urgent = args.take_flag("--urgent");
                    let tag = args
                        .take_option("--tag")
                        .unwrap_or_else(|| "general".into());
                    let title = args.require_str("제목")?;
                    let count: u32 = args.next()?.unwrap_or(1);
                    ctx.reply(format!("add:{urgent}:{tag}:{title}:{count}"))
                        .await?;
                    Ok(())
                })
                .usage("add [--urgent] <제목>")
                .desc("항목 추가"),
            )
            .subcommand(Command::new("list", |ctx| async move {
                ctx.reply("todo-list").await?;
                Ok(())
            })),
    );

    let bot = Client::with_parts(
        IrisEndpoint::parse("127.0.0.1:3000")?,
        KvStore::in_memory()?,
    )
    .prefix("!")
    // Register both without prefix ("hi") and with explicit prefix ("!ping") — neither should double-prefix!
    .on_command("hi", |ctx| async move {
        ctx.reply(format!("Hello, {}!", ctx.sender_name())).await?;
        Ok(())
    })
    .on_command("!ping", |ctx| async move {
        ctx.reply("pong").await?;
        Ok(())
    })
    .merge(todo_router)
    .with_help_aliases(["help", "도움말"]);

    let app = TestApp::new(bot).await?;

    assert_eq!(
        app.send_message("!hi").await?.texts(),
        vec!["Hello, Alice!"]
    );
    assert_eq!(app.send_message("!ping").await?.texts(), vec!["pong"]);

    // Quote-aware typed args on subcommand
    let res = app
        .send_message(r#"!todo add --urgent --tag=work "기획서 작성" 3"#)
        .await?;
    assert_eq!(res.texts(), vec!["add:true:work:기획서 작성:3"]);

    // Second subcommand
    assert_eq!(
        app.send_message("!todo list").await?.texts(),
        vec!["todo-list"]
    );

    // Bare group shows subcommand usage automatically
    let usage = app.send_message("!todo").await?;
    let usage_text = usage.first_text().unwrap();
    assert!(usage_text.contains("add"));
    assert!(usage_text.contains("list"));

    // Auto-help on both aliases
    let help = app.send_message("!도움말").await?;
    let help_text = help.first_text().unwrap();
    assert!(help_text.contains("!hi"));
    assert!(help_text.contains("!ping"));
    assert!(help_text.contains("!todo"));
    Ok(())
}

#[tokio::test]
async fn test_guards_checks_and_cooldowns() -> Result<()> {
    let bot = Client::with_parts(
        IrisEndpoint::parse("127.0.0.1:3000")?,
        KvStore::in_memory()?,
    )
    .prefix("!")
    .check(Check::is_not_banned())
    .check(Check::not_self())
    .command(
        Command::new("secret", |ctx| async move {
            ctx.reply("admin-ok").await?;
            Ok(())
        })
        .check(Check::is_admin()),
    )
    .command(
        Command::new("needreply", |ctx| async move {
            ctx.reply("replied-ok").await?;
            Ok(())
        })
        .check(Check::is_reply()),
    )
    .command(
        Command::new("needparam", |ctx| async move {
            ctx.reply(format!("p={}", ctx.require_param()?)).await?;
            Ok(())
        })
        .check(Check::has_param()),
    )
    .command(
        Command::new("staff", |ctx| async move {
            ctx.reply("staff-ok").await?;
            Ok(())
        })
        .check(Check::room_staff()),
    )
    .command(
        Command::new("onlyroom", |ctx| async move {
            ctx.reply("room-ok").await?;
            Ok(())
        })
        .check(Check::in_rooms([7777])),
    )
    .command(
        Command::new("cool", |ctx| async move {
            ctx.reply("cool-ok").await?;
            Ok(())
        })
        .check(Check::cooldown_per_user_or_reply(
            Duration::from_secs(60),
            "잠시 후 다시 시도하세요.",
        )),
    );

    let app = TestApp::new(bot).await?;
    app.add_admin(42)?;
    app.ban_user(666)?;
    app.seed_user(MockUser {
        id: 500,
        name: "HostUser".into(),
        avatar_url: None,
        link_member_type: Some(1), // HOST
    });
    app.seed_room(MockRoom {
        id: 7777,
        name: "VIP".into(),
        room_type: "MultiChat".into(),
        members: vec![1001],
    });

    // Non-admin rejected silently
    assert!(
        app.send(TestMessage::new("!secret").from(1001, "Alice"))
            .await?
            .is_empty()
    );
    // Admin allowed
    assert_eq!(
        app.send(TestMessage::new("!secret").from(42, "Boss"))
            .await?
            .texts(),
        vec!["admin-ok"]
    );
    // Banned user blocked globally
    assert!(
        app.send(TestMessage::new("!cool").from(666, "Troll"))
            .await?
            .is_empty()
    );
    // Self message blocked by not_self
    assert!(
        app.send(TestMessage::new("!cool").from(999_999, "Bot"))
            .await?
            .is_empty()
    );

    // is_reply sends default Korean prompt when not a reply
    assert_eq!(
        app.send_message("!needreply").await?.texts(),
        vec!["메세지에 답장하여 요청하세요."]
    );
    assert_eq!(
        app.send(TestMessage::new("!needreply").as_reply_to(123))
            .await?
            .texts(),
        vec!["replied-ok"]
    );
    // Thread reply also satisfies is_reply
    assert_eq!(
        app.send(TestMessage::new("!needreply").as_thread_reply_to(123))
            .await?
            .texts(),
        vec!["replied-ok"]
    );

    // has_param
    assert!(app.send_message("!needparam").await?.is_empty());
    assert_eq!(
        app.send_message("!needparam hello").await?.texts(),
        vec!["p=hello"]
    );

    // room_staff
    assert!(
        app.send(TestMessage::new("!staff").from(1001, "Alice"))
            .await?
            .is_empty()
    );
    assert_eq!(
        app.send(TestMessage::new("!staff").from(500, "HostUser"))
            .await?
            .texts(),
        vec!["staff-ok"]
    );

    // in_rooms
    assert!(app.send_message("!onlyroom").await?.is_empty());
    assert_eq!(
        app.send(TestMessage::new("!onlyroom").in_room(7777, "VIP"))
            .await?
            .texts(),
        vec!["room-ok"]
    );

    // Cooldown
    assert_eq!(app.send_message("!cool").await?.texts(), vec!["cool-ok"]);
    assert_eq!(
        app.send_message("!cool").await?.texts(),
        vec!["잠시 후 다시 시도하세요."]
    );

    Ok(())
}

#[tokio::test]
async fn test_middleware_state_errors_and_regex() -> Result<()> {
    let mw_hits = Arc::new(AtomicUsize::new(0));
    let mw_hits_clone = mw_hits.clone();
    let errors_seen = Arc::new(AtomicUsize::new(0));
    let errors_clone = errors_seen.clone();
    let state = CounterState(Arc::new(AtomicUsize::new(0)));
    let trait_msgs = Arc::new(AtomicUsize::new(0));
    let trait_ready = Arc::new(AtomicUsize::new(0));

    let bot = Client::with_parts(
        IrisEndpoint::parse("127.0.0.1:3000")?,
        KvStore::in_memory()?,
    )
    .prefix("!")
    .with_state(state.clone())
    .event_handler(CountingEventHandler {
        messages: trait_msgs.clone(),
        ready_calls: trait_ready,
    })
    .middleware(Middleware::new("count", move |ctx, next| {
        let hits = mw_hits_clone.clone();
        async move {
            hits.fetch_add(1, Ordering::Relaxed);
            next.run(ctx).await
        }
    }))
    .on_command("inc", |ctx| async move {
        let c = ctx.state::<CounterState>()?;
        let val = c.0.fetch_add(1, Ordering::Relaxed) + 1;
        ctx.reply(format!("count={val}")).await?;
        Ok(())
    })
    .on_command("boom", |_ctx| async move {
        bail!("intentional failure");
    })
    .on_regex(r"^주사위\s*(\d+)$", |ctx| async move {
        ctx.reply(format!("rolled:{}", ctx.text())).await?;
        Ok(())
    })?
    .on_error(move |err| {
        let errors = errors_clone.clone();
        async move {
            errors.fetch_add(1, Ordering::Relaxed);
            if let Some(chat) = err.chat {
                chat.reply(format!("ERR:{}", err.error)).await?;
            }
            // Return an error from on_error to verify no infinite recursion happens.
            bail!("meta error inside on_error");
        }
    });

    let app = TestApp::new(bot).await?;
    assert_eq!(app.send_message("!inc").await?.texts(), vec!["count=1"]);
    assert_eq!(app.send_message("!inc").await?.texts(), vec!["count=2"]);
    assert_eq!(
        app.send_message("주사위 20").await?.texts(),
        vec!["rolled:주사위 20"]
    );
    assert_eq!(
        app.send_message("!boom").await?.texts(),
        vec!["ERR:intentional failure"]
    );

    assert_eq!(mw_hits.load(Ordering::Relaxed), 4);
    assert_eq!(errors_seen.load(Ordering::Relaxed), 1);
    assert_eq!(trait_msgs.load(Ordering::Relaxed), 4);
    Ok(())
}

#[tokio::test]
async fn test_interactive_ask_collector() -> Result<()> {
    let bot = Client::with_parts(
        IrisEndpoint::parse("127.0.0.1:3000")?,
        KvStore::in_memory()?,
    )
    .prefix("!")
    .on_command("quiz", |ctx| async move {
        match ctx.ask("Capital of Korea?", Duration::from_secs(2)).await? {
            Some(ans) if ans.text().trim() == "Seoul" => {
                ctx.reply("Correct!").await?;
            }
            Some(_) => {
                ctx.reply("Wrong!").await?;
            }
            None => {
                ctx.reply("Timeout!").await?;
            }
        }
        Ok(())
    });

    let app = TestApp::new(bot).await?;

    // Start interactive command asynchronously
    let quiz_handle = app.spawn(TestMessage::new("!quiz").from(1001, "Alice"));
    let prompt = app.wait_for_replies(1, Duration::from_secs(1)).await;
    assert_eq!(prompt.texts(), vec!["Capital of Korea?"]);

    // Another user's message should NOT satisfy Alice's `ctx.ask`
    app.bot()
        .handle_raw_event(
            TestMessage::new("Busan")
                .from(2002, "Bob")
                .into_raw_event(55),
        )
        .await?;

    // Alice answers correctly
    app.bot()
        .handle_raw_event(
            TestMessage::new("Seoul")
                .from(1001, "Alice")
                .into_raw_event(56),
        )
        .await?;

    quiz_handle.await.unwrap()?;
    let all = app.server().recorded_replies();
    assert_eq!(all.len(), 2);
    assert_eq!(all[1].as_text(), Some("Correct!"));
    Ok(())
}

#[tokio::test]
async fn test_live_websocket_roundtrip_and_scheduler() -> Result<()> {
    let server = MockIrisServer::start().await?;
    server.set_bot_id(777_888);

    let ready_seen = Arc::new(AtomicUsize::new(0));
    let ready_clone = ready_seen.clone();
    let job_ticks = Arc::new(AtomicUsize::new(0));
    let job_clone = job_ticks.clone();

    let bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .prefix("!")
        .auto_fetch_long_message(false)
        .on_ready(move |app| {
            let ready = ready_clone.clone();
            async move {
                assert_eq!(app.bot_id(), Some(777_888));
                ready.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .every_immediate("tick", Duration::from_secs(60), move |_app| {
            let ticks = job_clone.clone();
            async move {
                ticks.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .on_command("ws", |ctx| async move {
            ctx.reply(format!("ws-ok:{}", ctx.room.id)).await?;
            Ok(())
        });

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let run_handle = tokio::spawn(async move {
        bot.run_until(async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // Wait for WS connection and on_ready
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while ready_seen.load(Ordering::Relaxed) == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(ready_seen.load(Ordering::Relaxed), 1);
    assert_eq!(server.ws_subscribers(), 1);
    assert!(job_ticks.load(Ordering::Relaxed) >= 1);

    // Broadcast a real WS message from the mock server
    let event = TestMessage::new("!ws").into_raw_event(9001);
    server.broadcast_event(&event);

    // Wait for HTTP /reply callback
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let replies = server.recorded_replies();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].as_text(), Some("ws-ok:2001"));

    let _ = shutdown_tx.send(());
    run_handle.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn test_prefix_enforcement_multiline_and_no_prefix() -> Result<()> {
    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .command(
            Command::new("hi", |ctx| async move {
                ctx.reply("hi-ok").await?;
                Ok(())
            })
            .alias("안녕"),
        )
        .command(
            Command::new("echo", |ctx| async move {
                ctx.reply(ctx.require_param()?).await?;
                Ok(())
            })
            .check(Check::has_param()),
        )
        .command(
            Command::new("raw", |ctx| async move {
                ctx.reply("raw-ok").await?;
                Ok(())
            })
            .no_prefix(),
        )
        .with_help_aliases(["help", "도움말"]);

    let app = TestApp::new(bot).await?;

    // Bare words MUST NOT bypass configured prefix!
    assert!(app.send_message("hi").await?.is_empty());
    assert!(app.send_message("안녕").await?.is_empty());
    assert!(app.send_message("help").await?.is_empty());
    assert!(app.send_message("도움말").await?.is_empty());

    // Prefixed invocations work
    assert_eq!(app.send_message("!hi").await?.texts(), vec!["hi-ok"]);
    assert_eq!(app.send_message("!안녕").await?.texts(), vec!["hi-ok"]);
    assert!(app.send_message("!도움말").await?.first_text().is_some());

    // Opt-in `.no_prefix()` works both with and without prefix
    assert_eq!(app.send_message("raw").await?.texts(), vec!["raw-ok"]);
    assert_eq!(app.send_message("!raw").await?.texts(), vec!["raw-ok"]);

    // Multiline & tab-separated commands work cleanly
    assert_eq!(
        app.send_message("!echo\n첫째줄\n둘째줄").await?.texts(),
        vec!["첫째줄\n둘째줄"]
    );
    assert_eq!(
        app.send_message("!echo\t탭인자").await?.texts(),
        vec!["탭인자"]
    );
    // Whitespace-only parameter is treated as absent
    assert!(app.send_message("!echo   \t ").await?.is_empty());

    Ok(())
}

#[tokio::test]
async fn test_cooldown_not_burned_on_later_guard_failure_and_room_scoped_staff() -> Result<()> {
    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .command(
            Command::new("say", |ctx| async move {
                ctx.reply(format!("said:{}", ctx.require_param()?)).await?;
                Ok(())
            })
            // Cooldown placed BEFORE has_param: missing param must NOT consume cooldown!
            .check(Check::cooldown_per_user_or_reply(
                Duration::from_secs(60),
                "쿨다운중",
            ))
            .check(Check::has_param()),
        )
        .command(
            Command::new("staffonly", |ctx| async move {
                ctx.reply("staff-pass").await?;
                Ok(())
            })
            .check(Check::room_staff()),
        );

    let app = TestApp::new(bot).await?;
    app.server().seed_room_member_type(3001, 500, 1); // HOST in room 3001
    app.server().seed_room_member_type(3002, 500, 2); // NORMAL in room 3002

    // 1. Missing param fails `has_param` -> does NOT consume cooldown
    assert!(app.send_message("!say").await?.is_empty());
    // 2. Valid call right after succeeds!
    assert_eq!(app.send_message("!say ok").await?.texts(), vec!["said:ok"]);
    // 3. Subsequent call hits cooldown
    assert_eq!(
        app.send_message("!say again").await?.texts(),
        vec!["쿨다운중"]
    );

    // 4. Room-scoped member_type: HOST in room 3001 passes, NORMAL in room 3002 denied
    assert_eq!(
        app.send(
            TestMessage::new("!staffonly")
                .from(500, "MultiRoomUser")
                .in_room(3001, "RoomA")
        )
        .await?
        .texts(),
        vec!["staff-pass"]
    );
    assert!(
        app.send(
            TestMessage::new("!staffonly")
                .from(500, "MultiRoomUser")
                .in_room(3002, "RoomB")
        )
        .await?
        .is_empty()
    );

    Ok(())
}

#[tokio::test]
async fn test_ask_consumes_reply_respects_global_guards_and_wait_for_event() -> Result<()> {
    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .check(Check::is_not_banned())
        .on_command("ping", |ctx| async move {
            ctx.reply("pong").await?;
            Ok(())
        })
        .on_command("askcmd", |ctx| async move {
            let ans = ctx.ask("아무거나 입력", Duration::from_secs(2)).await?;
            if let Some(a) = ans {
                ctx.reply(format!("got:{}", a.text())).await?;
            }
            Ok(())
        })
        .on_command("watchjoin", |ctx| async move {
            let joined = ctx
                .wait_for_event(Duration::from_secs(2), |ev| {
                    ev.event == EventKind::NewMember
                })
                .await;
            if let Some(ev) = joined {
                ctx.reply(format!("joined:{}", ev.sender_name())).await?;
            }
            Ok(())
        });

    let app = TestApp::new(bot).await?;
    app.ban_user(666)?;

    // Start ask prompt as Alice (1001)
    let handle = app.spawn(TestMessage::new("!askcmd").from(1001, "Alice"));
    let prompt = app.wait_for_replies(1, Duration::from_secs(1)).await;
    assert_eq!(prompt.texts(), vec!["아무거나 입력"]);

    // Alice answers "!ping" -> consumed by `ask`, MUST NOT trigger `!ping` ("pong")!
    app.bot()
        .handle_raw_event(
            TestMessage::new("!ping")
                .from(1001, "Alice")
                .into_raw_event(80),
        )
        .await?;
    handle.await.unwrap()?;
    let replies = app.server().drain_replies();
    let texts: Vec<&str> = replies.iter().filter_map(|r| r.as_text()).collect();
    assert_eq!(texts, vec!["아무거나 입력", "got:!ping"]);

    // Test wait_for_event on NewMember
    let join_handle = app.spawn(TestMessage::new("!watchjoin").from(1001, "Alice"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    // Banned user's NewMember event is filtered by global guard before event_bus
    app.bot()
        .handle_raw_event(
            TestMessage::new("joined")
                .origin("NEWMEM")
                .from(666, "Banned")
                .into_raw_event(81),
        )
        .await?;
    // Legitimate user joins
    app.bot()
        .handle_raw_event(
            TestMessage::new("joined")
                .origin("NEWMEM")
                .from(2002, "Newbie")
                .into_raw_event(82),
        )
        .await?;
    join_handle.await.unwrap()?;
    let join_replies = app.server().drain_replies();
    assert_eq!(join_replies[0].as_text(), Some("joined:Newbie"));

    Ok(())
}

#[tokio::test]
async fn test_ws_ping_pong_graceful_drain_and_zero_interval_safety() -> Result<()> {
    let server = MockIrisServer::start().await?;
    let zero_ticks = Arc::new(AtomicUsize::new(0));
    let zero_clone = zero_ticks.clone();

    let bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .prefix("!")
        .auto_fetch_long_message(false)
        .every_immediate("zero-safe", Duration::ZERO, move |_app| {
            let t = zero_clone.clone();
            async move {
                t.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .on_command("slow", |ctx| async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            ctx.reply("drained-ok").await?;
            Ok(())
        });

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let run_handle = tokio::spawn(async move {
        bot.run_until(async move {
            let _ = shutdown_rx.await;
        })
        .await
    });

    // Wait for WS connection
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.ws_subscribers() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(server.ws_subscribers(), 1);

    // 1. Server Ping must be answered with Pong!
    server.send_ws_ping(b"keepalive");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.ws_pongs_received() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(server.ws_pongs_received() >= 1);

    // 2. Duration::ZERO scheduled job did not panic and ticked cleanly
    assert!(zero_ticks.load(Ordering::Relaxed) >= 1);

    // 3. Graceful shutdown drains in-flight slow handler before returning
    server.broadcast_event(&TestMessage::new("!slow").into_raw_event(9100));
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = shutdown_tx.send(());
    run_handle.await.unwrap()?;

    let replies = server.recorded_replies();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].as_text(), Some("drained-ok"));

    Ok(())
}

#[tokio::test]
async fn test_validate_manifest_and_webhook_server() -> Result<()> {
    let server = MockIrisServer::start().await?;

    // Duplicate command triggers must be caught by `validate()`
    let dup_bot = Client::builder(server.url())?
        .in_memory_kv()?
        .prefix("!")
        .on_command("dup", |_| async { Ok(()) })
        .on_command("dup", |_| async { Ok(()) });
    assert!(dup_bot.validate().is_err());

    // Help collision caught by `validate()`
    let help_dup = Client::builder(server.url())?
        .in_memory_kv()?
        .prefix("!")
        .on_command("help", |_| async { Ok(()) })
        .with_help("help");
    assert!(help_dup.validate().is_err());

    // Valid bot passes validate(), emits structured manifest, and serves HTTP webhooks
    let bot = Client::builder(server.url())?
        .in_memory_kv()?
        .prefix("!")
        .auto_fetch_long_message(false)
        .command(
            Command::new("wh", |ctx| async move {
                ctx.reply(format!("webhook:{}", ctx.require_param()?))
                    .await?;
                Ok(())
            })
            .desc("웹훅 테스트")
            .check(Check::has_param()),
        );
    bot.validate()?;

    let manifest = bot.manifest_json();
    assert_eq!(manifest["prefixes"][0], "!");
    assert_eq!(manifest["commands"][0]["effective_triggers"][0], "!wh");
    assert_eq!(manifest["commands"][0]["guards"][0], "has_param");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let wh_bot = bot.clone();
    let handle = tokio::spawn(async move {
        wh_bot
            .serve_webhook_listener(listener, async move {
                let _ = rx.await;
            })
            .await
    });

    let http = reqwest::Client::new();
    let health = http.get(format!("http://{addr}/health")).send().await?;
    assert!(health.status().is_success());

    let event = TestMessage::new("!wh hello-hook").into_raw_event(7001);
    let post = http
        .post(format!("http://{addr}/webhook"))
        .json(&event)
        .send()
        .await?;
    assert!(post.status().is_success());

    let replies = server.recorded_replies();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].as_text(), Some("webhook:hello-hook"));

    let _ = tx.send(());
    handle.await.unwrap()?;
    Ok(())
}
