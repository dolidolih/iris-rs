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

#[tokio::test]
async fn test_max_concurrency_one_ask_no_deadlock_confirm_and_self_echo() -> Result<()> {
    let server = MockIrisServer::start().await?;
    server.set_bot_id(999_999);

    let bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .prefix("!")
        .max_concurrency(1)
        .allow_self_commands(true)
        .auto_fetch_long_message(false)
        .on_command("confirmtest", |ctx| async move {
            match ctx.confirm("진행할까요?", Duration::from_secs(2)).await? {
                Some(true) => ctx.reply("confirmed-yes").await?,
                Some(false) => ctx.reply("confirmed-no").await?,
                None => ctx.reply("confirmed-timeout").await?,
            };
            Ok(())
        })
        .on_command("selfask", |ctx| async move {
            let ans = ctx.ask("봇 질문?", Duration::from_secs(2)).await?;
            ctx.reply(format!(
                "self-ans={}",
                ans.map(|a| a.text().to_owned()).unwrap_or_default()
            ))
            .await?;
            Ok(())
        });

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let run_bot = bot.clone();
    let run_handle = tokio::spawn(async move {
        run_bot
            .run_until(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.ws_subscribers() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 1. Even with max_concurrency(1), ctx.confirm releases its permit while parked so the
    //    user's reply arrives instead of deadlocking!
    server.broadcast_event(
        &TestMessage::new("!confirmtest")
            .from(1001, "Alice")
            .into_raw_event(9501),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(server.recorded_replies()[0].as_text(), Some("진행할까요?"));

    server.broadcast_event(
        &TestMessage::new("네")
            .from(1001, "Alice")
            .into_raw_event(9502),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.recorded_replies().len() < 2 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        server.recorded_replies()[1].as_text(),
        Some("confirmed-yes")
    );
    server.drain_replies();

    // 2. Under allow_self_commands(true), bot's own echoed prompt (WRITE) must NOT self-consume `ctx.ask`!
    server.broadcast_event(
        &TestMessage::new("!selfask")
            .from(999_999, "TestBot")
            .origin("WRITE")
            .into_raw_event(9503),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.recorded_replies().is_empty() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(server.recorded_replies()[0].as_text(), Some("봇 질문?"));

    // Simulate Iris echoing the bot's own prompt back as WRITE
    server.broadcast_event(
        &TestMessage::new("봇 질문?")
            .from(999_999, "TestBot")
            .origin("WRITE")
            .into_raw_event(9504),
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Now send the actual answer from the bot account
    server.broadcast_event(
        &TestMessage::new("실제답변")
            .from(999_999, "TestBot")
            .origin("WRITE")
            .into_raw_event(9505),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.recorded_replies().len() < 2 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        server.recorded_replies()[1].as_text(),
        Some("self-ans=실제답변")
    );

    let _ = shutdown_tx.send(());
    run_handle.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn test_reply_on_invalid_input_testapp_jobs_ready_and_reconnect() -> Result<()> {
    let ready_count = Arc::new(AtomicUsize::new(0));
    let reconnect_count = Arc::new(AtomicUsize::new(0));
    let r1 = ready_count.clone();
    let r2 = reconnect_count.clone();

    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .reply_on_invalid_input(true)
        .on_ready(move |app| {
            let c = r1.clone();
            async move {
                c.fetch_add(1, Ordering::Relaxed);
                app.send_text(2001, "bot-ready").await?;
                Ok(())
            }
        })
        .on_reconnect(move |_app| {
            let c = r2.clone();
            async move {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .every("daily", Duration::from_secs(3600), |app| async move {
            app.send_text(2001, "daily-briefing").await?;
            Ok(())
        })
        .on_command("repeat", |ctx| async move {
            let mut args = ctx.args();
            let count: u32 = args.require("횟수")?;
            let word = args.require_str("단어")?;
            ctx.reply(format!("{word}x{count}")).await?;
            Ok(())
        });

    let app = TestApp::new(bot).await?;

    // InvalidInput automatically replies with Korean hint
    let bad = app.send_message("!repeat abc").await?;
    assert_eq!(bad.len(), 1);
    assert!(bad.first_text().unwrap().contains("횟수"));

    let ok = app.send_message("!repeat 3 안녕").await?;
    assert_eq!(ok.texts(), vec!["안녕x3"]);

    // Deterministic TestApp::trigger_ready & TestApp::run_job
    let ready_replies = app.trigger_ready().await?;
    assert_eq!(ready_replies.texts(), vec!["bot-ready"]);
    assert_eq!(ready_count.load(Ordering::Relaxed), 1);

    let job_replies = app.run_job("daily").await?;
    assert_eq!(job_replies.texts(), vec!["daily-briefing"]);
    assert!(app.run_job("nonexistent").await.is_err());

    // Live WS disconnect fires on_reconnect (NOT on_ready a second time)
    let ws_ready = Arc::new(AtomicUsize::new(0));
    let ws_recon = Arc::new(AtomicUsize::new(0));
    let wr1 = ws_ready.clone();
    let wr2 = ws_recon.clone();
    let server = MockIrisServer::start().await?;
    let ws_bot = Client::with_parts(server.endpoint().clone(), KvStore::in_memory()?)
        .reconnect_delay(Duration::from_millis(60))
        .on_ready(move |_| {
            let c = wr1.clone();
            async move {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        })
        .on_reconnect(move |_| {
            let c = wr2.clone();
            async move {
                c.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        });

    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        ws_bot
            .run_until(async move {
                let _ = rx.await;
            })
            .await
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while ws_ready.load(Ordering::Relaxed) == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(ws_ready.load(Ordering::Relaxed), 1);

    server.disconnect_ws_clients();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while ws_recon.load(Ordering::Relaxed) == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(ws_ready.load(Ordering::Relaxed), 1);
    assert!(ws_recon.load(Ordering::Relaxed) >= 1);

    let _ = tx.send(());
    handle.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn test_webhook_secret_chunked_and_legacy_sql_fallback() -> Result<()> {
    let server = MockIrisServer::start().await?;
    let bot = Client::builder(server.url())?
        .in_memory_kv()?
        .prefix("!")
        .webhook_secret("top-secret-token")
        .auto_fetch_long_message(false)
        .on_command("echo", |ctx| async move {
            ctx.reply(ctx.require_param()?).await?;
            Ok(())
        });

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
    let event = TestMessage::new("!echo chunked-ok").into_raw_event(8001);

    // Wrong secret -> 401
    let unauth = http
        .post(format!("http://{addr}/webhook"))
        .header("X-Iris-Secret", "wrong")
        .json(&event)
        .send()
        .await?;
    assert_eq!(unauth.status().as_u16(), 401);

    // Unsupported method -> 405
    let bad_method = http
        .put(format!("http://{addr}/webhook"))
        .header("X-Iris-Secret", "top-secret-token")
        .send()
        .await?;
    assert_eq!(bad_method.status().as_u16(), 405);

    // Chunked transfer-encoding with valid secret -> 200
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let payload = serde_json::to_string(&event)?;
    let mid = payload.len() / 2;
    let p1 = &payload[..mid];
    let p2 = &payload[mid..];
    let raw_req = format!(
        "POST /webhook HTTP/1.1\r\nHost: {addr}\r\nX-Iris-Secret: top-secret-token\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        p1.len(),
        p1,
        p2.len(),
        p2
    );
    let mut tcp = tokio::net::TcpStream::connect(addr).await?;
    tcp.write_all(raw_req.as_bytes()).await?;
    let mut resp_buf = String::new();
    tcp.read_to_string(&mut resp_buf).await?;
    assert!(resp_buf.starts_with("HTTP/1.1 200 OK"), "resp: {resp_buf}");
    assert_eq!(server.recorded_replies()[0].as_text(), Some("chunked-ok"));

    let _ = tx.send(());
    handle.await.unwrap()?;

    // Legacy 404 fallback for get_source / get_previous_chat
    let fb_bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .on_command("src", |ctx| async move {
            let src = ctx.get_source().await?.expect("legacy source");
            let prev = ctx.get_previous_chat(1).await?.expect("legacy prev");
            ctx.reply(format!("{}|{}", src.text(), prev.text())).await?;
            Ok(())
        });
    let app = TestApp::new(fb_bot).await?;
    app.server().set_legacy_endpoints_404(true);
    let id1 = app.seed_chat(TestMessage::new("origin-msg").id(500));
    let id2 = app.seed_chat(TestMessage::new("prev-msg").id(501).prev_id(id1));
    let replies = app
        .send(
            TestMessage::new("!src")
                .id(502)
                .prev_id(id2)
                .as_reply_to(id1),
        )
        .await?;
    assert_eq!(replies.texts(), vec!["origin-msg|prev-msg"]);

    Ok(())
}

#[tokio::test]
async fn test_bot_v2_dx_help_captures_unknown_shutdown_dedup_daily_and_errors() -> Result<()> {
    // 1. Bot::validate() rejects empty prefix, duplicate help triggers, EventKind::Error,
    //    duplicate job names, and invalid daily_at schedules.
    assert!(
        Client::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .prefix("")
            .validate()
            .is_err()
    );
    assert!(
        Client::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .with_help_aliases(["!help", "!HELP"])
            .validate()
            .is_err()
    );
    assert!(
        Client::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .on_event(EventKind::Error, |_| async { Ok(()) })
            .validate()
            .is_err()
    );
    assert!(
        Client::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .every("dup", Duration::from_secs(60), |_| async { Ok(()) })
            .every("dup", Duration::from_secs(120), |_| async { Ok(()) })
            .validate()
            .is_err()
    );
    assert!(
        Client::builder("127.0.0.1:3000")?
            .in_memory_kv()?
            .daily_at_kst("bad_hour", 25, 0, |_| async { Ok(()) })
            .validate()
            .is_err()
    );

    // 2. Comprehensive DX bot: Router::description, !help <cmd>, regex captures, unknown command,
    //    dedup middleware, global typed error + no double on_error, router middleware attribution,
    //    max_reply_chars, ask_choice, daily_at_kst, on_shutdown.
    let saw_typed_invalid_in_global_mw = Arc::new(AtomicUsize::new(0));
    let mw_flag = saw_typed_invalid_in_global_mw.clone();
    let shutdown_fired = Arc::new(AtomicUsize::new(0));
    let shut_flag = shutdown_fired.clone();

    let mod_router = Router::named("Moderation")
        .description("Room moderation & admin tools")
        .layer(Middleware::new("router-block", |ctx, next| async move {
            if ctx.text().contains("mw-fail") {
                return Err(Error::InvalidInput("blocked-in-mw".into()));
            }
            next.run(ctx).await
        }))
        .command(
            Command::new("kick", |ctx| async move {
                let target = ctx.args().require_str("대상")?;
                ctx.reply(format!("kicked:{target}")).await?;
                Ok(())
            })
            .usage("!kick <대상>")
            .desc("사용자를 추방합니다"),
        );

    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .with_help("help")
        .reply_on_invalid_input(true)
        .max_reply_chars(200)
        .webhook_secret("wh-sec")
        .middleware(Middleware::dedup(Duration::from_secs(60)))
        .middleware(Middleware::new("global-wrap", move |ctx, next| {
            let flag = mw_flag.clone();
            async move {
                let res = next.run(ctx).await;
                if let Err(Error::InvalidInput(_)) = &res {
                    flag.fetch_add(1, Ordering::SeqCst);
                }
                res.map_err(|e| e.with_context("global-mw"))
            }
        }))
        .router(mod_router)
        .on_command("long", |ctx| async move {
            ctx.reply("a".repeat(250)).await?;
            Ok(())
        })
        .on_command("chunk10", |ctx| async move {
            Reply::text("1234567890abcdefghij")
                .auto_chunk(10)
                .send(&ctx)
                .await?;
            Ok(())
        })
        .on_command("choose", |ctx| async move {
            let pick = ctx
                .ask_choice(
                    "메뉴를 고르세요",
                    &["아메리카노", "라떼", "녹차"],
                    Duration::from_secs(2),
                )
                .await?;
            ctx.reply(format!("picked={pick:?}")).await?;
            Ok(())
        })
        .on_regex_captures(r"order#(\d+)-(\w+)", |ctx, caps| async move {
            let id = ctx.capture(1).unwrap_or("-");
            let item = caps.get(2).map(String::as_str).unwrap_or("-");
            ctx.reply(format!("ord:{id}:{item}")).await?;
            Ok(())
        })?
        .on_unknown_command(|ctx| async move {
            ctx.reply(format!("unknown:{}", ctx.command())).await?;
            Ok(())
        })
        .daily_at_kst("morning", 9, 0, |app| async move {
            app.send_text(2001, "good-morning").await?;
            Ok(())
        })
        .on_shutdown(move |app| {
            let c = shut_flag.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                app.send_text(2001, "bye-shutdown").await?;
                Ok(())
            }
        })
        .on_new_member(|ctx| async move {
            ctx.reply(format!("hi@{}#{}", ctx.room.id, ctx.sender_name()))
                .await?;
            Ok(())
        })
        .on_del_member(|ctx| async move {
            ctx.reply(format!("bye@{}#{}", ctx.room.id, ctx.sender_name()))
                .await?;
            Ok(())
        });

    bot.validate()?;
    let manifest = bot.manifest_json().to_string();
    assert!(manifest.contains("Room moderation & admin tools"));

    let app = TestApp::new(bot).await?;

    // !help includes Router::description, and !HELP <cmd> (case-insensitive) renders detailed help
    let help_all = app.send_message("!HELP").await?;
    let help_joined = help_all.texts().join("");
    assert!(help_joined.contains("Room moderation & admin tools"));
    assert!(help_joined.contains("Moderation"));

    let help_cmd = app.send_message("!help kick").await?;
    let help_cmd_joined = help_cmd.texts().join("");
    assert!(help_cmd_joined.contains("!kick <대상>"));
    assert!(help_cmd_joined.contains("사용자를 추방합니다"));

    // Regex captures
    let cap = app.send_message("check order#42-coffee please").await?;
    assert_eq!(cap.texts().join(""), "ord:42:coffee");

    // Unknown command
    let unk = app.send_message("!doesnotexist").await?;
    assert_eq!(unk.texts().join(""), "unknown:!doesnotexist");

    // Middleware::dedup drops duplicate message ID
    let first = app.send(TestMessage::new("!kick bob").id(7777)).await?;
    assert_eq!(first.texts(), vec!["kicked:bob"]);
    let dup = app.send(TestMessage::new("!kick bob").id(7777)).await?;
    assert!(dup.is_empty());

    // Handler InvalidInput -> global middleware sees typed InvalidInput, replies once, and on_error fires ONCE (not twice!)
    app.take_errors();
    let bad = app.send_message("!kick").await?;
    assert!(!bad.is_empty());
    assert!(bad.texts().join("").contains("대상"));
    assert_eq!(saw_typed_invalid_in_global_mw.load(Ordering::SeqCst), 1);
    let errs = app.take_errors();
    assert_eq!(errs.len(), 1, "expected single on_error call, got {errs:?}");
    assert_eq!(errs[0].handler, "kick");

    // Router middleware error is attributed to "middleware" and does NOT fire reply_on_invalid_input
    let mw_err_replies = app.send_message("!kick mw-fail").await?;
    assert!(
        mw_err_replies.is_empty(),
        "router middleware error must not auto-reply as handler InvalidInput"
    );
    let mw_errs = app.take_errors();
    assert_eq!(mw_errs.len(), 1);
    assert_eq!(mw_errs[0].event_kind, "middleware");
    assert_eq!(mw_errs[0].handler, "router-block");

    // max_reply_chars(200) auto-chunks long ctx.reply(...) and Reply::auto_chunk(10) overrides per-reply
    let long_rep = app.send_message("!long").await?;
    assert_eq!(long_rep.texts().len(), 2);
    assert_eq!(long_rep.texts()[0].len(), 200);
    assert_eq!(long_rep.texts()[1].len(), 50);

    let chunk10 = app.send_message("!chunk10").await?;
    assert_eq!(chunk10.texts(), vec!["1234567890", "abcdefghij"]);

    // ask_choice matches 1-based number ("2") and label ("녹차")
    let h1 = app.spawn(TestMessage::new("!choose").from(1001, "Alice"));
    app.wait_for_replies(1, Duration::from_secs(1)).await;
    app.dispatch(TestMessage::new("2").from(1001, "Alice"))
        .await?;
    h1.await.unwrap()?;
    let c1 = app.server().drain_replies();
    let c1_joined: String = c1.iter().filter_map(|r| r.as_text()).collect();
    assert!(c1_joined.contains("picked=Some(1)"), "got {c1_joined}");

    let h2 = app.spawn(TestMessage::new("!choose").from(1001, "Alice"));
    app.wait_for_replies(1, Duration::from_secs(1)).await;
    app.dispatch(TestMessage::new("녹차").from(1001, "Alice"))
        .await?;
    h2.await.unwrap()?;
    let c2 = app.server().drain_replies();
    let c2_joined: String = c2.iter().filter_map(|r| r.as_text()).collect();
    assert!(c2_joined.contains("picked=Some(2)"), "got {c2_joined}");

    // daily_at_kst via run_job, on_shutdown via trigger_shutdown, room-scoped member triggers, send_webhook
    let daily = app.run_job("morning").await?;
    assert_eq!(daily.texts().join(""), "good-morning");

    let shut = app.trigger_shutdown().await?;
    assert_eq!(shut.texts().join(""), "bye-shutdown");
    assert_eq!(shutdown_fired.load(Ordering::SeqCst), 1);

    let nm = app
        .trigger_new_member_in_room(4040, "VIP", 55, "Eve")
        .await?;
    assert_eq!(nm.texts().join(""), "hi@4040#Eve");
    let dm = app
        .trigger_del_member_in_room(4040, "VIP", 55, "Eve")
        .await?;
    assert_eq!(dm.texts().join(""), "bye@4040#Eve");

    let wh = app
        .send_webhook(TestMessage::new("!kick frank"), Some("wh-sec"))
        .await?;
    assert_eq!(wh.texts().join(""), "kicked:frank");

    Ok(())
}

#[tokio::test]
async fn test_webhook_411_and_async_shutdown_drain_and_slowloris() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let server = MockIrisServer::start().await?;
    let completed = Arc::new(AtomicUsize::new(0));
    let comp_c = completed.clone();

    let bot = Client::builder(server.url())?
        .in_memory_kv()?
        .prefix("!")
        .webhook_timeout(Duration::from_secs(10))
        .webhook_async_dispatch(true)
        .auto_fetch_long_message(false)
        .on_command("slow", move |ctx| {
            let c = comp_c.clone();
            async move {
                tokio::time::sleep(Duration::from_millis(80)).await;
                c.fetch_add(1, Ordering::SeqCst);
                ctx.reply("slow-done").await?;
                Ok(())
            }
        });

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

    // 1. POST without Content-Length or Transfer-Encoding: chunked -> 411 Length Required
    {
        let mut tcp = tokio::net::TcpStream::connect(addr).await?;
        tcp.write_all(b"POST /webhook HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await?;
        let mut resp = String::new();
        tcp.read_to_string(&mut resp).await?;
        assert!(
            resp.starts_with("HTTP/1.1 411 Length Required"),
            "expected 411, got: {resp}"
        );
    }

    // 2. Open an idle slowloris connection that never finishes sending headers
    let _slowloris = {
        let mut tcp = tokio::net::TcpStream::connect(addr).await?;
        tcp.write_all(b"POST /webhook HTTP/1.1\r\nHost: localhost\r\n")
            .await?;
        tcp
    };

    // 3. Send an async webhook event -> gets 200 OK immediately, then immediately trigger shutdown
    let ev = TestMessage::new("!slow").into_raw_event(9090);
    let resp = reqwest::Client::new()
        .post(format!("http://{addr}/webhook"))
        .json(&ev)
        .send()
        .await?;
    assert_eq!(resp.status().as_u16(), 200);

    let start = tokio::time::Instant::now();
    let _ = tx.send(());
    handle.await.unwrap()?;
    let elapsed = start.elapsed();

    // Must drain the acknowledged async event AND must NOT wait 10s for slowloris connection!
    assert_eq!(completed.load(Ordering::SeqCst), 1);
    assert_eq!(server.recorded_replies()[0].as_text(), Some("slow-done"));
    assert!(
        elapsed < Duration::from_secs(2),
        "shutdown should interrupt slowloris promptly, took {elapsed:?}"
    );
    Ok(())
}

#[cfg(feature = "kakaolink")]
#[tokio::test]
async fn test_kakaolink_offline_bot_integration_receiver_id_and_http_error() -> Result<()> {
    let bot = Client::builder("127.0.0.1:3000")?
        .in_memory_kv()?
        .prefix("!")
        .with_kakaolink_config("MOCK_APP_KEY", "https://bot.example.com")?
        .on_command("card", |ctx| async move {
            ctx.reply_kakaolink(12345, serde_json::json!({ "TITLE": "Hello Card" }))
                .await?;
            Ok(())
        });

    let app = TestApp::new(bot).await?;
    // Two rooms with identical title "DupRoom" to verify receiver_id disambiguation!
    app.seed_room(iris_rs::testing::MockRoom {
        id: 3001,
        name: "DupRoom".into(),
        room_type: "MultiChat".into(),
        members: vec![1001],
    });
    app.seed_room(iris_rs::testing::MockRoom {
        id: 3002,
        name: "DupRoom".into(),
        room_type: "MultiChat".into(),
        members: vec![1001],
    });

    app.send_in_room(3002, "DupRoom", "!card").await?;
    let sent = app.drain_kakaolinks();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].app_key, "MOCK_APP_KEY");
    assert_eq!(sent[0].template_id, Some(12345));
    assert_eq!(sent[0].template_args["TITLE"], "Hello Card");
    assert_eq!(sent[0].receiver_id, Some(3002));
    assert_eq!(sent[0].receiver_title.as_deref(), Some("DupRoom"));
    // Cold start logged in once before the first /picker/link
    assert_eq!(app.server().kakaolink_login_count(), 1);

    // HTTP 400 on /picker/link must NOT trigger a wasted re-login!
    app.server()
        .set_fail_kakaolink_picker_status(Some((400, "bad template".into())));
    app.take_errors();
    app.send_in_room(3002, "DupRoom", "!card").await?;
    assert_eq!(app.server().kakaolink_login_count(), 1);
    let errs = app.take_errors();
    assert_eq!(errs.len(), 1);
    assert!(errs[0].message.contains("400"));

    // Bot::with_kakaolink_from_kv() loads config from KV automatically
    let kv = KvStore::in_memory()?;
    kv.set_kakaolink_config("KV_APP_KEY", "https://kv.example.com")?;
    let kv_bot = Client::with_parts(IrisEndpoint::parse("127.0.0.1:3000")?, kv)
        .prefix("!")
        .with_kakaolink_from_kv()
        .on_command("kvcard", |ctx| async move {
            ctx.reply_kakaolink(777, serde_json::json!({ "K": "V" }))
                .await?;
            Ok(())
        });
    let kv_app = TestApp::with_existing_kv(kv_bot).await?;
    kv_app.send_message("!kvcard").await?;
    let kv_sent = kv_app.recorded_kakaolinks();
    assert_eq!(kv_sent.len(), 1);
    assert_eq!(kv_sent[0].app_key, "KV_APP_KEY");
    assert_eq!(kv_sent[0].template_id, Some(777));

    Ok(())
}
