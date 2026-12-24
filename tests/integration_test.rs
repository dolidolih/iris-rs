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
