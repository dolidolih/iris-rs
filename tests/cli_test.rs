#![cfg(feature = "cli")]

use std::time::Duration;

use iris_rs::testing::{MockIrisServer, MockRoom, TestMessage};
use iris_rs::{KvStore, Result};
use serde_json::Value;
use tempfile::TempDir;
use tokio::process::Command;

fn bin_path() -> &'static str {
    env!("CARGO_BIN_EXE_iris-rs")
}

#[tokio::test]
async fn test_cli_adhoc_commands_against_mock_server() -> Result<()> {
    let server = MockIrisServer::start().await?;
    server.seed_room(MockRoom {
        id: 2001,
        name: "DevTeam".into(),
        room_type: "MultiChat".into(),
        members: vec![1001],
    });
    server.seed_chat(
        TestMessage::new("hello world from history")
            .id(501)
            .into_raw_event(501),
    );

    let url = server.url().to_owned();
    let tmp = TempDir::new()?;
    let db = tmp.path().join("test.db");

    // 1. iris-rs llms & iris-rs schema
    let out = Command::new(bin_path()).arg("llms").output().await?;
    assert!(out.status.success());
    let llms = String::from_utf8_lossy(&out.stdout);
    assert!(llms.contains("iris-rs"));
    assert!(llms.contains("TestApp"));

    let out = Command::new(bin_path()).arg("schema").output().await?;
    assert!(out.status.success());
    let schema_doc = String::from_utf8_lossy(&out.stdout);
    assert!(schema_doc.contains("db1.chat_logs"));
    assert!(schema_doc.contains("db2.open_chat_member"));
    assert!(schema_doc.contains("crypto_user_database"));

    // 2. iris-rs --url ... --json doctor
    let out = Command::new(bin_path())
        .args(["--url", &url, "--json", "doctor"])
        .output()
        .await?;
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(doc["ws_ok"], true);
    assert_eq!(doc["config"]["bot_id"], 999_999);

    // 3. iris-rs --url ... --json rooms
    let out = Command::new(bin_path())
        .args(["--url", &url, "--json", "rooms", "--search", "Dev"])
        .output()
        .await?;
    assert!(out.status.success());
    let rooms: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(rooms["rooms"][0]["name"], "DevTeam");

    // 4. iris-rs send by ID and by --room-name
    let out = Command::new(bin_path())
        .args(["--url", &url, "send", "2001", "hello", "cli"])
        .output()
        .await?;
    assert!(out.status.success());
    let out = Command::new(bin_path())
        .args([
            "--url",
            &url,
            "send",
            "--room-name",
            "DevTeam",
            "sent by name",
        ])
        .output()
        .await?;
    assert!(out.status.success());

    let replies = server.drain_replies();
    assert_eq!(replies.len(), 2);
    assert_eq!(replies[0].as_text(), Some("hello cli"));
    assert_eq!(replies[1].as_text(), Some("sent by name"));

    // 5. iris-rs history & search
    let out = Command::new(bin_path())
        .args(["--url", &url, "--json", "history", "2001"])
        .output()
        .await?;
    assert!(out.status.success());
    let hist: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(hist["items"][0]["msg"], "hello world from history");

    let out = Command::new(bin_path())
        .args(["--url", &url, "--json", "search", "history"])
        .output()
        .await?;
    assert!(out.status.success());
    let search: Value = serde_json::from_slice(&out.stdout)?;
    assert_eq!(search["hits"][0]["id"], 501);

    // 6. iris-rs listen --format jsonl --count 1
    let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.ws_subscribers() > 0 && tokio::time::Instant::now() < settle_deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let child = Command::new(bin_path())
        .args([
            "--url",
            &url,
            "--format",
            "jsonl",
            "listen",
            "--count",
            "1",
            "--no-reconnect",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.ws_subscribers() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(server.ws_subscribers(), 1);
    server.broadcast_event(&TestMessage::new("live ws event").into_raw_event(888));

    let listen_out = child.wait_with_output().await?;
    assert!(listen_out.status.success());
    let line = String::from_utf8_lossy(&listen_out.stdout);
    let parsed: Value = serde_json::from_str(line.trim())?;
    assert_eq!(parsed["msg"], "live ws event");

    // 7. Local admin / ban / kv / kakaolink config / service dry-run
    let db_str = db.to_string_lossy().to_string();
    assert!(
        Command::new(bin_path())
            .args(["--db", &db_str, "admin", "add", "12345"])
            .status()
            .await?
            .success()
    );
    assert!(
        Command::new(bin_path())
            .args(["--db", &db_str, "ban", "add", "99999"])
            .status()
            .await?
            .success()
    );
    assert!(
        Command::new(bin_path())
            .args(["--db", &db_str, "kv", "put", "theme", r#"{"mode":"dark"}"#])
            .status()
            .await?
            .success()
    );
    assert!(
        Command::new(bin_path())
            .args([
                "--db",
                &db_str,
                "kakaolink",
                "config",
                "MYKEY",
                "https://ex.com"
            ])
            .status()
            .await?
            .success()
    );

    let kv = KvStore::open(&db)?;
    assert!(kv.is_admin(12345)?);
    assert!(kv.is_banned(99999)?);
    assert_eq!(kv.kakaolink_config()?.unwrap().app_key, "MYKEY");
    assert_eq!(kv.search_json("mode", "dark")?.len(), 1);

    let svc = Command::new(bin_path())
        .args([
            "service",
            "create",
            "--dry-run",
            "--endpoint",
            "127.0.0.1:3000",
            "--name",
            "mybot",
        ])
        .output()
        .await?;
    assert!(svc.status.success());
    let unit = String::from_utf8_lossy(&svc.stdout);
    assert!(unit.contains("ExecStart="));
    assert!(unit.contains("IRIS_URL=127.0.0.1:3000"));

    // 8. iris-rs init (modular & minimal)
    let mod_dir = tmp.path().join("modular-bot");
    let init_out = Command::new(bin_path())
        .args([
            "init",
            &mod_dir.to_string_lossy(),
            "--template",
            "modular",
            "--iris-rs-path",
            env!("CARGO_MANIFEST_DIR"),
        ])
        .output()
        .await?;
    assert!(init_out.status.success());
    assert!(mod_dir.join("Cargo.toml").exists());
    assert!(mod_dir.join("AGENTS.md").exists());
    assert!(mod_dir.join("CLAUDE.md").exists());
    assert!(mod_dir.join("src/routers/general.rs").exists());
    assert!(mod_dir.join("tests/bot_test.rs").exists());
    assert!(mod_dir.join("src/lib.rs").exists());
    assert!(mod_dir.join("iris.db").exists());

    // 9. iris-rs init --iris-rs-version pins crates.io version cleanly
    let ver_dir = tmp.path().join("ver-bot");
    let ver_out = Command::new(bin_path())
        .args([
            "init",
            &ver_dir.to_string_lossy(),
            "--template",
            "minimal",
            "--iris-rs-version",
            "0.1",
        ])
        .output()
        .await?;
    assert!(ver_out.status.success());
    let ver_toml = std::fs::read_to_string(ver_dir.join("Cargo.toml"))?;
    assert!(ver_toml.contains(r#"version = "0.1""#));

    // 10. iris-rs service create rejects path traversal & newline injection
    let bad_svc = Command::new(bin_path())
        .args([
            "service",
            "create",
            "--dry-run",
            "--endpoint",
            "127.0.0.1:3000",
            "--name",
            "../evil",
        ])
        .output()
        .await?;
    assert!(!bad_svc.status.success());

    // 11. iris-rs listen answers WebSocket Ping with Pong and runs --exec non-blocking
    let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.ws_subscribers() > 0 && tokio::time::Instant::now() < settle_deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let marker = tmp.path().join("exec_out.txt");
    let exec_cmd = format!("echo \"$IRIS_ROOM_ID:$IRIS_MSG\" > {:?}", marker);
    let child = Command::new(bin_path())
        .args([
            "--url",
            &url,
            "--format",
            "jsonl",
            "listen",
            "--count",
            "1",
            "--no-reconnect",
            "--exec",
            &exec_cmd,
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while server.ws_subscribers() == 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    server.send_ws_ping(b"cli-ping");
    let pong_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while server.ws_pongs_received() == 0 && tokio::time::Instant::now() < pong_deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(server.ws_pongs_received() >= 1);

    server.broadcast_event(&TestMessage::new("exec-hook-msg").into_raw_event(889));
    let out = child.wait_with_output().await?;
    assert!(out.status.success());
    let marker_text = std::fs::read_to_string(&marker)?;
    assert_eq!(marker_text.trim(), "2001:exec-hook-msg");

    // 12. Piped stdin + --image sends BOTH caption text AND image!
    let img_path = tmp.path().join("sample.png");
    std::fs::write(&img_path, b"\x89PNG\r\n\x1a\nfake")?;
    let mut send_child = Command::new(bin_path())
        .args([
            "--url",
            &url,
            "send",
            "2001",
            "--image",
            &img_path.to_string_lossy(),
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()?;
    if let Some(mut stdin) = send_child.stdin.take() {
        use tokio::io::AsyncWriteExt;
        stdin.write_all(b"caption from stdin\r\n").await?;
    }
    let send_out = send_child.wait_with_output().await?;
    assert!(
        send_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&send_out.stderr)
    );
    let sent_both = server.drain_replies();
    assert_eq!(sent_both.len(), 2);
    assert_eq!(sent_both[0].as_text(), Some("caption from stdin"));
    assert_eq!(sent_both[1].reply_type, "image_multiple");

    // 13. Ambiguous --room-name fails clearly with candidate list & structured --json error
    server.seed_room(MockRoom {
        id: 2002,
        name: "DevTeam-QA".into(),
        room_type: "MultiChat".into(),
        members: vec![1001],
    });
    let amb = Command::new(bin_path())
        .args([
            "--url",
            &url,
            "--json",
            "send",
            "--room-name",
            "Dev",
            "hello",
        ])
        .output()
        .await?;
    assert!(!amb.status.success());
    let err_json: Value = serde_json::from_slice(&amb.stderr)?;
    assert!(err_json["error"].as_str().unwrap_or("").contains("2001"));
    assert!(err_json["error"].as_str().unwrap_or("").contains("2002"));

    // 14. purge-logs rejects non-positive days
    let bad_purge = Command::new(bin_path())
        .args(["--url", &url, "purge-logs", "--days", "0", "--yes"])
        .output()
        .await?;
    assert!(!bad_purge.status.success());

    // 15. `iris-rs init .` derives crate name from current directory name
    let dot_dir = tmp.path().join("cool-kakao-bot");
    std::fs::create_dir_all(&dot_dir)?;
    let dot_out = Command::new(bin_path())
        .current_dir(&dot_dir)
        .args([
            "init",
            ".",
            "--template",
            "minimal",
            "--iris-rs-path",
            env!("CARGO_MANIFEST_DIR"),
        ])
        .output()
        .await?;
    assert!(dot_out.status.success());
    let dot_toml = std::fs::read_to_string(dot_dir.join("Cargo.toml"))?;
    assert!(dot_toml.contains(r#"name = "cool-kakao-bot""#));

    // 16. --quiet suppresses text stdout, --json works on llms/schema/service, and -qf=json formats parse errors as JSON
    let quiet_send = Command::new(bin_path())
        .args(["--url", &url, "--quiet", "send", "2001", "quiet-msg"])
        .output()
        .await?;
    assert!(quiet_send.status.success());
    assert!(quiet_send.stdout.is_empty());

    let llms_json = Command::new(bin_path())
        .args(["--json", "llms"])
        .output()
        .await?;
    assert!(llms_json.status.success());
    let llms_val: Value = serde_json::from_slice(&llms_json.stdout)?;
    assert!(
        llms_val["content"]
            .as_str()
            .unwrap_or("")
            .contains("iris-rs")
    );

    let schema_json = Command::new(bin_path())
        .args(["--json", "schema"])
        .output()
        .await?;
    assert!(schema_json.status.success());
    let schema_val: Value = serde_json::from_slice(&schema_json.stdout)?;
    assert!(
        schema_val["content"]
            .as_str()
            .unwrap_or("")
            .contains("db1.chat_logs")
    );

    let user_svc = Command::new(bin_path())
        .args([
            "--json",
            "service",
            "create",
            "--dry-run",
            "--user-service",
            "--no-endpoint-arg",
            "--endpoint",
            "127.0.0.1:3000",
            "--name",
            "userbot",
        ])
        .output()
        .await?;
    assert!(user_svc.status.success());
    let svc_val: Value = serde_json::from_slice(&user_svc.stdout)?;
    assert_eq!(svc_val["user_service"], true);
    let unit_text = svc_val["unit"].as_str().unwrap_or("");
    assert!(unit_text.contains("Type=simple"));
    assert!(unit_text.contains("NoNewPrivileges=true"));
    assert!(unit_text.contains("WantedBy=default.target"));
    assert!(!unit_text.contains("User="));

    let bad_parse = Command::new(bin_path())
        .args(["-qf=json", "config", "set", "bogus", "1"])
        .output()
        .await?;
    assert!(!bad_parse.status.success());
    let bad_err: Value = serde_json::from_slice(&bad_parse.stderr)?;
    assert!(bad_err["error"].is_string());

    // 17. `iris-rs setup` (status, guide, redroid --dry-run, aurora --dry-run) end-to-end
    let setup_ready = Command::new(bin_path())
        .args(["--url", &url, "--json", "setup", "status"])
        .output()
        .await?;
    assert!(
        setup_ready.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&setup_ready.stderr)
    );
    let st_val: Value = serde_json::from_slice(&setup_ready.stdout)?;
    assert_eq!(st_val["iris"]["http_reachable"], true);
    assert_eq!(st_val["iris"]["bot_id_resolved"], true);
    assert_eq!(st_val["next_step"]["step"], "ready");
    assert_eq!(st_val["next_step"]["checkpoint"], "DONE");

    let guide_arch = Command::new(bin_path())
        .args(["--json", "setup", "guide", "--os", "arch"])
        .output()
        .await?;
    assert!(guide_arch.status.success());
    let guide_arch_val: Value = serde_json::from_slice(&guide_arch.stdout)?;
    let arch_md = guide_arch_val["content"].as_str().unwrap_or("");
    assert!(arch_md.contains("linux-zen"));
    assert!(arch_md.contains("Aurora Store"));
    assert!(arch_md.contains("iris-rs iris install"));

    let guide_wsl = Command::new(bin_path())
        .args(["--json", "setup", "guide", "--os", "wsl2"])
        .output()
        .await?;
    assert!(guide_wsl.status.success());
    let guide_wsl_val: Value = serde_json::from_slice(&guide_wsl.stdout)?;
    assert!(
        guide_wsl_val["content"]
            .as_str()
            .unwrap_or("")
            .contains("CONFIG_ANDROID_BINDER_IPC=y")
    );

    let redroid_dry = Command::new(bin_path())
        .args(["--json", "setup", "redroid", "--dry-run"])
        .output()
        .await?;
    assert!(redroid_dry.status.success());
    let red_val: Value = serde_json::from_slice(&redroid_dry.stdout)?;
    assert_eq!(red_val["dry_run"], true);
    assert_eq!(red_val["image"], "redroid/redroid:14.0.0-latest");
    let red_cmd = red_val["command"].as_str().unwrap_or("");
    assert!(red_cmd.contains("127.0.0.1:5555:5555"));
    assert!(red_cmd.contains("ro.product.model=SM-T970"));
    assert!(red_cmd.contains("ro.product.brand=Samsung"));

    let aurora_dry = Command::new(bin_path())
        .args([
            "--json",
            "setup",
            "aurora",
            "--apk-url",
            "https://example.invalid/aurora.apk",
            "--launch",
            "--dry-run",
        ])
        .output()
        .await?;
    assert!(aurora_dry.status.success());
    let aur_val: Value = serde_json::from_slice(&aurora_dry.stdout)?;
    assert_eq!(aur_val["dry_run"], true);
    assert_eq!(aur_val["launch"], true);
    assert_eq!(aur_val["apk_url"], "https://example.invalid/aurora.apk");

    Ok(())
}
