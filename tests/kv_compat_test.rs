use iris_rs::{KakaoLinkConfig, KvStore, Result};
use serde_json::json;
use tempfile::NamedTempFile;

#[test]
fn test_pykv_sqlite_schema_compatibility() -> Result<()> {
    let tmp = NamedTempFile::new()?;
    let path = tmp.path();

    // Simulate an existing iris.db created by Python irispy-client's PyKV!
    {
        let conn = rusqlite::Connection::open(path)?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kv_pairs (key TEXT PRIMARY KEY, value TEXT)",
            [],
        )?;
        conn.execute(
            "INSERT INTO kv_pairs (key, value) VALUES (?1, ?2)",
            ("admin", "[1001, 2002]"),
        )?;
        conn.execute(
            "INSERT INTO kv_pairs (key, value) VALUES (?1, ?2)",
            ("ban", "[9999]"),
        )?;
        conn.execute(
            "INSERT INTO kv_pairs (key, value) VALUES (?1, ?2)",
            (
                "kakaolink_config",
                r#"{"app_key":"abc123","origin":"https://example.com"}"#,
            ),
        )?;
        conn.execute(
            "INSERT INTO kv_pairs (key, value) VALUES (?1, ?2)",
            (
                "user:1001",
                r#"{"profile":{"city":"Seoul","role":"engineer"}}"#,
            ),
        )?;
    }

    let kv = KvStore::open(path)?;
    assert_eq!(kv.admins()?, vec![1001, 2002]);
    assert!(kv.is_admin(1001)?);
    assert!(!kv.is_admin(9999)?);

    assert_eq!(kv.bans()?, vec![9999]);
    assert!(kv.is_banned(9999)?);

    assert_eq!(
        kv.kakaolink_config()?,
        Some(KakaoLinkConfig {
            app_key: "abc123".into(),
            origin: "https://example.com".into(),
        })
    );

    // Search helpers matching PyKV
    let by_val = kv.search("Seoul")?;
    assert_eq!(by_val.len(), 1);
    assert_eq!(by_val[0].key, "user:1001");

    let by_key = kv.search_key("user:")?;
    assert_eq!(by_key.len(), 1);

    let by_json = kv.search_json("profile.role", "eng")?;
    assert_eq!(by_json.len(), 1);
    assert_eq!(by_json[0].key, "user:1001");

    // Mutations
    assert!(kv.add_admin(3003)?);
    assert!(!kv.add_admin(3003)?); // idempotent
    assert!(kv.remove_admin(1001)?);
    assert_eq!(kv.admins()?, vec![2002, 3003]);

    kv.put("custom", &json!({"ok": true}))?;
    assert_eq!(
        kv.get::<serde_json::Value>("custom")?,
        Some(json!({"ok": true}))
    );
    assert!(kv.delete("custom")?);
    assert_eq!(kv.get_raw("custom")?, None);

    Ok(())
}

#[tokio::test]
async fn test_kv_like_escaping_corrupt_json_and_async_concurrency() -> Result<()> {
    let kv = KvStore::in_memory()?;
    kv.put("pct_100%", &"discount 50% off")?;
    kv.put("pctX1000", &"discount 500 off")?;
    kv.put("a_b", &"under_score")?;
    kv.put("axb", &"underXscore")?;

    // Literal `%` and `_` must NOT act as SQL LIKE wildcards.
    let by_pct_key = kv.search_key("100%")?;
    assert_eq!(by_pct_key.len(), 1);
    assert_eq!(by_pct_key[0].key, "pct_100%");

    let by_pct_val = kv.search("50%")?;
    assert_eq!(by_pct_val.len(), 1);
    assert_eq!(by_pct_val[0].key, "pct_100%");

    let by_under_key = kv.search_key("a_b")?;
    assert_eq!(by_under_key.len(), 1);
    assert_eq!(by_under_key[0].key, "a_b");

    let by_under_val = kv.search("under_score")?;
    assert_eq!(by_under_val.len(), 1);
    assert_eq!(by_under_val[0].key, "a_b");

    // Non-blocking async wrappers + concurrent atomic ID list updates (no lost updates).
    kv.put_async("async_key", &json!({"n": 7})).await?;
    assert_eq!(
        kv.get_async::<serde_json::Value>("async_key").await?,
        Some(json!({"n": 7}))
    );

    let mut handles = Vec::new();
    for id in 1..=20_i64 {
        let kv_c = kv.clone();
        handles.push(tokio::spawn(async move { kv_c.add_admin_async(id).await }));
    }
    for h in handles {
        assert!(h.await.unwrap()?);
    }
    let admins = kv.admins_async().await?;
    assert_eq!(admins.len(), 20);
    assert!(kv.is_admin_async(15).await?);

    // Corrupted JSON row in SQLite must surface as an error instead of silently Ok(None).
    let tmp = NamedTempFile::new()?;
    let path = tmp.path();
    let file_kv = KvStore::open(path)?;
    drop(file_kv);
    {
        let conn = rusqlite::Connection::open(path)?;
        conn.execute(
            "INSERT INTO kv_pairs (key, value) VALUES ('broken', '{not valid json')",
            [],
        )?;
    }
    let file_kv = KvStore::open(path)?;
    assert!(file_kv.get_raw("broken").is_err());

    // Atomic transactional update_async (20 concurrent increments -> exact 20) & NamespacedKv
    let mut inc_handles = Vec::new();
    for _ in 0..20 {
        let kv_c = kv.clone();
        inc_handles.push(tokio::spawn(async move {
            kv_c.update_async("counter", |cur: &mut i64| *cur += 1)
                .await
        }));
    }
    for h in inc_handles {
        h.await.unwrap()?;
    }
    assert_eq!(kv.get_async::<i64>("counter").await?, Some(20));

    let ns_a = kv.namespace("room:100:");
    let ns_b = kv.namespace("room:200:");
    ns_a.put_async("title", &"Alpha").await?;
    ns_b.put_async("title", &"Beta").await?;
    assert_eq!(
        ns_a.get_async::<String>("title").await?.as_deref(),
        Some("Alpha")
    );
    assert_eq!(
        ns_b.get_async::<String>("title").await?.as_deref(),
        Some("Beta")
    );
    assert_eq!(ns_a.list_keys_async().await?, vec!["title"]);

    Ok(())
}
