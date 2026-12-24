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
