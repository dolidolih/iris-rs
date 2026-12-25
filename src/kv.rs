//! SQLite-backed key-value store compatible with `irispy-client`'s `PyKV` (`iris.db`).
//!
//! Uses the exact same table (`kv_pairs (key TEXT PRIMARY KEY, value TEXT)` storing JSON)
//! and reserved keys (`admin`, `ban`, `kakaolink_config`), so existing `iris.db` files
//! migrate seamlessly between Python and Rust.

use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, params};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::api::json_as_i64;
use crate::error::{Error, Result};

/// A key-value record returned by search operations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct KvEntry {
    pub key: String,
    pub value: Value,
}

/// Stored KakaoLink credentials under the `kakaolink_config` key in `iris.db`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KakaoLinkConfig {
    pub app_key: String,
    pub origin: String,
}

/// Thread-safe, cloneable SQLite key-value store (`PyKV` Rust port).
#[derive(Debug, Clone)]
pub struct KvStore {
    conn: Arc<Mutex<Connection>>,
}

impl KvStore {
    /// Open (or create) a SQLite KV store at the given path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL").ok();
        conn.pragma_update(None, "busy_timeout", 5000).ok();
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_schema()?;
        Ok(store)
    }

    /// Open `"iris.db"` in the current working directory (matching `PyKV` default).
    pub fn open_default() -> Result<Self> {
        Self::open("iris.db")
    }

    /// Create an isolated in-memory SQLite KV store (ideal for unit tests).
    pub fn in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let store = Self {
            conn: Arc::new(Mutex::new(conn)),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<()> {
        let conn = self.lock()?;
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kv_pairs (key TEXT PRIMARY KEY, value TEXT)",
            [],
        )?;
        Ok(())
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| Error::Message("KvStore mutex poisoned".into()))
    }

    /// Ensure standard `admin` and `ban` list keys exist in the store atomically.
    pub fn ensure_defaults(&self) -> Result<()> {
        let conn = self.lock()?;
        let tx = conn.unchecked_transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO kv_pairs (key, value) VALUES ('admin', '[]')",
            [],
        )?;
        tx.execute(
            "INSERT OR IGNORE INTO kv_pairs (key, value) VALUES ('ban', '[]')",
            [],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Retrieve and deserialize a JSON value by key. Returns `Ok(None)` if absent.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let Some(val) = self.get_raw(key)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_value(val)?))
    }

    /// Retrieve the raw [`serde_json::Value`] for a key.
    ///
    /// Returns an error if the stored value is corrupted / invalid JSON rather than
    /// silently masking data corruption as `None`.
    pub fn get_raw(&self, key: &str) -> Result<Option<Value>> {
        let conn = self.lock()?;
        Self::get_raw_with_conn(&conn, key)
    }

    fn get_raw_with_conn(conn: &Connection, key: &str) -> Result<Option<Value>> {
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_pairs WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?;
        match raw {
            Some(text) => Ok(Some(serde_json::from_str::<Value>(&text)?)),
            None => Ok(None),
        }
    }

    /// Serialize `value` as JSON and upsert it under `key`.
    pub fn put<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let json_str = serde_json::to_string(value)?;
        let conn = self.lock()?;
        conn.execute(
            "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
            params![key, json_str],
        )?;
        Ok(())
    }

    /// Delete a key. Returns `true` if a row was removed.
    pub fn delete(&self, key: &str) -> Result<bool> {
        let conn = self.lock()?;
        let affected = conn.execute("DELETE FROM kv_pairs WHERE key = ?1", params![key])?;
        Ok(affected > 0)
    }

    /// List all stored keys in sorted order.
    pub fn list_keys(&self) -> Result<Vec<String>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare("SELECT key FROM kv_pairs ORDER BY key ASC")?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut keys = Vec::new();
        for k in rows {
            keys.push(k?);
        }
        Ok(keys)
    }

    /// Search entries whose JSON string value contains `query` (mirrors `PyKV.search`).
    ///
    /// Literal `%`, `_`, and `\` characters in `query` are properly escaped.
    pub fn search(&self, query: &str) -> Result<Vec<KvEntry>> {
        let conn = self.lock()?;
        let pattern = format!("%{}%", escape_like(query));
        let mut stmt =
            conn.prepare(r"SELECT key, value FROM kv_pairs WHERE value LIKE ?1 ESCAPE '\'")?;
        let rows = stmt.query_map(params![pattern], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for pair in rows {
            let (key, raw) = pair?;
            if let Ok(value) = serde_json::from_str::<Value>(&raw) {
                out.push(KvEntry { key, value });
            }
        }
        Ok(out)
    }

    /// Search entries whose key contains `query` (mirrors `PyKV.search_key`).
    ///
    /// Literal `%`, `_`, and `\` characters in `query` are properly escaped.
    pub fn search_key(&self, query: &str) -> Result<Vec<KvEntry>> {
        let conn = self.lock()?;
        let pattern = format!("%{}%", escape_like(query));
        let mut stmt =
            conn.prepare(r"SELECT key, value FROM kv_pairs WHERE key LIKE ?1 ESCAPE '\'")?;
        let rows = stmt.query_map(params![pattern], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for pair in rows {
            let (key, raw) = pair?;
            if let Ok(value) = serde_json::from_str::<Value>(&raw) {
                out.push(KvEntry { key, value });
            }
        }
        Ok(out)
    }

    /// Search JSON object entries by dot-separated nested field path (mirrors `PyKV.search_json`).
    pub fn search_json(&self, dot_path: &str, query: &str) -> Result<Vec<KvEntry>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare("SELECT key, value FROM kv_pairs")?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;

        let segments: Vec<&str> = dot_path.split('.').collect();
        let mut out = Vec::new();
        for pair in rows {
            let (key, raw) = pair?;
            let Ok(value) = serde_json::from_str::<Value>(&raw) else {
                continue;
            };
            let mut cursor = &value;
            let mut found = true;
            for seg in &segments {
                if let Some(next) = cursor.get(*seg) {
                    cursor = next;
                } else {
                    found = false;
                    break;
                }
            }
            if found && !cursor.is_null() {
                let text = match cursor {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if text.contains(query) {
                    out.push(KvEntry { key, value });
                }
            }
        }
        Ok(out)
    }

    // ── Reserved Iris Lists & Config Helpers ───────────────────────────────────

    /// List all admin user IDs stored under `"admin"`.
    pub fn admins(&self) -> Result<Vec<i64>> {
        self.get_id_list("admin")
    }

    /// Add a user ID to the `"admin"` list. Returns `true` if newly added.
    pub fn add_admin(&self, user_id: i64) -> Result<bool> {
        self.add_to_id_list("admin", user_id)
    }

    /// Remove a user ID from the `"admin"` list. Returns `true` if removed.
    pub fn remove_admin(&self, user_id: i64) -> Result<bool> {
        self.remove_from_id_list("admin", user_id)
    }

    /// Check whether `user_id` is in the `"admin"` list.
    pub fn is_admin(&self, user_id: i64) -> Result<bool> {
        Ok(self.admins()?.contains(&user_id))
    }

    /// List all banned user IDs stored under `"ban"`.
    pub fn bans(&self) -> Result<Vec<i64>> {
        self.get_id_list("ban")
    }

    /// Add a user ID to the `"ban"` list. Returns `true` if newly added.
    pub fn add_ban(&self, user_id: i64) -> Result<bool> {
        self.add_to_id_list("ban", user_id)
    }

    /// Remove a user ID from the `"ban"` list. Returns `true` if removed.
    pub fn remove_ban(&self, user_id: i64) -> Result<bool> {
        self.remove_from_id_list("ban", user_id)
    }

    /// Check whether `user_id` is in the `"ban"` list.
    pub fn is_banned(&self, user_id: i64) -> Result<bool> {
        Ok(self.bans()?.contains(&user_id))
    }

    /// Load KakaoLink credentials from `"kakaolink_config"`.
    pub fn kakaolink_config(&self) -> Result<Option<KakaoLinkConfig>> {
        self.get("kakaolink_config")
    }

    /// Store KakaoLink credentials under `"kakaolink_config"`.
    pub fn set_kakaolink_config(
        &self,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<()> {
        self.put(
            "kakaolink_config",
            &KakaoLinkConfig {
                app_key: app_key.into(),
                origin: origin.into(),
            },
        )
    }

    // ── Non-blocking Async Wrappers (Tokio `spawn_blocking`) ───────────────────

    async fn run_blocking<T, F>(&self, func: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(KvStore) -> Result<T> + Send + 'static,
    {
        let kv = self.clone();
        tokio::task::spawn_blocking(move || func(kv))
            .await
            .map_err(|e| Error::Message(format!("KvStore blocking task failed: {e}")))?
    }

    /// Async non-blocking variant of [`KvStore::get`].
    pub async fn get_async<T>(&self, key: impl Into<String>) -> Result<Option<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let key = key.into();
        self.run_blocking(move |kv| kv.get(&key)).await
    }

    /// Async non-blocking variant of [`KvStore::put`].
    pub async fn put_async<T>(&self, key: impl Into<String>, value: &T) -> Result<()>
    where
        T: Serialize,
    {
        let key = key.into();
        let json_str = serde_json::to_string(value)?;
        self.run_blocking(move |kv| {
            let conn = kv.lock()?;
            conn.execute(
                "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
                params![key, json_str],
            )?;
            Ok(())
        })
        .await
    }

    /// Async non-blocking variant of [`KvStore::delete`].
    pub async fn delete_async(&self, key: impl Into<String>) -> Result<bool> {
        let key = key.into();
        self.run_blocking(move |kv| kv.delete(&key)).await
    }

    /// Async non-blocking variant of [`KvStore::admins`].
    pub async fn admins_async(&self) -> Result<Vec<i64>> {
        self.run_blocking(|kv| kv.admins()).await
    }

    /// Async non-blocking variant of [`KvStore::is_admin`].
    pub async fn is_admin_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.is_admin(user_id)).await
    }

    /// Async non-blocking variant of [`KvStore::add_admin`].
    pub async fn add_admin_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.add_admin(user_id)).await
    }

    /// Async non-blocking variant of [`KvStore::remove_admin`].
    pub async fn remove_admin_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.remove_admin(user_id)).await
    }

    /// Async non-blocking variant of [`KvStore::bans`].
    pub async fn bans_async(&self) -> Result<Vec<i64>> {
        self.run_blocking(|kv| kv.bans()).await
    }

    /// Async non-blocking variant of [`KvStore::is_banned`].
    pub async fn is_banned_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.is_banned(user_id)).await
    }

    /// Async non-blocking variant of [`KvStore::add_ban`].
    pub async fn add_ban_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.add_ban(user_id)).await
    }

    /// Async non-blocking variant of [`KvStore::remove_ban`].
    pub async fn remove_ban_async(&self, user_id: i64) -> Result<bool> {
        self.run_blocking(move |kv| kv.remove_ban(user_id)).await
    }

    fn get_id_list(&self, key: &str) -> Result<Vec<i64>> {
        let conn = self.lock()?;
        Self::get_id_list_with_conn(&conn, key)
    }

    fn get_id_list_with_conn(conn: &Connection, key: &str) -> Result<Vec<i64>> {
        let Some(Value::Array(items)) = Self::get_raw_with_conn(conn, key)? else {
            return Ok(Vec::new());
        };
        Ok(items.iter().filter_map(json_as_i64).collect())
    }

    fn add_to_id_list(&self, key: &str, user_id: i64) -> Result<bool> {
        let conn = self.lock()?;
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let res = (|| -> Result<bool> {
            let mut list = Self::get_id_list_with_conn(&conn, key)?;
            if list.contains(&user_id) {
                return Ok(false);
            }
            list.push(user_id);
            let json_str = serde_json::to_string(&list)?;
            conn.execute(
                "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
                params![key, json_str],
            )?;
            Ok(true)
        })();
        match res {
            Ok(changed) => {
                conn.execute_batch("COMMIT")?;
                Ok(changed)
            }
            Err(err) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(err)
            }
        }
    }

    fn remove_from_id_list(&self, key: &str, user_id: i64) -> Result<bool> {
        let conn = self.lock()?;
        conn.execute_batch("BEGIN IMMEDIATE")?;
        let res = (|| -> Result<bool> {
            let mut list = Self::get_id_list_with_conn(&conn, key)?;
            let before = list.len();
            list.retain(|&id| id != user_id);
            if list.len() == before {
                return Ok(false);
            }
            let json_str = serde_json::to_string(&list)?;
            conn.execute(
                "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
                params![key, json_str],
            )?;
            Ok(true)
        })();
        match res {
            Ok(changed) => {
                conn.execute_batch("COMMIT")?;
                Ok(changed)
            }
            Err(err) => {
                let _ = conn.execute_batch("ROLLBACK");
                Err(err)
            }
        }
    }
}

fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}
