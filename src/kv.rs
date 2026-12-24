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

    /// Ensure standard `admin` and `ban` list keys exist in the store.
    pub fn ensure_defaults(&self) -> Result<()> {
        if self.get_raw("admin")?.is_none() {
            self.put("admin", &Vec::<i64>::new())?;
        }
        if self.get_raw("ban")?.is_none() {
            self.put("ban", &Vec::<i64>::new())?;
        }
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
    pub fn get_raw(&self, key: &str) -> Result<Option<Value>> {
        let conn = self.lock()?;
        let raw: Option<String> = conn
            .query_row(
                "SELECT value FROM kv_pairs WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?;
        match raw {
            Some(text) => match serde_json::from_str::<Value>(&text) {
                Ok(v) => Ok(Some(v)),
                Err(_) => Ok(None),
            },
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
    pub fn search(&self, query: &str) -> Result<Vec<KvEntry>> {
        let conn = self.lock()?;
        let pattern = format!("%{query}%");
        let mut stmt = conn.prepare("SELECT key, value FROM kv_pairs WHERE value LIKE ?1")?;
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
    pub fn search_key(&self, query: &str) -> Result<Vec<KvEntry>> {
        let conn = self.lock()?;
        let pattern = format!("%{query}%");
        let mut stmt = conn.prepare("SELECT key, value FROM kv_pairs WHERE key LIKE ?1")?;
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

    fn get_id_list(&self, key: &str) -> Result<Vec<i64>> {
        let Some(Value::Array(items)) = self.get_raw(key)? else {
            return Ok(Vec::new());
        };
        Ok(items.iter().filter_map(json_as_i64).collect())
    }

    fn add_to_id_list(&self, key: &str, user_id: i64) -> Result<bool> {
        let mut list = self.get_id_list(key)?;
        if list.contains(&user_id) {
            return Ok(false);
        }
        list.push(user_id);
        self.put(key, &list)?;
        Ok(true)
    }

    fn remove_from_id_list(&self, key: &str, user_id: i64) -> Result<bool> {
        let mut list = self.get_id_list(key)?;
        let before = list.len();
        list.retain(|&id| id != user_id);
        if list.len() == before {
            return Ok(false);
        }
        self.put(key, &list)?;
        Ok(true)
    }
}
