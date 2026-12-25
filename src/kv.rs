//! SQLite-backed key-value store compatible with `irispy-client`'s `PyKV` (`iris.db`).
//!
//! Uses the exact same table (`kv_pairs (key TEXT PRIMARY KEY, value TEXT)` storing JSON)
//! and reserved keys (`admin`, `ban`, `kakaolink_config`), so existing `iris.db` files
//! migrate seamlessly between Python and Rust.

use std::path::Path;
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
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
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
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

    /// Create a key-prefixed [`NamespacedKv`] view over this store (e.g. `kv.namespace("todo:")`).
    pub fn namespace(&self, prefix: impl Into<String>) -> NamespacedKv {
        NamespacedKv {
            store: self.clone(),
            prefix: prefix.into(),
        }
    }

    /// Retrieve and deserialize a JSON value by key. Returns `Ok(None)` if absent.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let Some(val) = self.get_raw(key)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_value(val)?))
    }

    /// Retrieve and deserialize a JSON value by key, returning `T::default()` if absent.
    pub fn get_or_default<T: DeserializeOwned + Default>(&self, key: &str) -> Result<T> {
        Ok(self.get(key)?.unwrap_or_default())
    }

    /// Atomically read-modify-write a JSON value under `key` inside a `BEGIN IMMEDIATE` transaction.
    ///
    /// Starts from `T::default()` if `key` is absent, applies `f`, persists the result, and
    /// returns the updated value. Automatically rolls back if any step or commit fails.
    pub fn update<T, F>(&self, key: &str, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Default,
        F: FnOnce(&mut T),
    {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut value: T = match Self::get_raw_with_conn(&tx, key)? {
            Some(raw) => serde_json::from_value(raw)?,
            None => T::default(),
        };
        f(&mut value);
        let json_str = serde_json::to_string(&value)?;
        tx.execute(
            "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
            params![key, json_str],
        )?;
        tx.commit()?;
        Ok(value)
    }

    /// Fallible atomic read-modify-write under `key` inside a `BEGIN IMMEDIATE` transaction.
    ///
    /// If `f` returns `Err(...)`, the transaction is automatically rolled back and nothing is
    /// written to SQLite.
    pub fn try_update<T, R, F>(&self, key: &str, f: F) -> Result<R>
    where
        T: Serialize + DeserializeOwned + Default,
        F: FnOnce(&mut T) -> Result<R>,
    {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut value: T = match Self::get_raw_with_conn(&tx, key)? {
            Some(raw) => serde_json::from_value(raw)?,
            None => T::default(),
        };
        let out = f(&mut value)?;
        let json_str = serde_json::to_string(&value)?;
        tx.execute(
            "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
            params![key, json_str],
        )?;
        tx.commit()?;
        Ok(out)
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

    /// Async non-blocking variant of [`KvStore::get_or_default`].
    pub async fn get_or_default_async<T>(&self, key: impl Into<String>) -> Result<T>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        let key = key.into();
        self.run_blocking(move |kv| kv.get_or_default(&key)).await
    }

    /// Async non-blocking variant of [`KvStore::update`].
    pub async fn update_async<T, F>(&self, key: impl Into<String>, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Default + Send + 'static,
        F: FnOnce(&mut T) + Send + 'static,
    {
        let key = key.into();
        self.run_blocking(move |kv| kv.update(&key, f)).await
    }

    /// Async non-blocking variant of [`KvStore::try_update`].
    pub async fn try_update_async<T, R, F>(&self, key: impl Into<String>, f: F) -> Result<R>
    where
        T: Serialize + DeserializeOwned + Default + Send + 'static,
        R: Send + 'static,
        F: FnOnce(&mut T) -> Result<R> + Send + 'static,
    {
        let key = key.into();
        self.run_blocking(move |kv| kv.try_update(&key, f)).await
    }

    /// Async non-blocking variant of [`KvStore::get_raw`].
    pub async fn get_raw_async(&self, key: impl Into<String>) -> Result<Option<Value>> {
        let key = key.into();
        self.run_blocking(move |kv| kv.get_raw(&key)).await
    }

    /// Async non-blocking variant of [`KvStore::ensure_defaults`].
    pub async fn ensure_defaults_async(&self) -> Result<()> {
        self.run_blocking(|kv| kv.ensure_defaults()).await
    }

    /// Async non-blocking variant of [`KvStore::kakaolink_config`].
    pub async fn kakaolink_config_async(&self) -> Result<Option<KakaoLinkConfig>> {
        self.run_blocking(|kv| kv.kakaolink_config()).await
    }

    /// Async non-blocking variant of [`KvStore::set_kakaolink_config`].
    pub async fn set_kakaolink_config_async(
        &self,
        app_key: impl Into<String>,
        origin: impl Into<String>,
    ) -> Result<()> {
        let app_key = app_key.into();
        let origin = origin.into();
        self.run_blocking(move |kv| kv.set_kakaolink_config(app_key, origin))
            .await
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

    /// Async non-blocking variant of [`KvStore::list_keys`].
    pub async fn list_keys_async(&self) -> Result<Vec<String>> {
        self.run_blocking(|kv| kv.list_keys()).await
    }

    /// Async non-blocking variant of [`KvStore::search`].
    pub async fn search_async(&self, query: impl Into<String>) -> Result<Vec<KvEntry>> {
        let query = query.into();
        self.run_blocking(move |kv| kv.search(&query)).await
    }

    /// Async non-blocking variant of [`KvStore::search_key`].
    pub async fn search_key_async(&self, query: impl Into<String>) -> Result<Vec<KvEntry>> {
        let query = query.into();
        self.run_blocking(move |kv| kv.search_key(&query)).await
    }

    /// Async non-blocking variant of [`KvStore::search_json`].
    pub async fn search_json_async(
        &self,
        dot_path: impl Into<String>,
        query: impl Into<String>,
    ) -> Result<Vec<KvEntry>> {
        let dot_path = dot_path.into();
        let query = query.into();
        self.run_blocking(move |kv| kv.search_json(&dot_path, &query))
            .await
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
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut list = Self::get_id_list_with_conn(&tx, key)?;
        if list.contains(&user_id) {
            tx.commit()?;
            return Ok(false);
        }
        list.push(user_id);
        let json_str = serde_json::to_string(&list)?;
        tx.execute(
            "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
            params![key, json_str],
        )?;
        tx.commit()?;
        Ok(true)
    }

    fn remove_from_id_list(&self, key: &str, user_id: i64) -> Result<bool> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut list = Self::get_id_list_with_conn(&tx, key)?;
        let before = list.len();
        list.retain(|&id| id != user_id);
        if list.len() == before {
            tx.commit()?;
            return Ok(false);
        }
        let json_str = serde_json::to_string(&list)?;
        tx.execute(
            "INSERT OR REPLACE INTO kv_pairs (key, value) VALUES (?1, ?2)",
            params![key, json_str],
        )?;
        tx.commit()?;
        Ok(true)
    }

    fn list_keys_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let conn = self.lock()?;
        if prefix.is_empty() {
            return self.list_keys();
        }
        let mut keys = Vec::new();
        if let Some(upper) = next_lexicographical_prefix(prefix) {
            let mut stmt = conn.prepare(
                "SELECT key FROM kv_pairs WHERE key >= ?1 AND key < ?2 ORDER BY key ASC",
            )?;
            let rows = stmt.query_map(params![prefix, upper], |row| row.get::<_, String>(0))?;
            for k in rows {
                let full = k?;
                if let Some(stripped) = full.strip_prefix(prefix) {
                    keys.push(stripped.to_owned());
                }
            }
        } else {
            let mut stmt =
                conn.prepare("SELECT key FROM kv_pairs WHERE key >= ?1 ORDER BY key ASC")?;
            let rows = stmt.query_map(params![prefix], |row| row.get::<_, String>(0))?;
            for k in rows {
                let full = k?;
                if let Some(stripped) = full.strip_prefix(prefix) {
                    keys.push(stripped.to_owned());
                }
            }
        }
        Ok(keys)
    }

    fn list_entries_with_prefix<T: DeserializeOwned>(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, T)>> {
        let conn = self.lock()?;
        let mut entries = Vec::new();
        let pairs: Vec<(String, String)> = if prefix.is_empty() {
            let mut stmt = conn.prepare("SELECT key, value FROM kv_pairs ORDER BY key ASC")?;
            let rows = stmt.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        } else if let Some(upper) = next_lexicographical_prefix(prefix) {
            let mut stmt = conn.prepare(
                "SELECT key, value FROM kv_pairs WHERE key >= ?1 AND key < ?2 ORDER BY key ASC",
            )?;
            let rows = stmt.query_map(params![prefix, upper], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        } else {
            let mut stmt =
                conn.prepare("SELECT key, value FROM kv_pairs WHERE key >= ?1 ORDER BY key ASC")?;
            let rows = stmt.query_map(params![prefix], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for (full, raw) in pairs {
            if let Some(stripped) = full.strip_prefix(prefix) {
                let val: T = serde_json::from_str(&raw)?;
                entries.push((stripped.to_owned(), val));
            }
        }
        Ok(entries)
    }

    fn delete_keys_with_prefix(&self, prefix: &str) -> Result<usize> {
        let conn = self.lock()?;
        let affected = if prefix.is_empty() {
            conn.execute("DELETE FROM kv_pairs", [])?
        } else if let Some(upper) = next_lexicographical_prefix(prefix) {
            conn.execute(
                "DELETE FROM kv_pairs WHERE key >= ?1 AND key < ?2",
                params![prefix, upper],
            )?
        } else {
            conn.execute("DELETE FROM kv_pairs WHERE key >= ?1", params![prefix])?
        };
        Ok(affected)
    }
}

/// Key-prefixed view over a [`KvStore`] scoping all reads, writes, atomic updates, and listings
/// under a shared namespace prefix (e.g. `"room:2001:"`, `"user:1001:"`, `"todo:"`).
#[derive(Debug, Clone)]
pub struct NamespacedKv {
    store: KvStore,
    prefix: String,
}

impl NamespacedKv {
    /// Namespace prefix applied to every key.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Underlying [`KvStore`].
    pub fn store(&self) -> &KvStore {
        &self.store
    }

    /// Full prefixed key written to SQLite.
    pub fn full_key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Create a nested sub-namespace under this namespace.
    pub fn namespace(&self, sub_prefix: impl AsRef<str>) -> Self {
        Self {
            store: self.store.clone(),
            prefix: format!("{}{}", self.prefix, sub_prefix.as_ref()),
        }
    }

    /// Retrieve and deserialize a namespaced key.
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        self.store.get(&self.full_key(key))
    }

    /// Retrieve the raw [`serde_json::Value`] for a namespaced key.
    pub fn get_raw(&self, key: &str) -> Result<Option<Value>> {
        self.store.get_raw(&self.full_key(key))
    }

    /// Retrieve a namespaced key or return `T::default()` if absent.
    pub fn get_or_default<T: DeserializeOwned + Default>(&self, key: &str) -> Result<T> {
        self.store.get_or_default(&self.full_key(key))
    }

    /// Serialize and store `value` under the namespaced key.
    pub fn put<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        self.store.put(&self.full_key(key), value)
    }

    /// Delete a namespaced key. Returns `true` if a row was removed.
    pub fn delete(&self, key: &str) -> Result<bool> {
        self.store.delete(&self.full_key(key))
    }

    /// Atomically read-modify-write a namespaced key inside a `BEGIN IMMEDIATE` transaction.
    pub fn update<T, F>(&self, key: &str, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Default,
        F: FnOnce(&mut T),
    {
        self.store.update(&self.full_key(key), f)
    }

    /// Fallible atomic read-modify-write of a namespaced key (rolls back on `Err`).
    pub fn try_update<T, R, F>(&self, key: &str, f: F) -> Result<R>
    where
        T: Serialize + DeserializeOwned + Default,
        F: FnOnce(&mut T) -> Result<R>,
    {
        self.store.try_update(&self.full_key(key), f)
    }

    /// List all keys within this namespace (with the namespace prefix stripped, in sorted order).
    pub fn list_keys(&self) -> Result<Vec<String>> {
        self.store.list_keys_with_prefix(&self.prefix)
    }

    /// List and deserialize all `(key, value)` pairs within this namespace.
    pub fn entries<T: DeserializeOwned>(&self) -> Result<Vec<(String, T)>> {
        self.store.list_entries_with_prefix(&self.prefix)
    }

    /// Delete every key inside this namespace. Returns the number of rows removed.
    pub fn clear(&self) -> Result<usize> {
        self.store.delete_keys_with_prefix(&self.prefix)
    }

    /// Async non-blocking variant of [`NamespacedKv::get`].
    pub async fn get_async<T>(&self, key: &str) -> Result<Option<T>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        self.store.get_async(self.full_key(key)).await
    }

    /// Async non-blocking variant of [`NamespacedKv::get_raw`].
    pub async fn get_raw_async(&self, key: &str) -> Result<Option<Value>> {
        self.store.get_raw_async(self.full_key(key)).await
    }

    /// Async non-blocking variant of [`NamespacedKv::get_or_default`].
    pub async fn get_or_default_async<T>(&self, key: &str) -> Result<T>
    where
        T: DeserializeOwned + Default + Send + 'static,
    {
        self.store.get_or_default_async(self.full_key(key)).await
    }

    /// Async non-blocking variant of [`NamespacedKv::put`].
    pub async fn put_async<T: Serialize>(&self, key: &str, value: &T) -> Result<()> {
        self.store.put_async(self.full_key(key), value).await
    }

    /// Async non-blocking variant of [`NamespacedKv::delete`].
    pub async fn delete_async(&self, key: &str) -> Result<bool> {
        self.store.delete_async(self.full_key(key)).await
    }

    /// Async non-blocking variant of [`NamespacedKv::update`].
    pub async fn update_async<T, F>(&self, key: &str, f: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Default + Send + 'static,
        F: FnOnce(&mut T) + Send + 'static,
    {
        self.store.update_async(self.full_key(key), f).await
    }

    /// Async non-blocking variant of [`NamespacedKv::try_update`].
    pub async fn try_update_async<T, R, F>(&self, key: &str, f: F) -> Result<R>
    where
        T: Serialize + DeserializeOwned + Default + Send + 'static,
        R: Send + 'static,
        F: FnOnce(&mut T) -> Result<R> + Send + 'static,
    {
        self.store.try_update_async(self.full_key(key), f).await
    }

    /// Async non-blocking variant of [`NamespacedKv::list_keys`].
    pub async fn list_keys_async(&self) -> Result<Vec<String>> {
        let prefix = self.prefix.clone();
        self.store
            .run_blocking(move |kv| kv.list_keys_with_prefix(&prefix))
            .await
    }

    /// Async non-blocking variant of [`NamespacedKv::entries`].
    pub async fn entries_async<T>(&self) -> Result<Vec<(String, T)>>
    where
        T: DeserializeOwned + Send + 'static,
    {
        let prefix = self.prefix.clone();
        self.store
            .run_blocking(move |kv| kv.list_entries_with_prefix(&prefix))
            .await
    }

    /// Async non-blocking variant of [`NamespacedKv::clear`].
    pub async fn clear_async(&self) -> Result<usize> {
        let prefix = self.prefix.clone();
        self.store
            .run_blocking(move |kv| kv.delete_keys_with_prefix(&prefix))
            .await
    }
}

/// Compute the exclusive upper bound for a UTF-8 binary-collated prefix range scan
/// (`key >= prefix AND key < upper`), exploiting the SQLite primary key index.
fn next_lexicographical_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next_u32 = u32::from(last).saturating_add(1);
        while next_u32 <= u32::from(char::MAX) {
            if let Some(next_ch) = char::from_u32(next_u32) {
                chars.push(next_ch);
                return Some(chars.into_iter().collect());
            }
            next_u32 += 1;
        }
    }
    None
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_kv_update_defaults_async_search_and_namespaced() -> Result<()> {
        let kv = KvStore::in_memory()?;

        // get_or_default & atomic update
        assert_eq!(kv.get_or_default::<u64>("counter")?, 0);
        let v1: u64 = kv.update("counter", |n| *n += 1)?;
        assert_eq!(v1, 1);

        // Concurrent update_async must never lose updates
        let mut handles = Vec::new();
        for _ in 0..25 {
            let kv_c = kv.clone();
            handles.push(tokio::spawn(async move {
                kv_c.update_async::<u64, _>("counter", |n| *n += 1).await
            }));
        }
        for h in handles {
            h.await.unwrap()?;
        }
        assert_eq!(kv.get_or_default_async::<u64>("counter").await?, 26);

        // Async list/search helpers
        kv.put_async("item:alpha", &serde_json::json!({"tag": "rust"}))
            .await?;
        kv.put_async("item:beta", &serde_json::json!({"tag": "async"}))
            .await?;
        let keys = kv.list_keys_async().await?;
        assert!(keys.contains(&"item:alpha".to_string()));
        assert_eq!(kv.search_async("rust").await?.len(), 1);
        assert_eq!(kv.search_key_async("item:").await?.len(), 2);
        assert_eq!(kv.search_json_async("tag", "async").await?.len(), 1);

        // NamespacedKv isolation + nested namespaces + list_keys stripping
        let room_kv = kv.namespace("room:2001:");
        room_kv.put("welcome", &"hi")?;
        room_kv.update::<Vec<String>, _>("todos", |v| v.push("milk".into()))?;
        let nested = room_kv.namespace("sub:");
        nested.put_async("k", &42u32).await?;
        assert_eq!(room_kv.get::<String>("welcome")?.as_deref(), Some("hi"));
        assert_eq!(room_kv.list_keys()?, vec!["sub:k", "todos", "welcome"]);
        assert_eq!(nested.list_keys_async().await?, vec!["k"]);
        assert_eq!(nested.get_async::<u32>("k").await?, Some(42));
        assert!(nested.delete_async("k").await?);
        assert!(nested.list_keys()?.is_empty());

        Ok(())
    }
}
