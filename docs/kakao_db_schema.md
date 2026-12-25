# KakaoTalk Android (26.10.1) & Iris DB Schema Reference for AI Agents

This document summarizes the verified SQLite database layout exposed through Iris's `POST /query` endpoint (and companion Iris v0.36+ HTTP endpoints), verified against KakaoTalk Android `26.10.1` via live `PRAGMA` introspection on Iris v0.36.

---

## 1. Iris SQLite `ATTACH` Topology

When you call `POST /query` (`api.query(sql, bind)` or `iris-rs query`), Iris executes SQL on an in-memory SQLite connection with three attached databases:

| Schema | Android DB File | Key Tables | Notes |
|---|---|---|---|
| `main` | `:memory:` | *(empty)* | **Trap:** `SELECT * FROM sqlite_master` returns empty! Always qualify `db1.sqlite_master`, `db2.sqlite_master`, or `db3.sqlite_master`. |
| `db1` | `KakaoTalk.db` | `chat_logs`, `chat_rooms`, `chat_threads`, `chat_sending_logs`, `warehouse_info`, `inactive_chat_room_info`, `public_key_info`, `secret_key_info` | Unqualified queries like `FROM chat_logs` resolve to `db1`, but `db1.chat_logs` is recommended for joins. |
| `db2` | `KakaoTalk2.db` | `open_link`, `open_profile`, `open_chat_member`, `chat_log_meta`, `chat_log_bookmarks`, `tch_chat_log_meta`, `openchat_bot_command`, `recommended_friends`, `talk_board_notices`, `url_log`, `recent_sent_file`, `file_path`, `call_log`, `geo_location_log`, `inapp_browser_url`, `favorite_emoticons`, `recently_emoticons`, `recently_reactions`, `sent_emoticons`, `music_history`, `music_playlist`, `s2_events` | Always qualify with `db2.` (e.g. `db2.open_chat_member`). |
| `db3` | `multi_profile_database.db` | `multi_profiles`, `multi_profile_designated`, `ddays` | Multi-profile assignments. |

### SQLCipher Encrypted Databases (NOT Attached to `/query`)

Since KakaoTalk **26.7.2+ / 26.10.1**, KakaoTalk moved friend profiles and full-text search indexes into AES-256-CBC SQLCipher databases. **Do NOT query `db2.friends` on KakaoTalk 26.10+** — the table no longer exists!

| Encrypted DB | Contents | Iris HTTP Endpoint / SDK Method |
|---|---|---|
| `crypto_user_database` | Friends & channel profiles (`user`, `talk_channel`) | `GET /user/{id}`, `GET /user/name/{id}` → `ctx.api().get_user(id)`, `ctx.sender.name().await` |
| `crypto_database` | Message full-text search (`chat_log_search.searchable_text`) | `POST /search` → `ctx.api().search(&SearchRequest::new(...))` |

---

## 2. CRITICAL: Iris `/query` Auto-Decryption Rules

Iris's `KakaoDB.decryptRow()` inspects the **selected columns** of each returned row to decide what to decrypt. If you omit the required metadata columns, you will receive encrypted Base64 ciphertext instead of plaintext!

1. **Querying `db1.chat_logs` (`message`, `attachment`)**:
   - You **MUST** include both `v` (contains `enc`) and `user_id` (decryption salt seed) in `SELECT`.
   - Bad: `SELECT id, message FROM db1.chat_logs WHERE chat_id = ?` → encrypted!
   - Good: `SELECT id, user_id, message, attachment, v FROM db1.chat_logs WHERE chat_id = ?` → auto-decrypted!
   - Note: `supplement` is NOT auto-decrypted by `/query` (use `GET /chat/{id}` or `POST /decrypt` with `v.enc` and `user_id`).
2. **Querying `db2.open_chat_member` / `db2.recommended_friends` (or legacy `db2.friends`)**:
   - You **MUST** include `enc` in `SELECT` alongside `nickname`, `name`, `nick_name`, `profile_image_url`, `full_profile_image_url`, `original_profile_image_url`, `status_message`, `contact_name`, or `board_v`.
   - Bad: `SELECT user_id, nickname FROM db2.open_chat_member WHERE link_id = ?` → encrypted!
   - Good: `SELECT user_id, nickname, profile_image_url, enc FROM db2.open_chat_member WHERE link_id = ?` → auto-decrypted (uses `bot_id` as seed)!
3. **Plaintext tables**: `db2.open_link`, `db2.open_profile`, `db2.chat_log_meta`, `db1.chat_threads`, and `db1.chat_rooms` metadata (`type`, `active_member_ids`, `private_meta`, `link_id`) do not require `enc`.
4. **Prefer `ctx.db()` (`iris_rs::db::KakaoDb`)**: Built-in typed helpers automatically include the right decryption columns and parse rows into Rust structs.

---

## 3. Core Tables & Columns (Verified on KakaoTalk 26.10.1)

### `db1.chat_logs` (Messages, Replies, Threads, Deletion Markers)

| Column | Type | Meaning / Hint |
|---|---|---|
| `_id` | `INTEGER PK` | Device-local auto-increment physical insertion order. Good for `ORDER BY _id DESC` / relative offset. |
| `id` | `INTEGER` | **64-bit KakaoTalk snowflake `log_id`**. **Always use `id` (NOT `_id`) for joins**, `src_logId`, `/chat/{id}`, `/reactions/{id}`, `prev_id`. |
| `type` | `INTEGER` | Message type code. OpenChat sets bit `16384` (`0x4000`). Base type = `type & ~16384`. |
| `chat_id` | `INTEGER` | Foreign key → `db1.chat_rooms.id`. |
| `thread_id` | `INTEGER?` | Thread root snowflake `id` (nullable; non-null for thread messages). |
| `scope` | `INTEGER?` | Message visibility scope (`1` = normal). |
| `user_id` | `INTEGER` | Sender user ID (also decryption seed for `message`/`attachment`). |
| `message` | `TEXT` | Message body (encrypted when `v.enc != 0`). |
| `attachment` | `TEXT` | JSON string (reply `src_logId`, photo `url`/`imageUrls`, file `name`/`size`/`url`, long-msg `path`). Encrypted when `v.enc != 0`. |
| `created_at` | `INTEGER` | Unix **epoch seconds** (`i64`). |
| `deleted_at` | `INTEGER` | `0` if active; `> 0` on deletion marker rows (`v.origin` is `SYNCDLMSG` or `SYNCMODMSG`). |
| `client_message_id` | `INTEGER` | Client-generated correlation ID. |
| `prev_id` | `INTEGER` | Previous message's snowflake `id` in the same room. |
| `referer` | `INTEGER` | Origin/referer code. |
| `supplement` | `TEXT?` | Extra JSON (may hold `threadId`, etc.). |
| `v` | `TEXT` | JSON: `{"origin":"MSG|WRITE|POST|NEWMEM|DELMEM|FEED|SYNCDLMSG|SYNCMODMSG|SYNCREWR|...", "enc":31, "isMine":true, ...}`. |

### `db1.chat_rooms` (Chat Rooms)

| Column | Type | Meaning / Hint |
|---|---|---|
| `_id` | `INTEGER PK` | Local rowid. |
| `id` | `INTEGER` | Room ID (`chat_id`). |
| `type` | `TEXT` | `"DirectChat"` (1:1), `"MultiChat"` (group), `"OM"` (OpenChat group), `"OD"` (OpenChat 1:1), `"PlusChat"` (channel), `"MemoChat"` (self). |
| `members` | `TEXT` | Raw member JSON. |
| `active_member_ids` | `TEXT` | JSON array of active non-self member user IDs, e.g. `"[100001,100002]"`. |
| `active_members_count` | `INTEGER` | Total member count **including the bot account itself**. |
| `last_log_id` | `INTEGER` | Latest message snowflake `id`. |
| `last_message` | `TEXT` | Preview of latest message (may be encrypted). |
| `last_updated_at` | `INTEGER` | Unix epoch seconds of latest activity. |
| `unread_count` | `INTEGER` | Unread message count. |
| `watermarks` | `TEXT` | JSON map of read watermarks per user. |
| `meta` | `TEXT?` | JSON array of room meta objects (e.g. room title/notice/background). |
| `private_meta` | `TEXT?` | JSON object; custom room display name is in `private_meta.name`. |
| `link_id` | `INTEGER?` | Foreign key → `db2.open_link.id` (null or `-1` for non-OpenChat rooms). |
| `last_chat_log_type` | `INTEGER` | Type of the last message. |
| `blinded_member_ids` | `TEXT?` | OpenChat blinded/muted member IDs. |
| `mute_until_at` | `INTEGER?` | Mute expiration timestamp. |
| `last_joined_log_id` | `INTEGER?` | Snowflake ID when this account joined. |
| `moim_meta`, `invite_info`, `v`, `ext` | `TEXT?` | Moim/board metadata and room extensions. |

### `db1.chat_threads` (Message Threads)

| Column | Type | Meaning / Hint |
|---|---|---|
| `chat_id`, `thread_id` | `INTEGER PK` | Composite primary key (`thread_id` = root message snowflake `id`). |
| `last_chat_log_id` | `INTEGER` | Latest reply snowflake `id` in the thread. |
| `last_read_log_id` | `INTEGER` | Last read reply snowflake `id`. |
| `last_display_log_id` | `INTEGER` | Last displayed reply snowflake `id`. |
| `mentioned_chat_log_id` | `INTEGER?` | Latest mention inside thread. |
| `new_chat_log_id` | `INTEGER?` | First unread reply inside thread. |
| `has_mention`, `has_new`, `is_participating`, `alarm_enabled` | `INTEGER` | Boolean flags (`0` / `1`). |
| `count` | `INTEGER` | Total reply count in thread. |
| `v` | `TEXT?` | Extra JSON metadata. |

### `db2.open_link` (OpenChat Link Metadata)

| Column | Type | Meaning / Hint |
|---|---|---|
| `id` | `INTEGER PK` | `link_id` (joins `db1.chat_rooms.link_id`). |
| `user_id` | `INTEGER` | Creator user ID. |
| `token` | `INTEGER` | Link token. |
| `name` | `TEXT` | OpenChat room title (plaintext). |
| `url` | `TEXT` | `https://open.kakao.com/o/...` invite URL. |
| `image_url`, `icon_url` | `TEXT` | Cover / icon URLs. |
| `type` | `INTEGER` | Link type (`1` = 1:1, `2` = group). |
| `member_limit`, `direct_chat_limit` | `INTEGER` | Capacity limits. |
| `active`, `expired`, `searchable`, `push_alert` | `INTEGER` | Status flags (`0`/`1`). |
| `created_at` | `INTEGER` | Unix epoch seconds. |
| `description` | `TEXT?` | Room description & hashtags. |

### `db2.open_profile` (Bot's Own OpenChat Profiles)

`link_id` (PK), `user_id`, `profile_type`, `link_member_type` (`1=HOST, 2=NORMAL, 4=MANAGER, 8=BOT`), `nickname`, `profile_image_url`, `f_profile_image_url`, `o_profile_image_url`, `token`, `profile_link_id`, `privilege`, `v`.

### `db2.open_chat_member` (OpenChat Participants)

| Column | Type | Meaning / Hint |
|---|---|---|
| `_id` | `INTEGER PK` | Local rowid. |
| `link_id` | `INTEGER` | Joins `db2.open_link.id` and `db1.chat_rooms.link_id`. |
| `user_id` | `INTEGER` | OpenChat link-member ID (typically 19 digits, `>= 10_000_000_000`). |
| `link_member_type` | `INTEGER` | `1`=`HOST`, `2`=`NORMAL`, `4`=`MANAGER`, `8`=`BOT`. |
| `nickname` | `TEXT` | **Encrypted when `enc != 0`** — include `enc` in SELECT! |
| `profile_image_url`, `full_profile_image_url`, `original_profile_image_url` | `TEXT` | **Encrypted when `enc != 0`** — include `enc` in SELECT! |
| `involved_chat_id` | `INTEGER` | Associated `chat_id`. |
| `privilege` | `INTEGER` | Permission bitmask. |
| `report` | `INTEGER` | Report flag. |
| `enc` | `INTEGER` | Encryption flag (`0` = plaintext, `31` = encrypted). **Always SELECT this!** |
| `pf_id` | `INTEGER?` | Profile ID. |

### `db2.chat_log_meta` (Reactions & Per-Message Metadata)

| Column | Type | Meaning / Hint |
|---|---|---|
| `chat_id`, `log_id`, `type` | `INTEGER PK` | Composite PK. `log_id` joins `db1.chat_logs.id` (snowflake). **`type = 2` = emoji reactions**. |
| `link_id` | `INTEGER` | OpenChat link ID (or `0`). |
| `content` | `TEXT` | For `type = 2`: `{"rx":[{"k":3,"o":"1200509_021","c":4,"a":{"ko":"👍"}}]}`. |
| `extra` | `TEXT?` | Optional extra JSON. |
| `revision`, `extra_revision`, `extra_state` | `INTEGER` | Version counters. |

---

## 4. Entity Relationship Map

```mermaid
erDiagram
    db1_chat_rooms ||--o{ db1_chat_logs : "chat_id = id"
    db1_chat_rooms ||--o{ db1_chat_threads : "chat_id = id"
    db1_chat_rooms ||--o{ db2_chat_log_meta : "chat_id = id"
    db1_chat_rooms ||--o{ db1_warehouse_info : "chat_id = id"
    db1_chat_logs ||--o{ db2_chat_log_meta : "log_id = id (snowflake)"
    db2_open_link ||--o{ db1_chat_rooms : "link_id = id"
    db2_open_link ||--o{ db2_open_profile : "link_id = id"
    db2_open_link ||--o{ db2_open_chat_member : "link_id = id"
```

---

## 5. Message Type Codes & `v.origin` Cheatsheet

Strip OpenChat bit before switching: `base_type = type & ~16384` (or `ctx.message.base_type()`).

| `base_type` | `type_name` | Meaning | `attachment` Highlights |
|---|---|---|---|
| `1` | `text` | Plain text | Long messages (`>= 3900` chars) have `path` → `https://dn-m.talk.kakao.com/{path}` |
| `2` | `photo` | Single photo | `url`, `w`, `h`, `mt`, `s` |
| `3` | `video` | Video | `url`, duration/size |
| `5` | `audio` | Audio / Voice | `url` |
| `6` | `file` | File attachment | `name`, `size`, `url`, `expire` |
| `7` | `contact` | Contact / card | contact metadata |
| `11` | `photo_animation` | Animated photo | animation image metadata |
| `12` | `contact` | Contact / Shared profile | contact JSON |
| `16` | `long_app` | Long app message | app payload |
| `18` | `gif` *(or file)* | GIF / KakaoTalk 26.10+ file quirk | `url` — **Quirk on KakaoTalk 26.10+**: regular file uploads may arrive with `base_type == 18` carrying `name`/`size` instead of `base_type == 6`. Use `ctx.message.is_file_attachment()` to detect both `6` and file-shaped `18`. |
| `20` | `emoticon` | Emoticon | emoticon pack/sound metadata |
| `23` | `talk_memo` | Talk memo / note | memo payload |
| `25` | `app` | App message | app payload |
| `26` | `app_feed` | Reply (`app_feed`) | `src_logId` (snowflake), `src_userId`, `src_message`, `src_type` |
| `27` | `list` | Multi-photo list | `imageUrls: [...]` |
| `61` | `in_link` | In-app link | link payload |
| `71` | `feed` | Feed / KakaoLink | `C.THL[].TH.THU` thumbnails |
| `72` | `feed_share` | Shared feed | feed share payload |
| `93` | `current_user` | Current user action | self-generated event payload |

Common `v.origin` values:
- `MSG` — normal incoming message
- `WRITE` — bot's own outgoing text message
- `POST` — bot's own outgoing media/file share intent
- `MCHATLOGS` / `SYNCMSG` — historical sync / multi-device catch-up message logs
- `NEWMEM` / `DELMEM` — member joined / left
- `FEED` — system feed (kick, notice, chatroom rename, etc.)
- `SYNCDLMSG` / `SYNCMODMSG` — deletion marker (`deleted_at > 0`; original row still remains in `db1.chat_logs`! Use `GET /chat/{id}/deleted` to recover)
- `SYNCREWR` — OpenChat blind/hide cover (not a deletion)

---

## 6. Copy-Pasteable SQL Recipes (Ready for `POST /query`)

### Recent decrypted messages in a room
```sql
SELECT _id, id, type, chat_id, user_id, message, attachment, created_at, prev_id, thread_id, v
FROM db1.chat_logs
WHERE chat_id = ? AND deleted_at = 0
ORDER BY _id DESC
LIMIT ?
```

### Room activity leaderboard (since epoch timestamp, excluding system/feed events)
```sql
SELECT user_id, COUNT(*) AS msg_count, MAX(created_at) AS last_at
FROM db1.chat_logs
WHERE chat_id = ?
  AND deleted_at = 0
  AND created_at >= ?
  AND CASE WHEN json_valid(v) THEN json_extract(v, '$.origin') ELSE NULL END IN ('MSG', 'WRITE', 'POST')
GROUP BY user_id
ORDER BY msg_count DESC
LIMIT ?
```

### OpenChat members with auto-decrypted nicknames & avatars
```sql
SELECT user_id, nickname, profile_image_url, original_profile_image_url, link_member_type, privilege, enc
FROM db2.open_chat_member
WHERE link_id = ?
ORDER BY _id DESC
LIMIT ?
```

### Active threads in a room
```sql
SELECT chat_id, thread_id, last_chat_log_id, count, has_mention, has_new, is_participating, alarm_enabled
FROM db1.chat_threads
WHERE chat_id = ?
ORDER BY last_chat_log_id DESC
LIMIT ?
```

### Reactions on a message (join on snowflake `chat_logs.id`)
```sql
SELECT chat_id, log_id, type, content, revision
FROM db2.chat_log_meta
WHERE chat_id = ? AND log_id = ?
```

### Inspect actual live tables on any KakaoTalk build
```sql
PRAGMA database_list;
SELECT name FROM db1.sqlite_master WHERE type = 'table' ORDER BY name;
SELECT name FROM db2.sqlite_master WHERE type = 'table' ORDER BY name;
PRAGMA db1.table_info(chat_logs);
```
