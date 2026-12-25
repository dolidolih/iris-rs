# iris-rs

**[Iris](https://github.com/dolidolih/Iris)(카카오톡 안드로이드 봇 백엔드)를 위한 AI 친화적 Rust 봇 프레임워크 & Ad-hoc CLI**

`iris-rs`는 [irispy-client](https://github.com/dolidolih/irispy-client)를 현대적인 비동기 Rust 프레임워크로 발전시킨 프로젝트입니다.  
사용자가 직접 Rust 코드를 짜지 않고 **코딩 AI(Claude Code, Codex, Antigravity 등)에게 자연어로 요구사항만 전달해도 봇 개발·테스트·배포까지 끝낼 수 있도록**, Discord/웹 생태계(`serenity` / `poise` / `axum`)의 익숙한 패턴, **오프라인 테스트 하네스(`TestApp`)**, **원스톱 환경 구축 CLI(`iris-rs setup` / `iris-rs iris`)**, 그리고 **내장 AI 문서(`llms.txt` / `iris-rs llms`)**를 하나로 통합했습니다.

---

## 왜 `iris-rs`인가요?

- **처음부터 끝까지 AI에게 맡기는 구조**: `iris-rs --json setup status` 상태 머신과 `iris-rs iris`(크로스플랫폼 `iris_control` 대체) 덕분에 빈 PC에서 **Redroid → Aurora Store → 카카오톡 → Iris → 봇 서비스**까지 AI가 막힘없이 안내하고 검증합니다.
- **AI가 가장 잘 아는 Discord 스타일 API**: `Client` / `Bot`, `.prefix("!")`, 모듈형 `Router`, 서브커맨드 그룹(`Command::group`), 따옴표 인식 `Args`, 비동기 `Middleware`(`dedup` 포함), 선언적 `Check` / `Guard`, 대화형 `ctx.ask` / `ctx.ask_choice` / `ctx.confirm`, `daily_at_kst` 스케줄러, `Reply` / `MessageBuilder`("전체보기" 접기 포함)를 제공합니다.
- **Borrow-Checker 함정 제로**: 모든 핸들러가 소유권 있는 `ChatContext`(`Clone + Send + Sync + 'static`)와 단일 `iris_rs::Result<()>`를 받아 AI가 첫 시도에 컴파일되는 코드를 생성합니다.
- **안드로이드 폰 없이 `cargo test`로 검증**: 로컬 `TestApp` & `MockIrisServer`가 HTTP · WebSocket · `ctx.db()` SQL · `ctx.reply_kakaolink()` · Webhook까지 오프라인으로 시뮬레이션합니다.
- **강력한 Ad-hoc CLI (`iris-rs`)**: 봇을 띄우지 않고도 터미널/크론잡/파이프라인에서 발송(`send`), 실시간 스트리밍(`listen --exec`), 검색(`search`), SQL(`query`), KakaoLink 발송, `iris.db` 관리, systemd 배포까지 처리합니다.
- **`iris.db` 100% 호환**: `irispy-client`의 `PyKV`와 동일한 SQLite `kv_pairs` 스키마(`admin`, `ban`, `kakaolink_config`)를 사용하며, 비동기 핸들러용 `*_async` 및 원자적 `update_async` / `try_update_async`를 제공합니다.

---

## 시작 가이드 (어디서부터 시작할까요?)

> **사전 준비**: 최신 Rust 안정 버전(Edition 2024 지원, [rustup.rs](https://rustup.rs))이 필요합니다.

### 1. `iris-rs` CLI 설치

```bash
# GitHub에서 바로 설치 (로컬 클론 시에는 `cargo install --path .`)
cargo install --git https://github.com/dolidolih/iris-rs
```

---

### 경로 A — 이미 실행 중인 Iris 서버가 있는 경우 (3분 빠른 시작)

```bash
# 1) Iris 서버 연결·WebSocket·bot_id·SQLCipher 상태 진단
iris-rs --url 127.0.0.1:3000 doctor

# 2) AI 친화적 봇 프로젝트 자동 생성 (AGENTS.md, CLAUDE.md, 테스트, .env 포함)
iris-rs init my-kakao-bot --template modular --iris-url 127.0.0.1:3000
cd my-kakao-bot

# 3) 안드로이드 기기 없이 오프라인 테스트 실행
cargo test

# 4) 명령어 충돌 검사 후 실제 봇 실행
cargo run -- --validate
cargo run
```

---

### 경로 B — 빈 PC에서 처음부터 구축하는 경우 (Redroid → 카카오톡 → Iris → 봇)

Ubuntu, Arch(`linux-zen`), Debian/Fedora, Windows(WSL2) 모두 `iris-rs setup` 상태 머신으로 단계별 진행할 수 있습니다.

#### ① 현재 PC 상태 진단 & OS별 커널 `binder` + Docker 준비

```bash
# OS, 커널 binder, Docker, Redroid, ADB, 카카오톡, Iris 상태를 한 번에 진단하고 다음 단계 안내
iris-rs setup status

# 내 OS에 맞는 상세 설치 가이드 출력 (ubuntu | arch | debian | fedora | wsl2 | all)
iris-rs setup guide --os auto
```

| 환경 | 핵심 준비 사항 |
|---|---|
| **Ubuntu 22.04 / 24.04+** | `sudo apt-get install -y "linux-modules-extra-$(uname -r)" adb scrcpy`, Docker 설치 후 `iris-rs setup binder` |
| **Arch / EndeavourOS / CachyOS** | `sudo pacman -Syu --needed linux-zen linux-zen-headers docker android-tools scrcpy` → 부트로더 갱신 후 **`linux-zen`으로 재부팅** (`binderfs` 기본 내장!) |
| **Debian / Fedora / 기타 Linux** | 커널 `CONFIG_ANDROID_BINDER*` 확인 후 `iris-rs setup binder` (미지원 커널이면 Zen/Liquorix 커널 또는 `binder_linux-dkms` 설치 후 재부팅) |
| **Windows (WSL2)** | `iris-rs setup guide --os wsl2` 안내에 따라 `CONFIG_ANDROID_BINDER_IPC=y` 옵션을 켠 WSL2 커널 빌드 → `%USERPROFILE%\.wslconfig` 지정 → `wsl --shutdown` |

> 상세 명령과 트러블슈팅은 [docs/setup_guide.md](./docs/setup_guide.md) 또는 `iris-rs setup guide --os all`에서 바로 확인할 수 있습니다.

#### ② Redroid 실행 → Aurora Store로 최신 카카오톡 설치 → 로그인 & 첫 메시지

```bash
# 1) Redroid Android 14 컨테이너 실행 (SM-T970 태블릿 속성, 기본 127.0.0.1 안전 바인딩)
iris-rs setup redroid --dry-run   # 실행할 docker 명령 미리 확인
iris-rs setup redroid

# 2) ADB 연결 (첫 부팅 후 약 15초 대기) 및 공식 Aurora Store 설치·실행
iris-rs iris connect 127.0.0.1:5555
iris-rs setup aurora --launch

# 3) 화면을 열어 Aurora Store에서 최신 카카오톡 설치 → 로그인
scrcpy -s 127.0.0.1:5555
```

> **중요 (사람이 직접 해야 하는 단계)**  
> 1. `scrcpy` 화면의 **Aurora Store**(익명 로그인 가능)에서 최신 **카카오톡**을 설치하세요.  
> 2. 카카오톡에 로그인한 뒤 **아무 채팅방(예: `나와의 채팅`)에 메시지를 최소 1회 전송**하세요. (그래야 `KakaoTalk.db`가 생성되고 Iris가 `bot_id`를 파악할 수 있습니다.)

#### ③ 카카오톡 준비 확인 → Iris 설치·실행 → 봇 생성

```bash
# 1) 카카오톡 설치·DB·발송 기록 자동 확인
iris-rs iris check-kakao

# 2) 최신 Iris.apk 다운로드(MD5 자동 검증) & Redroid에 설치·실행 (iris_control 대체)
iris-rs iris install
iris-rs iris start

# 3) Iris HTTP / WebSocket / bot_id_resolved 최종 확인
iris-rs --url 127.0.0.1:3000 doctor

# 4) 봇 프로젝트 생성, 테스트, 릴리즈 빌드 및 백그라운드 서비스 등록
iris-rs init my-kakao-bot --template modular --iris-url 127.0.0.1:3000
cd my-kakao-bot && cargo test && cargo build --release
iris-rs service create --user-service --enable \
  --name my-kakao-bot --endpoint 127.0.0.1:3000 \
  --binary "$PWD/target/release/my-kakao-bot" \
  --env-file "$PWD/.env" --working-dir "$PWD"
```

---

## AI 에이전트에게 그대로 시키는 법 (복사·붙여넣기 예시)

- **환경 구축부터 맡길 때**:
  > "`iris-rs --json setup status`를 실행해서 내 PC 상태를 확인하고, `next_step`에 따라 Redroid → Aurora Store → 카카오톡 → Iris까지 순서대로 세팅해줘. 재부팅이나 카카오톡 로그인·첫 메시지처럼 내가 직접 해야 하는 단계(`REBOOT` / `HUMAN`)가 나오면 멈추고 알려줘."
- **봇 기능 개발을 맡길 때** (`iris-rs init`으로 만든 프로젝트 폴더에서):
  > "`AGENTS.md`와 `iris-rs llms`를 참고해서 `!출석`, `!할일 add/list/done`, 매일 오전 9시 KST 브리핑 기능을 추가해줘. 모든 기능은 `TestApp` 오프라인 테스트를 작성해서 `cargo test`와 `cargo clippy --all-targets -- -D warnings` 통과까지 확인해줘."

---

## Rust SDK 빠른 시작

라이브러리로만 사용할 때는 `default-features = false`로 CLI(`clap`) 의존성을 제외하면 빌드가 훨씬 가벼워집니다.

```toml
[package]
name = "my-bot"
version = "0.1.0"
edition = "2024"

[dependencies]
iris-rs = { git = "https://github.com/dolidolih/iris-rs", default-features = false, features = ["kakaolink"] }
tokio = { version = "1", features = ["full"] }
serde_json = "1"
```

| Cargo Feature | 기본값 | 포함 기능 |
|---|---|---|
| `cli` | **ON** | `iris-rs` CLI 바이너리 (`clap`, `tokio/process`) |
| `kakaolink` | **ON** | `IrisLink`, `KakaoLink`, `Bot::with_kakaolink*`, `ctx.reply_kakaolink`, `iris-rs kakaolink` |
| `image` | OFF | 픽셀 디코딩 (`ChatImage::decode_all()`, `Avatar::decode()` — 단순 이미지 송수신에는 불필요) |

### 기본 봇 예제

```rust
use std::time::Duration;
use iris_rs::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let bot = Client::from_env()?                  // IRIS_URL / .env 자동 로드
        .prefix("!")
        .reply_on_invalid_input(true)              // 인자 누락/형식 오류 자동 답장
        .middleware(Middleware::logger())
        .middleware(Middleware::dedup(Duration::from_secs(60)))
        .check(Check::is_not_banned())
        .on_command("안녕", |ctx| async move {
            ctx.reply(format!("안녕하세요, {}님!", ctx.sender_name())).await?;
            Ok(())
        })
        .command(
            Command::group("할일")
                .alias("todo")
                .desc("방별 할 일 관리")
                .subcommand(
                    Command::new("추가", |ctx| async move {
                        let item = ctx.require_param()?;
                        let todos = ctx
                            .room_kv()
                            .update_async("todos", |todos: &mut Vec<String>| {
                                todos.push(item.to_string());
                            })
                            .await?;
                        ctx.reply(format!("추가됨 (#{}): {item}", todos.len()))
                            .await?;
                        Ok(())
                    })
                    .usage("추가 <내용>")
                    .check(Check::has_param()),
                )
                .subcommand(Command::new("목록", |ctx| async move {
                    let todos: Vec<String> = ctx.room_kv().get_or_default_async("todos").await?;
                    let body = if todos.is_empty() {
                        "등록된 할 일이 없습니다.".into()
                    } else {
                        todos
                            .iter()
                            .enumerate()
                            .map(|(i, t)| format!("{}. {t}", i + 1))
                            .collect::<Vec<_>>()
                            .join("\n")
                    };
                    ctx.reply(body).await?;
                    Ok(())
                })),
        )
        .daily_at_kst("morning", 9, 0, |app| async move {
            app.send_text(123456789, "좋은 아침입니다!").await?;
            Ok(())
        })
        .with_help_aliases(["help", "도움말"]);

    bot.validate()?;
    bot.run().await
}
```

### 대화형 질문 (`ctx.ask` / `ctx.ask_choice` / `ctx.confirm`)

```rust
use std::time::Duration;
use iris_rs::prelude::*;

async fn quiz(ctx: ChatContext) -> Result<()> {
    if let Some(ans) = ctx.ask("한국의 수도는? (15초)", Duration::from_secs(15)).await? {
        if ans.text().trim() == "서울" {
            ctx.reply("정답입니다!").await?;
        } else {
            ctx.reply("틀렸습니다!").await?;
        }
    } else {
        ctx.reply("시간 초과!").await?;
    }
    Ok(())
}
```

### 오프라인 유닛 테스트 (`TestApp`, 안드로이드 기기 불필요)

```rust
#[tokio::test]
async fn test_bot() -> iris_rs::Result<()> {
    use iris_rs::testing::{TestApp, TestMessage};

    let bot = build_bot("127.0.0.1:3000")?;
    bot.validate()?;

    let app = TestApp::new(bot).await?;
    let replies = app.send_message("!안녕").await?;
    assert_eq!(replies.texts(), vec!["안녕하세요, Alice님!"]);

    app.add_admin(99)?;
    let replies = app
        .send(TestMessage::new("!admin-cmd").from(99, "Admin"))
        .await?;
    assert!(!replies.is_empty());
    assert!(app.take_errors().is_empty());
    Ok(())
}
```

---

## Ad-hoc CLI (`iris-rs`) 주요 명령어

모든 명령은 `--url` (`IRIS_URL` / `.env`), `--db` (`IRIS_DB`), `-q/--quiet`, `--json` / `--format text|json|jsonl|compact`를 지원하며, JSON 모드에서는 에러도 stderr에 `{"error":"..."}` 형태로 출력합니다.

```bash
# 0. 환경 구축 & Iris 생명주기 제어 (Ubuntu / Arch linux-zen / Linux / WSL2)
iris-rs --json setup status
iris-rs setup guide --os arch
iris-rs setup redroid --dry-run
iris-rs setup aurora --launch
iris-rs iris connect 127.0.0.1:5555
iris-rs iris check-kakao
iris-rs iris install && iris-rs iris start   # stop / restart / status / start --foreground

# 1. Iris 서버 헬스체크 (config, bot_id_resolved, WS, SQLCipher 동시 점검)
iris-rs doctor

# 2. 채팅방 목록·검색·멤버·메타·오픈링크 조회
iris-rs rooms --limit 20
iris-rs --json rooms --search "개발"
iris-rs --format jsonl rooms --members 123456789

# 3. 메시지·이미지·미디어 발송 (방 ID 또는 --room-name, stdin 파이프 지원)
iris-rs send 123456789 "배포가 완료되었습니다."
echo "빌드 성공!" | iris-rs send --room-name "개발팀" --image report.png

# 4. 실시간 이벤트 스트리밍 (JSONL 파이프 & 비동기 쉘 훅 --exec)
iris-rs listen --room "개발팀"
iris-rs listen --room-id 123456789 --format jsonl --origin MSG | jq -r '"\(.sender): \(.msg)"'
iris-rs listen --match '^!ping$' --exec 'iris-rs send "$IRIS_ROOM_ID" "pong!"'

# 5. 히스토리 · 메시지 상세/삭제복구 · SQLCipher 전문검색 · Raw SQL
iris-rs history 123456789 --limit 30 --from 1700000000
iris-rs msg 3932471491267289089 --deleted
iris-rs search "회의록" --room 123456789 --from 1700000000
iris-rs query "SELECT id, user_id, v, message FROM db1.chat_logs WHERE chat_id = ? ORDER BY _id DESC LIMIT 5" 123456789

# 6. KakaoLink 설정 및 발송
iris-rs kakaolink config YOUR_APP_KEY https://example.com
iris-rs kakaolink send "내 채팅방" 12345 --args '{"TITLE":"알림"}' --from chatrooms --room-type open-multi

# 7. iris.db 관리자 / 차단 / KV 관리
iris-rs admin add 123456789
iris-rs ban add 987654321
iris-rs kv put raw_id 01234 --string
iris-rs kv list

# 8. 프로젝트 스캐폴드 · systemd 서비스 등록 · 내장 문서 출력
iris-rs init my-bot --template modular
iris-rs --json service create --dry-run --user-service --name my-bot --endpoint 127.0.0.1:3000
iris-rs llms
iris-rs schema --live --table db1.chat_logs
```

---

## 문서 & 가이드

- **[docs/guide.html](./docs/guide.html)** — 오프라인 인터랙티브 한글 사용자 가이드 (AI 프롬프트 생성기, OS별 설치 탭, 아키텍처 다이어그램, CLI 탭, 즉시 검색 내장)
- **[docs/setup_guide.md](./docs/setup_guide.md)** — Ubuntu · Arch(`linux-zen`) · Debian/Fedora · Windows(WSL2) Redroid + Aurora Store + 카카오톡 + Iris 완전 구축 플레이북 (`iris-rs setup guide`)
- **[llms.txt](./llms.txt)** — AI/LLM용 단일 파일 SDK & CLI 핵심 치트시트 (`iris-rs llms`)
- **[AGENTS.md](./AGENTS.md)** — 코딩 에이전트를 위한 저장소 구조 및 검증 규칙
- **[docs/kakao_db_schema.md](./docs/kakao_db_schema.md)** — KakaoTalk Android 26.10.1 & Iris SQLite DB 구조, ATTACH 토폴로지, 자동 복호화 규칙 (`iris-rs schema`)
- **[examples/](./examples/)** — 기본 봇, Router/서브커맨드/`ask`, 미디어/히스토리/`ctx.db()`, State/스케줄러/`EventHandler`, KakaoLink 실행 예제

## 라이선스

MIT — [dolidolih/irispy-client](https://github.com/dolidolih/irispy-client) 및 [dolidolih/Iris](https://github.com/dolidolih/Iris)를 기반으로 합니다.
