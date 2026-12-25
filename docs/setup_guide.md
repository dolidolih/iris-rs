# Iris + Redroid + KakaoTalk + `iris-rs` Complete Setup Playbook

This guide describes the end-to-end bootstrap flow from a fresh **Linux (Ubuntu, Arch, Debian, Fedora, etc.)** or **Windows (WSL2)** machine to a running **Redroid → KakaoTalk → Iris → `iris-rs` bot**.

It is designed so **AI coding agents** can inspect host state, execute safe automated steps, and pause cleanly at **`[REBOOT]`** and **`[HUMAN]`** checkpoints without getting stuck on interactive prompts.

---

## 0. AI Agent Bootstrap Loop (Start Here!)

Always drive setup through the resumable state machine instead of guessing OS commands:

```bash
iris-rs --json setup status
```

Inspect `next_step` in the JSON response:
- `checkpoint: "AUTO"` → Run the suggested command(s), then re-run `iris-rs --json setup status`.
- `checkpoint: "REBOOT"` → Present the exact kernel/WSL commands to the user, explain that a reboot (or `wsl --shutdown`) is required, and pause until the user confirms the system restarted.
- `checkpoint: "HUMAN"` → Present the exact GUI action (Aurora Store install, KakaoTalk login, or sending the first message), launch `scrcpy` if helpful, and pause until the user confirms completion. Then re-run `iris-rs --json setup status` to verify automatically.
- `checkpoint: "DONE"` → Environment is verified and ready for bot development (`iris-rs init` & `iris-rs service`).

---

## 1. Host Prerequisites: Kernel `binder` + Docker + ADB (`scrcpy`)

Redroid requires Linux kernel **Android Binder** support (`binderfs` or `binder_linux` with `binder,hwbinder,vndbinder`) and **Docker**.

### A. Ubuntu (22.04 / 24.04+)
1. Ensure kernel extra modules (for `binder_linux`) and ADB/scrcpy are installed:
   ```bash
   sudo apt-get update
   sudo apt-get install -y "linux-modules-extra-$(uname -r)" adb scrcpy ca-certificates curl
   ```
2. Install Docker CE (if `docker` is missing):
   ```bash
   sudo install -m 0755 -d /etc/apt/keyrings
   sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
   sudo chmod a+r /etc/apt/keyrings/docker.asc
   echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}") stable" | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
   sudo apt-get update
   sudo apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
   sudo usermod -aG docker "$USER"
   ```
3. Load and persist Binder (`binder.service`):
   ```bash
   iris-rs setup binder --dry-run   # preview unit/commands first
   iris-rs setup binder             # loads binder_linux & enables binder.service
   ```

### B. Arch Linux / EndeavourOS / CachyOS (`[REBOOT]`)
Installing **`linux-zen`** is the cleanest, most reliable way on Arch because `CONFIG_ANDROID_BINDER_IPC=y` and `binderfs` are built directly into the kernel (no fragile DKMS rebuilds):
1. Install `linux-zen`, Docker, ADB, and `scrcpy`:
   ```bash
   sudo pacman -Syu --needed linux-zen linux-zen-headers docker android-tools scrcpy
   sudo systemctl enable --now docker
   sudo usermod -aG docker "$USER"
   ```
2. Update your bootloader so `linux-zen` is selectable (e.g. `sudo grub-mkconfig -o /boot/grub/grub.cfg` for GRUB, or add/select the `linux-zen` entry in `systemd-boot` / `limine`).
3. **`[REBOOT]`** Reboot into `linux-zen` (verify with `uname -r` containing `zen`), then re-run `iris-rs setup status`.
   - If `/dev/binderfs` is not mounted automatically, run `iris-rs setup binder` (mounts `binderfs` cleanly).

### C. Debian 12+ / Fedora / Other Linux
1. Check whether your current kernel already supports Binder:
   ```bash
   grep -i binder /proc/filesystems || zgrep -i BINDER /proc/config.gz 2>/dev/null || grep -i BINDER "/boot/config-$(uname -r)" 2>/dev/null
   ```
2. If Binder is built in or `binder_linux` module exists, run `iris-rs setup binder`.
3. If your distribution's stock kernel omits Binder completely:
   - **Debian**: install Liquorix/XanMod kernel or build `binder_linux` via DKMS (`anbox-modules` / `binder_linux-dkms`), then **`[REBOOT]`**.
   - **Fedora**: install `kernel-modules-extra` (if `binder_linux` is provided) or a binder-enabled kernel / `binder_linux-dkms`, plus `sudo dnf install -y docker android-tools scrcpy`, then **`[REBOOT]`**.
4. Install Docker, `adb` (`android-tools`), and `scrcpy`, then re-run `iris-rs setup status`.

### D. Windows (WSL2) (`[REBOOT]`)
The default Microsoft WSL2 kernel disables Android Binder, so you must enable it in a custom WSL2 kernel:
1. Inside WSL2 (Ubuntu/Debian), install kernel build dependencies and clone Microsoft's WSL2 kernel matching your version (`uname -r`):
   ```bash
   sudo apt-get update
   sudo apt-get install -y build-essential flex bison libssl-dev libelf-dev bc dwarves pahole git python3 cpio
   git clone --depth=1 https://github.com/microsoft/WSL2-Linux-Kernel.git
   cd WSL2-Linux-Kernel
   cp Microsoft/config-wsl .config
   ```
2. Enable Android Binder options in `.config` and build:
   ```bash
   ./scripts/config --enable CONFIG_ANDROID
   ./scripts/config --enable CONFIG_ANDROID_BINDER_IPC
   ./scripts/config --enable CONFIG_ANDROID_BINDERFS
   ./scripts/config --set-str CONFIG_ANDROID_BINDER_DEVICES "binder,hwbinder,vndbinder"
   make olddefconfig
   make -j"$(nproc)"
   ```
3. Copy the compiled kernel to Windows and configure `%USERPROFILE%\.wslconfig`:
   ```bash
   cp arch/x86/boot/bzImage /mnt/c/Users/<WindowsUser>/wsl-kernel-binder
   ```
   Create/update `C:\Users\<WindowsUser>\.wslconfig`:
   ```ini
   [wsl2]
   kernel=C:\\Users\\<WindowsUser>\\wsl-kernel-binder
   ```
4. **`[REBOOT]`** From Windows PowerShell, restart WSL2:
   ```powershell
   wsl --shutdown
   ```
   Re-open your WSL2 terminal, ensure Docker (Docker Desktop WSL2 integration or Docker Engine in WSL2) + `adb` + `scrcpy` are installed, and re-run `iris-rs setup status`.

---

## 2. Launch Redroid Container (`[AUTO]`)

`redroid/redroid:14.0.0-latest` includes ARM translation automatically and boots with tablet identity (`SM-T970` / `Samsung`) so KakaoTalk can run as a sub-device:

```bash
iris-rs setup redroid --dry-run   # preview the exact docker run command
iris-rs setup redroid             # binds 127.0.0.1:5555 (ADB) and 127.0.0.1:3000 (Iris)
```

> **Security Note:** By default `iris-rs setup redroid` binds ports `5555` and `3000` to `127.0.0.1` so unauthenticated root ADB is not exposed on your LAN. Pass `--bind 0.0.0.0` only if you intentionally need remote LAN access behind a firewall.

---

## 3. Connect ADB & Install Aurora Store (`[AUTO]` → `[HUMAN]`)

Aurora Store is the easiest way to install the latest official KakaoTalk build (including split APKs) on Redroid without Google Play Services:

```bash
iris-rs iris connect 127.0.0.1:5555
iris-rs setup aurora --launch
```

### `[HUMAN]` Checkpoint — Install KakaoTalk, Sign In & Send 1 Message
Open the Redroid screen via `scrcpy`:
```bash
scrcpy -s 127.0.0.1:5555
```
1. Inside **Aurora Store**, choose **Anonymous** sign-in (or your Google account), search for **KakaoTalk**, and install the latest version.
2. Open **KakaoTalk** and complete sign-in (phone/email + verification code).
3. **CRITICAL:** Send **at least one message** (e.g., to **"나와의 채팅"** / My Chatroom or a test room) so KakaoTalk initializes `KakaoTalk.db` and records your account ID (`bot_id`).
4. Verify readiness automatically:
   ```bash
   iris-rs iris check-kakao
   ```

---

## 4. Install & Start Iris Server (`[AUTO]`)

`iris-rs iris` natively replaces `iris_control` / `iris_control.ps1` across Linux, macOS, and Windows (pure-Rust download + MD5 check + non-interactive `--device` support):

```bash
iris-rs iris install        # downloads latest Iris.apk + MD5 verify + adb push
iris-rs iris start          # launches party.qwer.iris.Main as root in Redroid
iris-rs doctor              # verifies /config, bot_id_resolved == true, /ws, SQLCipher
```

Useful day-2 Iris controls:
```bash
iris-rs iris status         # ADB PID + HTTP /process-status combined
iris-rs iris restart        # stop + start
iris-rs iris start --foreground   # stream live Iris stdout/stderr logs
```

---

## 5. Scaffold & Deploy Your `iris-rs` Bot (`[AUTO]`)

```bash
iris-rs init my-kakao-bot --template modular --iris-url 127.0.0.1:3000
cd my-kakao-bot
cargo test
cargo build --release

# Register as a non-root systemd user service (Linux)
iris-rs service create --user-service --enable \
  --name my-kakao-bot \
  --endpoint 127.0.0.1:3000 \
  --binary "$PWD/target/release/my-kakao-bot" \
  --env-file "$PWD/.env" \
  --working-dir "$PWD"
```
