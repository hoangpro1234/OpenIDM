# OpenIDM

Open-source, multi-threaded Internet Download Manager built with **Rust + Tauri v2 + React/TypeScript**.

## Features
- **Multi-threaded Segmented Download Engine (`openidm-core`):** Splits files into up to 32 concurrent HTTP `Range` chunks with NTFS Sparse allocation (`FSCTL_SET_SPARSE`), 256 KiB buffered writes, and automatic per-chunk retries.
- **Persistent Pause & Resume:** Chunk progress is persisted in SQLite (`WAL` mode) so downloads survive pauses or app restarts.
- **YouTube / Media Downloader:** Resolves direct HTTPS video + audio streams via `yt-dlp`, downloads with up to 16 parallel connections, and remuxes cleanly with `ffmpeg` (auto-downloading `yt-dlp` and `ffmpeg` on first media use if not installed).
- **Dual Interface (1-Click Switch):**
  - **Classic IDM:** Familiar desktop layout with Menu Bar, Toolbar, Category Tree, Data Table, and segmented Chunk Progress dialog.
  - **Modern Light / Dark:** Clean Windows 11 / Fluent-inspired UI.
- **Windows Integration:** Launch minimized on Windows startup, minimize to System Tray on close (`X`), true exit via tray menu, single-instance wake-up, clipboard monitor, speed limiter, and SHA-256 verification.
- **Browser Extension (`extension/`):** Intercepts Chrome/Edge downloads, adds a hover-corner **Download** pill on YouTube/TikTok/Vimeo, and forwards links over local IPC (`127.0.0.1:47392`).
- **GitHub Releases Update Checker:** Automatically checks configured `owner/repo` releases for newer versions and lets you download the latest installer right inside OpenIDM.

## Browser Extension Setup (Chrome / Edge)
1. Open **OpenIDM** -> click **Extension** on the toolbar (or navigate to `chrome://extensions` / `edge://extensions`).
2. Enable **Developer mode**.
3. Click **Load unpacked** and select the `extension` folder (copied into `%LOCALAPPDATA%\OpenIDM\extension` on install, or `./extension` in the repo).

## Development

```powershell
# Run workspace tests
cargo test --workspace

# Run Tauri desktop app in dev mode
npm run tauri dev

# Build release installers (.exe / .msi)
npm run tauri build
```

## Releases
Pushing a tag like `v0.1.0` triggers `.github/workflows/release.yml` to build Windows `.exe` / `.msi` installers and attach them to the GitHub Release.
