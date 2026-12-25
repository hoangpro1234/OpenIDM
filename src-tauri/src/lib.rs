use arboard::Clipboard;
use openidm_core::{
    check_github_update, is_media_page_url, probe_media as core_probe_media, AppSettings,
    DownloadEvent, DownloadItem, DownloadManager, MediaProbeResult, UpdateInfo, UrlProbeResult,
};
use serde::Deserialize;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tauri::{
    menu::{Menu, MenuItem},
    tray::{MouseButton, TrayIconBuilder, TrayIconEvent},
    Emitter, Manager, State,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

struct AppState {
    manager: Arc<DownloadManager>,
    minimize_to_tray: Arc<AtomicBool>,
}

#[derive(Debug, Deserialize)]
struct IpcDownloadRequest {
    action: Option<String>,
    url: Option<String>,
    filename: Option<String>,
    referrer: Option<String>,
    cookie: Option<String>,
    #[serde(rename = "userAgent", alias = "user_agent")]
    user_agent: Option<String>,
    #[serde(rename = "extensionVersion", alias = "extension_version")]
    extension_version: Option<String>,
    #[serde(rename = "hasCookiesPermission", alias = "has_cookies_permission")]
    has_cookies_permission: Option<bool>,
}

const MAX_LOCAL_HTTP_HEAD_BYTES: usize = 16 * 1024;
const MAX_LOCAL_HTTP_BODY_BYTES: usize = 256 * 1024;

fn extract_ipc_headers(req: &IpcDownloadRequest) -> Vec<(String, String)> {
    let mut headers = Vec::new();
    if let Some(c) = req.cookie.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        headers.push(("cookie".to_string(), c.to_string()));
    }
    if let Some(r) = req.referrer.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        headers.push(("referer".to_string(), r.to_string()));
    }
    if let Some(ua) = req.user_agent.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        headers.push(("user-agent".to_string(), ua.to_string()));
    }
    headers
}

async fn read_http_request_head_and_body<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
) -> std::io::Result<(String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    let head_end = loop {
        let n = reader.read(&mut tmp).await?;
        if n == 0 {
            return Ok((String::from_utf8_lossy(&buf).into_owned(), Vec::new()));
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() >= MAX_LOCAL_HTTP_HEAD_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP header too large",
            ));
        }
    };

    let head_str = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let content_length = head_str
        .lines()
        .skip(1)
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.trim().eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0)
        .min(MAX_LOCAL_HTTP_BODY_BYTES);

    let mut body = buf[head_end + 4..].to_vec();
    if body.len() > content_length {
        body.truncate(content_length);
    }
    while body.len() < content_length {
        let remaining = content_length - body.len();
        let read_cap = remaining.min(tmp.len());
        let n = reader.read(&mut tmp[..read_cap]).await?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }

    Ok((head_str, body))
}

const DOWNLOADABLE_EXTS: &[&str] = &[
    // Archives & disk images
    ".zip", ".rar", ".7z", ".tar", ".gz", ".tgz", ".bz2", ".xz", ".zst", ".lz4", ".iso", ".img",
    ".cab", ".vhd", ".vhdx",
    // Programs & installers
    ".exe", ".msi", ".msix", ".msixbundle", ".appx", ".apk", ".xapk", ".dmg", ".pkg", ".deb",
    ".rpm", ".appimage", ".jar", ".whl", ".dll",
    // AI/ML models, binary & data files
    ".safetensors", ".gguf", ".ggml", ".ckpt", ".pt", ".pth", ".onnx", ".pkl", ".model",
    ".weights", ".bin", ".dat", ".parquet", ".sqlite", ".db", ".torrent",
    // Video
    ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".flv", ".webm", ".m4v", ".m3u8", ".ts",
    // Audio
    ".mp3", ".flac", ".wav", ".aac", ".m4a", ".ogg", ".opus", ".wma",
    // Documents & 3D/design assets
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".epub", ".mobi", ".csv", ".psd",
    ".blend", ".fbx", ".glb",
];

fn extract_http_url(text: &str) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return None;
    }
    let after_scheme = if trimmed
        .get(..7)
        .map_or(false, |p| p.eq_ignore_ascii_case("http://"))
    {
        &trimmed[7..]
    } else if trimmed
        .get(..8)
        .map_or(false, |p| p.eq_ignore_ascii_case("https://"))
    {
        &trimmed[8..]
    } else {
        return None;
    };
    let host = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
    if host.is_empty() {
        return None;
    }
    Some(trimmed.to_string())
}

fn value_has_downloadable_ext(raw_val: &str) -> bool {
    let mut v = raw_val.trim();
    if let Some((_, after_enc)) = v.split_once("%27%27") {
        v = after_enc;
    } else if let Some((_, after_enc)) = v.split_once("''") {
        v = after_enc;
    }
    let v = v.split("%3b").next().unwrap_or(v);
    let v = v.split(';').next().unwrap_or(v);
    let cleaned = v
        .replace("%22", "")
        .trim_matches(|c: char| c == '"' || c == '\'' || c == '+' || c.is_whitespace())
        .to_string();
    DOWNLOADABLE_EXTS.iter().any(|ext| cleaned.ends_with(ext))
}

fn looks_like_downloadable_url(text: &str) -> bool {
    let Some(url) = extract_http_url(text) else {
        return false;
    };
    if is_media_page_url(&url) {
        return true;
    }
    let no_frag = url.split('#').next().unwrap_or(&url);
    let (base, query_opt) = match no_frag.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (no_frag, None),
    };
    let base_lower = base.to_ascii_lowercase();

    if DOWNLOADABLE_EXTS.iter().any(|ext| base_lower.ends_with(ext)) {
        return true;
    }

    if base_lower.contains("/releases/download/")
        || base_lower.contains("/api/download/")
        || (base_lower.contains("huggingface.co/") && base_lower.contains("/resolve/"))
        || base_lower.contains("cdn.hf.co/")
        || base_lower.contains("xethub.hf.co/")
        || base_lower.contains("objects.githubusercontent.com/")
        || base_lower.contains("drive.usercontent.google.com/download")
        || base_lower.contains("drive.google.com/uc")
    {
        return true;
    }

    if let Some(query) = query_opt {
        let query_lower = query.to_ascii_lowercase();
        if query_lower.contains("response-content-disposition=")
            || query_lower.contains("content-disposition=")
        {
            return true;
        }
        for kv in query_lower.split('&') {
            if matches!(
                kv,
                "download=1" | "download=true" | "export=download" | "attachment=1" | "attachment=true"
            ) {
                return true;
            }
            if let Some((k, v)) = kv.split_once('=') {
                if matches!(k, "filename" | "filename*" | "file" | "name")
                    && value_has_downloadable_ext(v)
                {
                    return true;
                }
            }
            if let Some(idx) = kv.find("filename*=").or_else(|| kv.find("filename=")) {
                let val_start = if kv[idx..].starts_with("filename*=") {
                    idx + 10
                } else {
                    idx + 9
                };
                if value_has_downloadable_ext(&kv[val_start..]) {
                    return true;
                }
            }
        }
    }

    false
}

#[cfg(windows)]
fn clipboard_sequence_number() -> u32 {
    #[link(name = "user32")]
    extern "system" {
        fn GetClipboardSequenceNumber() -> u32;
    }
    unsafe { GetClipboardSequenceNumber() }
}

#[tauri::command]
async fn read_clipboard_url() -> Result<Option<String>, String> {
    let text = tokio::task::spawn_blocking(|| {
        Clipboard::new().and_then(|mut c| c.get_text()).ok()
    })
    .await
    .map_err(|e| e.to_string())?;
    Ok(text.and_then(|t| extract_http_url(&t)))
}

#[tauri::command]
async fn list_downloads(state: State<'_, AppState>) -> Result<Vec<DownloadItem>, String> {
    Ok(state.manager.list_downloads().await)
}

#[tauri::command]
async fn probe_url(state: State<'_, AppState>, url: String) -> Result<UrlProbeResult, String> {
    state.manager.probe_url(&url).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn probe_media(url: String) -> Result<MediaProbeResult, String> {
    core_probe_media(&url).await.map_err(|e| e.to_string())
}

#[tauri::command]
async fn add_media_download(
    state: State<'_, AppState>,
    url: String,
    format_id: String,
    is_audio_only: bool,
    save_dir: Option<String>,
    title: Option<String>,
) -> Result<DownloadItem, String> {
    state
        .manager
        .add_media_download(url, format_id, is_audio_only, save_dir, title)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn add_download(
    state: State<'_, AppState>,
    url: String,
    save_dir: Option<String>,
    filename: Option<String>,
    threads: Option<usize>,
    start_now: bool,
) -> Result<DownloadItem, String> {
    state
        .manager
        .add_download(url, save_dir, filename, threads, start_now)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn start_download(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state
        .manager
        .start_download(id)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn pause_download(state: State<'_, AppState>, id: String) -> Result<(), String> {
    state
        .manager
        .pause_download(&id)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn remove_download(
    state: State<'_, AppState>,
    id: String,
    delete_file: bool,
) -> Result<(), String> {
    state
        .manager
        .remove_download(&id, delete_file)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn get_settings(state: State<'_, AppState>) -> Result<AppSettings, String> {
    Ok(state.manager.get_settings().await)
}

#[tauri::command]
async fn update_settings(
    state: State<'_, AppState>,
    settings: AppSettings,
) -> Result<(), String> {
    state
        .minimize_to_tray
        .store(settings.minimize_to_tray_on_close, Ordering::Relaxed);
    apply_windows_startup(settings.launch_on_startup)?;
    state
        .manager
        .update_settings(settings)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn check_for_updates(
    state: State<'_, AppState>,
    repo_override: Option<String>,
) -> Result<UpdateInfo, String> {
    let stored = state.manager.get_settings().await.update_repo;
    let repo = match repo_override {
        Some(r) if !r.trim().is_empty() => r,
        _ if !stored.trim().is_empty() => stored,
        _ => openidm_core::models::DEFAULT_UPDATE_REPO.to_string(),
    };
    check_github_update(&repo, env!("CARGO_PKG_VERSION"))
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
async fn open_url(url: String) -> Result<(), String> {
    let trimmed = url.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return Err("Only HTTP/HTTPS URLs are supported".to_string());
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        std::process::Command::new("cmd")
            .args(["/C", "start", "", trimmed])
            .creation_flags(0x08000000)
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
fn quit_app(app: tauri::AppHandle) {
    app.exit(0);
}

#[tauri::command]
fn get_app_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[tauri::command]
async fn open_folder(path: String) -> Result<(), String> {
    #[cfg(windows)]
    {
        std::process::Command::new("explorer")
            .arg(&path)
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
async fn open_file(path: String) -> Result<(), String> {
    #[cfg(windows)]
    {
        std::process::Command::new("cmd")
            .args(["/C", "start", "", &path])
            .spawn()
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tauri::command]
async fn prepare_browser_extension(app: tauri::AppHandle, browser: String) -> Result<String, String> {
    let mut ext_path = app
        .path()
        .resource_dir()
        .map(|d| d.join("extension"))
        .unwrap_or_else(|_| PathBuf::from("extension"));

    if !ext_path.exists() {
        let dev_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap_or_else(|| std::path::Path::new("."))
            .join("extension");
        if dev_path.exists() {
            ext_path = dev_path;
        }
    }

    // Strip Windows extended-length prefix \\?\ if present so browser file picker accepts it
    let raw = ext_path.to_string_lossy().to_string();
    let clean_path = raw.strip_prefix(r"\\?\").unwrap_or(&raw).to_string();

    if let Ok(mut cb) = Clipboard::new() {
        let _ = cb.set_text(clean_path.clone());
    }

    #[cfg(windows)]
    {
        if browser == "chrome" {
            let _ = std::process::Command::new("cmd")
                .args(["/C", "start", "", "chrome", "chrome://extensions"])
                .spawn();
        } else if browser == "edge" {
            let _ = std::process::Command::new("cmd")
                .args(["/C", "start", "", "msedge", "edge://extensions"])
                .spawn();
        }
    }

    Ok(clean_path)
}

fn app_db_path() -> PathBuf {
    let base = dirs::data_local_dir().unwrap_or_else(|| PathBuf::from("."));
    base.join("OpenIDM").join("openidm.db")
}

fn apply_windows_startup(enabled: bool) -> Result<(), String> {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        const RUN_KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";

        if enabled {
            let exe = std::env::current_exe().map_err(|e| e.to_string())?;
            let raw = exe.to_string_lossy().to_string();
            let clean = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
            let value = format!("\"{clean}\" --minimized");
            let out = std::process::Command::new("reg.exe")
                .args(["add", RUN_KEY, "/v", "OpenIDM", "/t", "REG_SZ", "/d", &value, "/f"])
                .creation_flags(CREATE_NO_WINDOW)
                .output()
                .map_err(|e| e.to_string())?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                return Err(format!("Failed to enable Windows startup: {}", err.trim()));
            }
        } else {
            let _ = std::process::Command::new("reg.exe")
                .args(["delete", RUN_KEY, "/v", "OpenIDM", "/f"])
                .creation_flags(CREATE_NO_WINDOW)
                .output();
        }
    }
    #[cfg(not(windows))]
    let _ = enabled;
    Ok(())
}

fn try_wake_existing_instance() -> bool {
    let addr: SocketAddr = "127.0.0.1:47392".parse().unwrap();
    if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(250)) {
        let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
        let _ = stream.set_write_timeout(Some(Duration::from_millis(250)));
        let req = b"POST /wake HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 17\r\n\r\n{\"action\":\"show\"}";
        if stream.write_all(req).is_ok() && stream.flush().is_ok() {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf);
            return true;
        }
    }
    false
}

fn bring_main_to_front(app: &tauri::AppHandle) {
    if let Some(win) = app.get_webview_window("main") {
        let _ = win.unminimize();
        let _ = win.show();
        let _ = win.set_focus();
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let start_minimized = std::env::args().any(|a| a == "--minimized");
    if !start_minimized && try_wake_existing_instance() {
        return;
    }

    let db_path = app_db_path();
    let manager = DownloadManager::new(&db_path).expect("Failed to initialize OpenIDM core");
    let initial_settings = tauri::async_runtime::block_on(manager.get_settings());
    let minimize_to_tray = Arc::new(AtomicBool::new(initial_settings.minimize_to_tray_on_close));

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_shell::init())
        .manage(AppState {
            manager: Arc::clone(&manager),
            minimize_to_tray: Arc::clone(&minimize_to_tray),
        })
        .setup(move |app| {
            let app_handle = app.handle().clone();

            if initial_settings.launch_on_startup {
                let _ = apply_windows_startup(true);
            }

            if let Some(win) = app.get_webview_window("main") {
                if start_minimized {
                    let _ = win.hide();
                }
                let win_clone = win.clone();
                let min_flag = Arc::clone(&minimize_to_tray);
                win.on_window_event(move |event| {
                    if let tauri::WindowEvent::CloseRequested { api, .. } = event {
                        if min_flag.load(Ordering::Relaxed) {
                            api.prevent_close();
                            let _ = win_clone.hide();
                        }
                    }
                });
            }

            // Forward core DownloadEvents to Tauri frontend
            let mut rx = manager.subscribe();
            let handle_for_events = app_handle.clone();
            tauri::async_runtime::spawn(async move {
                while let Ok(ev) = rx.recv().await {
                    match &ev {
                        DownloadEvent::Added { .. }
                        | DownloadEvent::Updated { .. }
                        | DownloadEvent::Removed { .. } => {
                            let _ = handle_for_events.emit("download-event", &ev);
                        }
                    }
                }
            });

            // Clipboard monitor for automatic URL capture
            let mgr_clip = Arc::clone(&manager);
            let handle_clip = app_handle.clone();
            tauri::async_runtime::spawn(async move {
                #[cfg(windows)]
                {
                    let mut last_seq = clipboard_sequence_number();
                    let mut lock_retries: u8 = 0;

                    loop {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        let enabled = mgr_clip.get_settings().await.clipboard_monitor;
                        if !enabled {
                            last_seq = clipboard_sequence_number();
                            lock_retries = 0;
                            continue;
                        }
                        let seq = clipboard_sequence_number();
                        if seq == last_seq {
                            continue;
                        }

                        let read_res = tokio::task::spawn_blocking(|| {
                            Clipboard::new().and_then(|mut c| c.get_text())
                        })
                        .await;

                        match read_res {
                            Ok(Ok(text)) => {
                                last_seq = seq;
                                lock_retries = 0;
                                if looks_like_downloadable_url(&text) {
                                    let _ = handle_clip.emit("capture-url", text.trim());
                                    bring_main_to_front(&handle_clip);
                                }
                            }
                            Ok(Err(arboard::Error::ContentNotAvailable)) => {
                                last_seq = seq;
                                lock_retries = 0;
                            }
                            _ => {
                                lock_retries = lock_retries.saturating_add(1);
                                if lock_retries >= 4 {
                                    last_seq = seq;
                                    lock_retries = 0;
                                }
                            }
                        }
                    }
                }
                #[cfg(not(windows))]
                {
                    let mut last_seen = Clipboard::new()
                        .and_then(|mut c| c.get_text())
                        .unwrap_or_default();

                    loop {
                        tokio::time::sleep(Duration::from_millis(750)).await;
                        let enabled = mgr_clip.get_settings().await.clipboard_monitor;
                        if !enabled {
                            continue;
                        }
                        let current = tokio::task::spawn_blocking(|| {
                            Clipboard::new().and_then(|mut c| c.get_text()).ok()
                        })
                        .await
                        .ok()
                        .flatten();

                        if let Some(text) = current {
                            let trimmed = text.trim().to_string();
                            if trimmed != last_seen {
                                last_seen = trimmed.clone();
                                if looks_like_downloadable_url(&trimmed) {
                                    let _ = handle_clip.emit("capture-url", trimmed);
                                    bring_main_to_front(&handle_clip);
                                }
                            }
                        }
                    }
                }
            });

            // Local TCP IPC listener (Native Messaging Host) on 127.0.0.1:47391
            let mgr_ipc = Arc::clone(&manager);
            let handle_ipc = app_handle.clone();
            tauri::async_runtime::spawn(async move {
                if let Ok(listener) = TcpListener::bind("127.0.0.1:47391").await {
                    loop {
                        if let Ok((stream, _)) = listener.accept().await {
                            let mgr = Arc::clone(&mgr_ipc);
                            let h = handle_ipc.clone();
                            tokio::spawn(async move {
                                let mut reader = BufReader::new(stream);
                                let mut line = String::new();
                                if reader.read_line(&mut line).await.is_ok() {
                                    if let Ok(req) = serde_json::from_str::<IpcDownloadRequest>(&line) {
                                        if req.action.as_deref() == Some("download") {
                                            if let Some(url) = req.url.clone() {
                                                let headers = extract_ipc_headers(&req);
                                                if !headers.is_empty() {
                                                    mgr.register_url_headers(&url, headers).await;
                                                }
                                                let _ = mgr
                                                    .add_download(url, None, req.filename, None, true)
                                                    .await;
                                                bring_main_to_front(&h);
                                            }
                                        }
                                    }
                                }
                            });
                        }
                    }
                }
            });

            // Zero-config Local HTTP listener on 127.0.0.1:47392 for Browser Extension
            let mgr_http = Arc::clone(&manager);
            let handle_http = app_handle.clone();
            tauri::async_runtime::spawn(async move {
                if let Ok(listener) = TcpListener::bind("127.0.0.1:47392").await {
                    loop {
                        if let Ok((mut stream, _)) = listener.accept().await {
                            let mgr = Arc::clone(&mgr_http);
                            let h = handle_http.clone();
                            tokio::spawn(async move {
                                if let Ok((head_str, body_bytes)) =
                                    read_http_request_head_and_body(&mut stream).await
                                {
                                    if head_str.starts_with("OPTIONS ") {
                                        let resp = "HTTP/1.1 204 No Content\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\n\r\n";
                                        let _ = stream.write_all(resp.as_bytes()).await;
                                        return;
                                    }
                                    let body = String::from_utf8_lossy(&body_bytes);
                                    if let Ok(req) = serde_json::from_str::<IpcDownloadRequest>(body.trim()) {
                                        if req.action.as_deref() == Some("show") {
                                            bring_main_to_front(&h);
                                        } else if req.action.as_deref() != Some("prefetch") {
                                            if let Some(url) = req.url.clone() {
                                                let headers = extract_ipc_headers(&req);
                                                let cookie_pairs = headers
                                                    .iter()
                                                    .find(|(k, _)| k == "cookie")
                                                    .map(|(_, v)| {
                                                        v.split(';')
                                                            .map(str::trim)
                                                            .filter(|p| {
                                                                !p.is_empty() && p.contains('=')
                                                            })
                                                            .count()
                                                    })
                                                    .unwrap_or(0);
                                                let referer_present =
                                                    headers.iter().any(|(k, _)| k == "referer");
                                                let has_ua =
                                                    headers.iter().any(|(k, _)| k == "user-agent");
                                                let ext_ver = req
                                                    .extension_version
                                                    .as_deref()
                                                    .unwrap_or("old");
                                                let host = url
                                                    .split("://")
                                                    .nth(1)
                                                    .and_then(|s| s.split(['/', '?', '#']).next())
                                                    .unwrap_or("unknown");
                                                openidm_core::engine::append_debug_log(&format!(
                                                    "[ipc-http] captured host={host} ext_ver={ext_ver} cookie_present={} cookie_pairs={cookie_pairs} referer_present={referer_present} has_ua={has_ua}",
                                                    cookie_pairs > 0
                                                ));
                                                if req.extension_version.is_none()
                                                    || req.has_cookies_permission != Some(true)
                                                {
                                                    let _ = h.emit("extension-outdated", ext_ver);
                                                } else {
                                                    let _ = h.emit("extension-ok", ());
                                                }
                                                if !headers.is_empty() {
                                                    mgr.register_url_headers(&url, headers).await;
                                                }
                                                let _ = h.emit("capture-url", url);
                                                bring_main_to_front(&h);
                                            }
                                        }
                                    }
                                    let resp = "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nContent-Type: application/json\r\n\r\n{\"ok\":true}";
                                    let _ = stream.write_all(resp.as_bytes()).await;
                                }
                            });
                        }
                    }
                }
            });

            // System Tray
            let show_item = MenuItem::with_id(app, "show", "Open OpenIDM", true, None::<&str>)?;
            let update_item =
                MenuItem::with_id(app, "check_updates", "Check for Updates", true, None::<&str>)?;
            let quit_item = MenuItem::with_id(app, "quit", "Exit", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&show_item, &update_item, &quit_item])?;

            let _tray = TrayIconBuilder::new()
                .icon(app.default_window_icon().unwrap().clone())
                .menu(&menu)
                .tooltip("OpenIDM")
                .on_menu_event(|app, event| match event.id.as_ref() {
                    "show" => bring_main_to_front(app),
                    "check_updates" => {
                        bring_main_to_front(app);
                        let _ = app.emit("check-updates", ());
                    }
                    "quit" => app.exit(0),
                    _ => {}
                })
                .on_tray_icon_event(|tray, event| match event {
                    TrayIconEvent::Click {
                        button: MouseButton::Left,
                        ..
                    }
                    | TrayIconEvent::DoubleClick {
                        button: MouseButton::Left,
                        ..
                    } => {
                        bring_main_to_front(tray.app_handle());
                    }
                    _ => {}
                })
                .build(app)?;

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            list_downloads,
            probe_url,
            probe_media,
            add_download,
            add_media_download,
            start_download,
            pause_download,
            remove_download,
            get_settings,
            update_settings,
            open_folder,
            open_file,
            prepare_browser_extension,
            check_for_updates,
            open_url,
            quit_app,
            get_app_version,
            read_clipboard_url,
        ])
        .run(tauri::generate_context!())
        .expect("error while running OpenIDM");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_http_url() {
        assert_eq!(
            extract_http_url("  https://example.com/file.zip  "),
            Some("https://example.com/file.zip".to_string())
        );
        assert_eq!(
            extract_http_url("HTTP://example.com/path?a=1"),
            Some("HTTP://example.com/path?a=1".to_string())
        );
        assert_eq!(extract_http_url("not a url"), None);
        assert_eq!(extract_http_url("https://example.com/a\nhttps://b.com"), None);
        assert_eq!(extract_http_url("https://"), None);
        assert_eq!(extract_http_url("   "), None);
    }

    #[test]
    fn test_looks_like_downloadable_url_accepts_signed_cdn_and_ai_links() {
        let hf_xet = "https://us.aws.cdn.hf.co/xet-bridge-us/689c0681f1f73d6352ecfd1a/2ff145adf6580541f4bee2f126a8694dc224b09c22aa07f910ec357d3a7dcb77?xip=Iids1GSNIk8&response-content-disposition=inline%3B+filename*%3DUTF-8%27%27model.safetensors%3B+filename%3D%22model.safetensors%22%3B&Signature=abc";
        assert!(looks_like_downloadable_url(hf_xet));
        assert!(looks_like_downloadable_url(
            "https://huggingface.co/owner/repo/resolve/main/model.gguf"
        ));
        assert!(looks_like_downloadable_url(
            "https://civitai.com/api/download/models/123456"
        ));
        assert!(looks_like_downloadable_url(
            "https://github.com/hoangpro1234/OpenIDM/releases/download/v0.1.2/OpenIDM_0.1.2_x64-setup.exe"
        ));
        assert!(looks_like_downloadable_url(
            "https://objects.githubusercontent.com/github-production-release-asset-2e65be/123?X-Amz-Signature=abc"
        ));
        assert!(looks_like_downloadable_url(
            "https://drive.usercontent.google.com/download?id=123&export=download"
        ));
        assert!(looks_like_downloadable_url("https://example.com/weights.safetensors?v=1"));
        assert!(looks_like_downloadable_url("https://example.com/llm.gguf"));
        assert!(looks_like_downloadable_url("https://example.com/sd.ckpt"));
        assert!(looks_like_downloadable_url("https://example.com/archive.zip?token=xyz"));
        assert!(looks_like_downloadable_url("https://example.com/setup.exe"));
        assert!(looks_like_downloadable_url("https://example.com/clip.mp4#t=10"));
        assert!(looks_like_downloadable_url("https://www.youtube.com/watch?v=abc123"));
        assert!(looks_like_downloadable_url("https://www.youtube.com/shorts/abc123"));
        assert!(looks_like_downloadable_url(
            "https://cdn.example.com/blob?download=1"
        ));
        assert!(looks_like_downloadable_url(
            "https://cdn.example.com/get?file=model.onnx"
        ));
    }

    #[test]
    fn test_looks_like_downloadable_url_rejects_normal_pages() {
        assert!(!looks_like_downloadable_url(
            "https://github.com/hoangpro1234/OpenIDM"
        ));
        assert!(!looks_like_downloadable_url(
            "https://huggingface.co/black-forest-labs/FLUX.1-dev"
        ));
        assert!(!looks_like_downloadable_url(
            "https://www.google.com/search?q=test"
        ));
        assert!(!looks_like_downloadable_url(
            "https://example.com/page.html"
        ));
        assert!(!looks_like_downloadable_url("plain text hello"));
        assert!(!looks_like_downloadable_url(
            "https://example.com/a.zip\nhttps://example.com/b.zip"
        ));
    }

    #[test]
    fn test_extract_ipc_headers() {
        let req = IpcDownloadRequest {
            action: Some("download".to_string()),
            url: Some("https://drive.usercontent.google.com/download?id=123".to_string()),
            filename: None,
            referrer: Some("  https://drive.google.com/  ".to_string()),
            cookie: Some("SID=abc; HSID=def".to_string()),
            user_agent: Some("  Mozilla/5.0 Chrome/134.0  ".to_string()),
            extension_version: Some("0.1.5".to_string()),
            has_cookies_permission: Some(true),
        };
        let headers = extract_ipc_headers(&req);
        assert_eq!(
            headers,
            vec![
                ("cookie".to_string(), "SID=abc; HSID=def".to_string()),
                ("referer".to_string(), "https://drive.google.com/".to_string()),
                ("user-agent".to_string(), "Mozilla/5.0 Chrome/134.0".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn test_read_http_request_head_and_body_handles_large_split_payload() {
        let big_cookie = "a=1; ".repeat(4800); // ~24 KiB
        let body = serde_json::json!({
            "action": "download",
            "url": "https://example.com/file.bin",
            "cookie": big_cookie,
        })
        .to_string();
        let head = format!(
            "POST /download HTTP/1.1\r\nHost: 127.0.0.1:47392\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );

        let expected_len = body.len();
        let (mut client, mut server) = tokio::io::duplex(4096);
        let write_task = tokio::spawn(async move {
            let split_at = head.len() / 2;
            client.write_all(&head.as_bytes()[..split_at]).await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            client.write_all(&head.as_bytes()[split_at..]).await.unwrap();
            for chunk in body.as_bytes().chunks(3000) {
                client.write_all(chunk).await.unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            client.shutdown().await.unwrap();
        });

        let (parsed_head, parsed_body) = read_http_request_head_and_body(&mut server).await.unwrap();
        write_task.await.unwrap();
        assert!(parsed_head.starts_with("POST /download HTTP/1.1"));
        assert_eq!(parsed_body.len(), expected_len);
        let req: IpcDownloadRequest = serde_json::from_slice(&parsed_body).unwrap();
        assert_eq!(req.cookie.as_deref(), Some(big_cookie.as_str()));
    }
}
