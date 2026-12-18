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
}

const DOWNLOADABLE_EXTS: &[&str] = &[
    ".zip", ".rar", ".7z", ".tar", ".gz", ".bz2", ".xz", ".iso", ".exe", ".msi", ".msix",
    ".apk", ".dmg", ".deb", ".rpm", ".mp4", ".mkv", ".avi", ".mov", ".webm", ".m3u8", ".mp3",
    ".flac", ".wav", ".aac", ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx", ".bin",
];

fn looks_like_downloadable_url(text: &str) -> bool {
    let trimmed = text.trim();
    if !(trimmed.starts_with("http://") || trimmed.starts_with("https://")) {
        return false;
    }
    if trimmed.contains('\n') || trimmed.contains(' ') {
        return false;
    }
    if is_media_page_url(trimmed) {
        return true;
    }
    let lower = trimmed.split('?').next().unwrap_or(trimmed).to_ascii_lowercase();
    DOWNLOADABLE_EXTS.iter().any(|ext| lower.ends_with(ext))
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
                        if text != last_seen {
                            last_seen = text.clone();
                            if looks_like_downloadable_url(&text) {
                                let _ = handle_clip.emit("capture-url", text.trim());
                                bring_main_to_front(&handle_clip);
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
                                            if let Some(url) = req.url {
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
            let handle_http = app_handle.clone();
            tauri::async_runtime::spawn(async move {
                if let Ok(listener) = TcpListener::bind("127.0.0.1:47392").await {
                    loop {
                        if let Ok((mut stream, _)) = listener.accept().await {
                            let h = handle_http.clone();
                            tokio::spawn(async move {
                                let mut buf = vec![0u8; 16384];
                                if let Ok(n) = stream.read(&mut buf).await {
                                    let req_str = String::from_utf8_lossy(&buf[..n]);
                                    if req_str.starts_with("OPTIONS ") {
                                        let resp = "HTTP/1.1 204 No Content\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: POST, OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\n\r\n";
                                        let _ = stream.write_all(resp.as_bytes()).await;
                                        return;
                                    }
                                    if let Some(body_idx) = req_str.find("\r\n\r\n") {
                                        let body = req_str[body_idx + 4..].trim();
                                        if let Ok(req) = serde_json::from_str::<IpcDownloadRequest>(body) {
                                            if req.action.as_deref() == Some("show") {
                                                bring_main_to_front(&h);
                                            } else if req.action.as_deref() != Some("prefetch") {
                                                if let Some(url) = req.url {
                                                    let _ = h.emit("capture-url", url);
                                                    bring_main_to_front(&h);
                                                }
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
        ])
        .run(tauri::generate_context!())
        .expect("error while running OpenIDM");
}
