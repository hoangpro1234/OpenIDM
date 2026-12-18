use crate::db::Database;
use crate::models::{
    AppSettings, Category, ChunkState, DownloadEvent, DownloadItem, DownloadStatus, UrlProbeResult,
};
use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use futures_util::StreamExt;
use reqwest::header::{
    HeaderName, HeaderValue, ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, RANGE,
};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Mutex, RwLock, watch};
use url::Url;
use uuid::Uuid;

const MIN_MULTI_THREAD_SIZE: u64 = 256 * 1024; // 256 KB
const WRITE_BUF_CAPACITY: usize = 256 * 1024; // 256 KiB
const PART_SUFFIX: &str = ".openidm.part";

pub fn build_chunks(total_size: u64, requested_threads: usize) -> Vec<ChunkState> {
    if total_size == 0 {
        return vec![];
    }
    let threads = if total_size < MIN_MULTI_THREAD_SIZE {
        1
    } else {
        requested_threads.clamp(1, 32)
    };

    let chunk_size = total_size / threads as u64;
    let mut chunks = Vec::with_capacity(threads);
    let mut start = 0;

    for i in 0..threads {
        let end = if i == threads - 1 {
            total_size - 1
        } else {
            start + chunk_size - 1
        };
        chunks.push(ChunkState {
            index: i,
            start,
            end,
            downloaded: 0,
            completed: false,
        });
        start = end + 1;
    }

    chunks
}

pub fn extract_filename(url_str: &str, content_disposition: Option<&str>) -> String {
    if let Some(cd) = content_disposition {
        // Check filename*=UTF-8''...
        if let Some(idx) = cd.to_lowercase().find("filename*=") {
            let val = &cd[idx + 10..];
            let val = val.split(';').next().unwrap_or("").trim().trim_matches('"');
            let val = val.split("''").nth(1).unwrap_or(val);
            if !val.is_empty() {
                return sanitize_filename(val);
            }
        }
        // Check filename="..."
        if let Some(idx) = cd.to_lowercase().find("filename=") {
            let val = &cd[idx + 9..];
            let val = val.split(';').next().unwrap_or("").trim().trim_matches('"');
            if !val.is_empty() {
                return sanitize_filename(val);
            }
        }
    }

    if let Ok(parsed) = Url::parse(url_str) {
        if let Some(segments) = parsed.path_segments() {
            if let Some(last) = segments.last() {
                if !last.is_empty() {
                    return sanitize_filename(last);
                }
            }
        }
    }

    "download.bin".to_string()
}

fn normalize_dir_key(path: &str) -> String {
    let trimmed = path.trim().trim_end_matches(&['\\', '/'][..]);
    if cfg!(windows) {
        trimmed.replace('/', "\\").to_ascii_lowercase()
    } else {
        trimmed.to_string()
    }
}

pub fn resolve_save_dir(
    base_dir: &str,
    requested_dir: Option<String>,
    category: Category,
    organize_by_category: bool,
) -> String {
    let base_trimmed = base_dir.trim();
    let req_clean = requested_dir
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let use_base = match &req_clean {
        None => true,
        Some(req) => normalize_dir_key(req) == normalize_dir_key(base_trimmed),
    };

    if use_base {
        if organize_by_category {
            if let Some(sub) = category.folder_name() {
                return Path::new(base_trimmed).join(sub).to_string_lossy().to_string();
            }
        }
        return base_trimmed.to_string();
    }

    req_clean.unwrap_or_else(|| base_trimmed.to_string())
}

fn sanitize_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() {
        "download.bin".to_string()
    } else {
        trimmed.to_string()
    }
}

fn unique_target_path(dir: &Path, filename: &str) -> PathBuf {
    let base = dir.join(filename);
    if !base.exists() {
        return base;
    }
    let stem = Path::new(filename)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("file");
    let ext = Path::new(filename)
        .extension()
        .and_then(|s| s.to_str())
        .map(|e| format!(".{e}"))
        .unwrap_or_default();

    for i in 1..10_000 {
        let candidate = dir.join(format!("{stem} ({i}){ext}"));
        if !candidate.exists() {
            return candidate;
        }
    }
    dir.join(format!("{stem}_{}{ext}", Uuid::new_v4()))
}

fn write_at_offset(file: &File, offset: u64, data: &[u8]) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut written = 0;
        while written < data.len() {
            let n = file.seek_write(&data[written..], offset + written as u64)?;
            if n == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "Failed to write bytes to file",
                ));
            }
            written += n;
        }
        Ok(())
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.write_all_at(data, offset)
    }
}

fn enable_sparse_file(file: &File) {
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;
        extern "system" {
            fn DeviceIoControl(
                hDevice: *mut std::ffi::c_void,
                dwIoControlCode: u32,
                lpInBuffer: *const std::ffi::c_void,
                nInBufferSize: u32,
                lpOutBuffer: *mut std::ffi::c_void,
                nOutBufferSize: u32,
                lpBytesReturned: *mut u32,
                lpOverlapped: *mut std::ffi::c_void,
            ) -> i32;
        }
        let mut bytes_returned: u32 = 0;
        unsafe {
            DeviceIoControl(
                file.as_raw_handle(),
                FSCTL_SET_SPARSE,
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
                0,
                &mut bytes_returned,
                std::ptr::null_mut(),
            );
        }
    }
    #[cfg(not(windows))]
    let _ = file;
}

fn is_non_retryable_http_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<reqwest::Error>()
        .and_then(|e| e.status())
        .map_or(false, |s| matches!(s.as_u16(), 401 | 403 | 404 | 410))
}

fn flush_chunk_buf(
    file: &File,
    base_offset: u64,
    current_downloaded: &mut u64,
    progress: &AtomicU64,
    write_buf: &mut Vec<u8>,
) -> std::io::Result<()> {
    if write_buf.is_empty() {
        return Ok(());
    }
    let write_offset = base_offset + *current_downloaded;
    write_at_offset(file, write_offset, write_buf)?;
    *current_downloaded += write_buf.len() as u64;
    progress.store(*current_downloaded, Ordering::Relaxed);
    write_buf.clear();
    Ok(())
}

fn parse_content_range_total(header_val: &str) -> Option<u64> {
    // e.g. "bytes 0-0/123456"
    header_val.split('/').nth(1)?.trim().parse::<u64>().ok()
}

pub struct DownloadManager {
    db: Arc<Database>,
    items: Arc<RwLock<HashMap<String, DownloadItem>>>,
    active_cancels: Arc<Mutex<HashMap<String, watch::Sender<bool>>>>,
    media_specs: Arc<Mutex<HashMap<String, (String, bool)>>>,
    settings: Arc<RwLock<AppSettings>>,
    speed_limit_kbps: Arc<AtomicU64>,
    events: broadcast::Sender<DownloadEvent>,
    client: Client,
}

impl DownloadManager {
    pub fn new(db_path: &Path) -> Result<Arc<Self>> {
        let db = Arc::new(Database::open(db_path)?);
        let settings = db.load_settings()?;
        let initial_speed_limit = settings.speed_limit_kbps;
        let existing = db.list_downloads()?;
        let mut map = HashMap::new();
        for mut item in existing {
            if item.status == DownloadStatus::Downloading {
                item.status = DownloadStatus::Paused;
                item.speed_bps = 0;
                item.eta_seconds = None;
                let _ = db.upsert_download(&item);
            }
            map.insert(item.id.clone(), item);
        }

        let (events, _) = broadcast::channel(512);
        let client = Client::builder()
            .user_agent("OpenIDM/0.1 (Windows NT 10.0; Win64; x64)")
            .redirect(reqwest::redirect::Policy::limited(10))
            .connect_timeout(Duration::from_secs(20))
            .pool_max_idle_per_host(32)
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .build()?;

        Ok(Arc::new(Self {
            db,
            items: Arc::new(RwLock::new(map)),
            active_cancels: Arc::new(Mutex::new(HashMap::new())),
            media_specs: Arc::new(Mutex::new(HashMap::new())),
            settings: Arc::new(RwLock::new(settings)),
            speed_limit_kbps: Arc::new(AtomicU64::new(initial_speed_limit)),
            events,
            client,
        }))
    }

    pub fn subscribe(&self) -> broadcast::Receiver<DownloadEvent> {
        self.events.subscribe()
    }

    pub async fn list_downloads(&self) -> Vec<DownloadItem> {
        let map = self.items.read().await;
        let mut list: Vec<DownloadItem> = map.values().cloned().collect();
        list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        list
    }

    pub async fn get_settings(&self) -> AppSettings {
        self.settings.read().await.clone()
    }

    pub async fn update_settings(&self, new_settings: AppSettings) -> Result<()> {
        self.db.save_settings(&new_settings)?;
        self.speed_limit_kbps
            .store(new_settings.speed_limit_kbps, Ordering::Relaxed);
        *self.settings.write().await = new_settings;
        Ok(())
    }

    pub async fn probe_url(&self, url: &str) -> Result<UrlProbeResult> {
        let mut total_size: Option<u64> = None;
        let mut supports_range = false;
        let mut content_disposition: Option<String> = None;
        let mut content_type: Option<String> = None;
        let mut final_url = url.to_string();

        if let Ok(resp) = self.client.head(url).send().await {
            if resp.status().is_success() {
                final_url = resp.url().to_string();
                let headers = resp.headers();
                total_size = headers
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.parse::<u64>().ok());
                supports_range = headers
                    .get(ACCEPT_RANGES)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_ascii_lowercase().contains("bytes"))
                    .unwrap_or(false);
                content_disposition = headers
                    .get(CONTENT_DISPOSITION)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                content_type = headers
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
            }
        }

        // Fallback to 1-byte Range GET if HEAD didn't give size or range support
        if total_size.is_none() || !supports_range {
            if let Ok(resp) = self.client.get(&final_url).header(RANGE, "bytes=0-0").send().await {
                if resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
                    supports_range = true;
                    final_url = resp.url().to_string();
                    let headers = resp.headers();
                    if total_size.is_none() {
                        total_size = headers
                            .get(CONTENT_RANGE)
                            .and_then(|v| v.to_str().ok())
                            .and_then(parse_content_range_total);
                    }
                    if content_disposition.is_none() {
                        content_disposition = headers
                            .get(CONTENT_DISPOSITION)
                            .and_then(|v| v.to_str().ok())
                            .map(|s| s.to_string());
                    }
                    if content_type.is_none() {
                        content_type = headers
                            .get(CONTENT_TYPE)
                            .and_then(|v| v.to_str().ok())
                            .map(|s| s.to_string());
                    }
                } else if resp.status().is_success() && total_size.is_none() {
                    final_url = resp.url().to_string();
                    let headers = resp.headers();
                    total_size = headers
                        .get(CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.parse::<u64>().ok());
                }
            }
        }

        let filename = extract_filename(&final_url, content_disposition.as_deref());
        let category = Category::from_filename(&filename);

        Ok(UrlProbeResult {
            url: final_url,
            filename,
            total_size,
            supports_range,
            content_type,
            category,
        })
    }

    pub async fn add_download(
        self: &Arc<Self>,
        url: String,
        save_dir: Option<String>,
        filename: Option<String>,
        threads: Option<usize>,
        start_now: bool,
    ) -> Result<DownloadItem> {
        let settings = self.settings.read().await.clone();
        let probe = self.probe_url(&url).await.unwrap_or_else(|_| UrlProbeResult {
            url: url.clone(),
            filename: extract_filename(&url, None),
            total_size: None,
            supports_range: false,
            content_type: None,
            category: Category::General,
        });

        let final_name = filename
            .filter(|f| !f.trim().is_empty())
            .map(|f| sanitize_filename(&f))
            .unwrap_or(probe.filename);
        let category = Category::from_filename(&final_name);
        let final_dir = resolve_save_dir(
            &settings.default_save_dir,
            save_dir,
            category,
            settings.organize_by_category,
        );

        let requested_threads = threads.unwrap_or(settings.default_threads).clamp(1, 32);
        let actual_threads = if probe.supports_range {
            requested_threads
        } else {
            1
        };

        let chunks = match (probe.total_size, probe.supports_range) {
            (Some(total), true) => build_chunks(total, actual_threads),
            (Some(total), false) => build_chunks(total, 1),
            (None, _) => vec![],
        };

        let item = DownloadItem {
            id: Uuid::new_v4().to_string(),
            url: probe.url,
            filename: final_name,
            save_dir: final_dir,
            category,
            total_size: probe.total_size,
            downloaded_size: 0,
            status: DownloadStatus::Paused,
            supports_range: probe.supports_range,
            threads: actual_threads,
            speed_bps: 0,
            eta_seconds: None,
            error_message: None,
            chunks,
            queue_name: "Main Download Queue".to_string(),
            created_at: Utc::now(),
            completed_at: None,
            sha256: None,
        };

        self.db.upsert_download(&item)?;
        self.items.write().await.insert(item.id.clone(), item.clone());
        let _ = self.events.send(DownloadEvent::Added { item: item.clone() });

        if start_now {
            self.start_download(item.id.clone()).await?;
        }

        Ok(self.items.read().await.get(&item.id).cloned().unwrap_or(item))
    }

    pub async fn start_download(self: &Arc<Self>, id: String) -> Result<()> {
        {
            let cancels = self.active_cancels.lock().await;
            if cancels.contains_key(&id) {
                return Ok(());
            }
        }

        let mut item = {
            let map = self.items.read().await;
            map.get(&id)
                .cloned()
                .ok_or_else(|| anyhow!("Download not found: {id}"))?
        };

        if item.status == DownloadStatus::Completed {
            return Ok(());
        }

        item.status = DownloadStatus::Downloading;
        item.error_message = None;
        self.db.upsert_download(&item)?;
        self.items.write().await.insert(id.clone(), item.clone());
        let _ = self.events.send(DownloadEvent::Updated { item: item.clone() });

        let (cancel_tx, cancel_rx) = watch::channel(false);
        self.active_cancels.lock().await.insert(id.clone(), cancel_tx);

        if crate::media::is_media_page_url(&item.url) {
            let (format_id, is_audio_only) = {
                let specs = self.media_specs.lock().await;
                specs.get(&id).cloned().unwrap_or_else(|| {
                    if item.category == Category::Music {
                        ("ba/b".to_string(), true)
                    } else {
                        ("bv*+ba/b".to_string(), false)
                    }
                })
            };
            let existing_stem = {
                let s = sanitize_filename(&item.filename);
                let s = s
                    .strip_suffix(".mp4")
                    .or_else(|| s.strip_suffix(".mp3"))
                    .unwrap_or(&s)
                    .to_string();
                if s.is_empty() || s == "video" || s.contains('\u{FFFD}') {
                    None
                } else {
                    Some(s)
                }
            };
            let dir_path = PathBuf::from(&item.save_dir);
            let manager = Arc::clone(self);
            tokio::spawn(async move {
                manager
                    .run_media_download_task(
                        id,
                        item.url,
                        format_id,
                        is_audio_only,
                        dir_path,
                        existing_stem,
                        cancel_rx,
                    )
                    .await;
            });
            return Ok(());
        }

        let manager = Arc::clone(self);
        tokio::spawn(async move {
            let res = Arc::clone(&manager)
                .run_download_task(id.clone(), cancel_rx)
                .await;
            manager.active_cancels.lock().await.remove(&id);

            if let Err(err) = res {
                let mut map = manager.items.write().await;
                if let Some(item) = map.get_mut(&id) {
                    item.status = DownloadStatus::Error;
                    item.speed_bps = 0;
                    item.eta_seconds = None;
                    item.error_message = Some(err.to_string());
                    let _ = manager.db.upsert_download(item);
                    let _ = manager.events.send(DownloadEvent::Updated { item: item.clone() });
                }
            }
        });

        Ok(())
    }

    pub async fn pause_download(&self, id: &str) -> Result<()> {
        if let Some(tx) = self.active_cancels.lock().await.remove(id) {
            let _ = tx.send(true);
        }
        let mut map = self.items.write().await;
        if let Some(item) = map.get_mut(id) {
            if item.status == DownloadStatus::Downloading || item.status == DownloadStatus::Queued {
                item.status = DownloadStatus::Paused;
                item.speed_bps = 0;
                item.eta_seconds = None;
                self.db.upsert_download(item)?;
                let _ = self.events.send(DownloadEvent::Updated { item: item.clone() });
            }
        }
        Ok(())
    }

    pub async fn remove_download(&self, id: &str, delete_file: bool) -> Result<()> {
        if let Some(tx) = self.active_cancels.lock().await.remove(id) {
            let _ = tx.send(true);
        }
        self.media_specs.lock().await.remove(id);
        let removed = self.items.write().await.remove(id);
        self.db.delete_download(id)?;

        if delete_file {
            if let Some(item) = removed {
                let part_path = Path::new(&item.save_dir).join(format!("{}{}", item.filename, PART_SUFFIX));
                let final_path = Path::new(&item.save_dir).join(&item.filename);
                let _ = std::fs::remove_file(part_path);
                let _ = std::fs::remove_file(final_path);
            }
        }

        let _ = self.events.send(DownloadEvent::Removed { id: id.to_string() });
        Ok(())
    }

    async fn run_download_task(
        self: Arc<Self>,
        id: String,
        mut cancel_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let item = {
            let map = self.items.read().await;
            map.get(&id)
                .cloned()
                .ok_or_else(|| anyhow!("Download missing"))?
        };

        let save_dir = PathBuf::from(&item.save_dir);
        std::fs::create_dir_all(&save_dir).context("Failed to create download directory")?;

        let part_path = save_dir.join(format!("{}{}", item.filename, PART_SUFFIX));
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&part_path)
            .context("Failed to open .part file")?;

        if let Some(total) = item.total_size {
            if file.metadata()?.len() < total {
                enable_sparse_file(&file);
                file.set_len(total)?;
            }
        }

        let file = Arc::new(file);

        // Single-stream fallback when total_size is unknown or chunks are empty
        if item.chunks.is_empty() {
            let resp = self
                .client
                .get(&item.url)
                .send()
                .await?
                .error_for_status()?;
            let mut stream = resp.bytes_stream();
            let mut offset = 0u64;
            let mut last_tick = Instant::now();
            let mut bytes_since_tick = 0u64;

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            return Ok(());
                        }
                    }
                    chunk_opt = stream.next() => {
                        match chunk_opt {
                            Some(Ok(bytes)) => {
                                write_at_offset(&file, offset, &bytes)?;
                                offset += bytes.len() as u64;
                                bytes_since_tick += bytes.len() as u64;

                                if last_tick.elapsed() >= Duration::from_millis(250) {
                                    let secs = last_tick.elapsed().as_secs_f64().max(0.001);
                                    let speed = (bytes_since_tick as f64 / secs) as u64;
                                    bytes_since_tick = 0;
                                    last_tick = Instant::now();

                                    let mut map = self.items.write().await;
                                    if let Some(it) = map.get_mut(&id) {
                                        it.downloaded_size = offset;
                                        it.speed_bps = speed;
                                        let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                                    }
                                }
                            }
                            Some(Err(e)) => return Err(e.into()),
                            None => break,
                        }
                    }
                }
            }

            drop(file);
            return self.finalize_download(&id, &part_path, &save_dir, &item.filename, offset).await;
        }

        // Multi-threaded chunked download
        let shared_chunks: Vec<Arc<AtomicU64>> = item
            .chunks
            .iter()
            .map(|c| Arc::new(AtomicU64::new(c.downloaded)))
            .collect();

        let mut handles = Vec::new();
        for (idx, chunk) in item.chunks.iter().enumerate() {
            if chunk.completed || chunk.downloaded >= chunk.total_bytes() {
                continue;
            }

            let client = self.client.clone();
            let url = item.url.clone();
            let file_ref = Arc::clone(&file);
            let progress = Arc::clone(&shared_chunks[idx]);
            let mut rx = cancel_rx.clone();
            let start = chunk.start;
            let end = chunk.end;
            let speed_limit_ref = Arc::clone(&self.speed_limit_kbps);
            let thread_count = item.chunks.len().max(1) as u64;

            let handle = tokio::spawn(async move {
                let mut attempt = 0u32;
                loop {
                    let mut current_downloaded = progress.load(Ordering::Relaxed);
                    let range_start = start + current_downloaded;
                    if range_start > end {
                        return Ok::<(), anyhow::Error>(());
                    }

                    let res: Result<(), anyhow::Error> = async {
                        let resp = client
                            .get(&url)
                            .header(RANGE, format!("bytes={range_start}-{end}"))
                            .send()
                            .await?
                            .error_for_status()?;

                        let mut stream = resp.bytes_stream();
                        let mut window_start = Instant::now();
                        let mut window_bytes = 0u64;
                        let mut write_buf = Vec::with_capacity(WRITE_BUF_CAPACITY);

                        loop {
                            tokio::select! {
                                _ = rx.changed() => {
                                    if *rx.borrow() {
                                        flush_chunk_buf(&file_ref, start, &mut current_downloaded, &progress, &mut write_buf)?;
                                        return Ok(());
                                    }
                                }
                                next_bytes = stream.next() => {
                                    match next_bytes {
                                        Some(Ok(bytes)) => {
                                            write_buf.extend_from_slice(&bytes);
                                            if write_buf.len() >= WRITE_BUF_CAPACITY {
                                                flush_chunk_buf(&file_ref, start, &mut current_downloaded, &progress, &mut write_buf)?;
                                            }
                                            window_bytes += bytes.len() as u64;

                                            // Speed limiter (per-thread share of global limit)
                                            let limit_kbps = speed_limit_ref.load(Ordering::Relaxed);
                                            apply_per_thread_limit(
                                                limit_kbps,
                                                thread_count,
                                                &mut window_start,
                                                &mut window_bytes,
                                            )
                                            .await;
                                        }
                                        Some(Err(e)) => {
                                            let _ = flush_chunk_buf(&file_ref, start, &mut current_downloaded, &progress, &mut write_buf);
                                            return Err(e.into());
                                        }
                                        None => {
                                            flush_chunk_buf(&file_ref, start, &mut current_downloaded, &progress, &mut write_buf)?;
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        Ok(())
                    }
                    .await;

                    match res {
                        Ok(()) => return Ok(()),
                        Err(e) => {
                            if *rx.borrow() {
                                return Ok(());
                            }
                            if is_non_retryable_http_error(&e) {
                                return Err(e);
                            }
                            attempt += 1;
                            if attempt >= 5 {
                                return Err(e);
                            }
                            tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
                        }
                    }
                }
            });
            handles.push(handle);
        }

        // Progress reporter loop
        let mut last_total = item.downloaded_size;
        let mut last_tick = Instant::now();
        let mut db_tick = Instant::now();
        let mut smoothed_speed: f64 = 0.0;

        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;

            if *cancel_rx.borrow() {
                break;
            }

            let all_finished = handles.iter().all(|h| h.is_finished());
            let mut total_downloaded = 0u64;
            let mut updated_chunks = item.chunks.clone();

            for (i, c) in updated_chunks.iter_mut().enumerate() {
                let d = shared_chunks[i].load(Ordering::Relaxed).min(c.total_bytes());
                c.downloaded = d;
                c.completed = d >= c.total_bytes();
                total_downloaded += d;
            }

            let elapsed = last_tick.elapsed().as_secs_f64().max(0.001);
            let delta = total_downloaded.saturating_sub(last_total);
            let instant_speed = delta as f64 / elapsed;
            smoothed_speed = if smoothed_speed == 0.0 {
                instant_speed
            } else {
                smoothed_speed * 0.65 + instant_speed * 0.35
            };
            let speed_bps = smoothed_speed as u64;
            last_total = total_downloaded;
            last_tick = Instant::now();

            let eta_seconds = item.total_size.and_then(|total| {
                if speed_bps > 0 && total > total_downloaded {
                    Some((total - total_downloaded) / speed_bps)
                } else {
                    None
                }
            });

            {
                let mut map = self.items.write().await;
                if let Some(it) = map.get_mut(&id) {
                    if it.status != DownloadStatus::Downloading {
                        break;
                    }
                    it.downloaded_size = total_downloaded;
                    it.chunks = updated_chunks;
                    it.speed_bps = speed_bps;
                    it.eta_seconds = eta_seconds;

                    if db_tick.elapsed() >= Duration::from_secs(1) {
                        let _ = self.db.upsert_download(it);
                        db_tick = Instant::now();
                    }
                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                }
            }

            if all_finished {
                break;
            }
        }

        // Check if any worker errored
        for handle in handles {
            if let Ok(Err(e)) = handle.await {
                return Err(e);
            }
        }

        if *cancel_rx.borrow() {
            // Save final paused chunk state
            let mut map = self.items.write().await;
            if let Some(it) = map.get_mut(&id) {
                let mut total_downloaded = 0u64;
                for (i, c) in it.chunks.iter_mut().enumerate() {
                    let d = shared_chunks[i].load(Ordering::Relaxed).min(c.total_bytes());
                    c.downloaded = d;
                    c.completed = d >= c.total_bytes();
                    total_downloaded += d;
                }
                it.downloaded_size = total_downloaded;
                it.speed_bps = 0;
                it.eta_seconds = None;
                let _ = self.db.upsert_download(it);
                let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
            }
            return Ok(());
        }

        drop(file);
        let final_downloaded: u64 = shared_chunks.iter().map(|a| a.load(Ordering::Relaxed)).sum();
        self.finalize_download(&id, &part_path, &save_dir, &item.filename, final_downloaded)
            .await
    }

    async fn finalize_download(
        &self,
        id: &str,
        part_path: &Path,
        save_dir: &Path,
        filename: &str,
        final_downloaded: u64,
    ) -> Result<()> {
        let target_path = unique_target_path(save_dir, filename);
        std::fs::rename(part_path, &target_path).context("Failed to finalize downloaded file")?;

        let final_name = target_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(filename)
            .to_string();

        // Compute SHA-256 in blocking pool for files under 512MB
        let sha_path = target_path.clone();
        let sha256 = tokio::task::spawn_blocking(move || compute_sha256(&sha_path))
            .await
            .ok()
            .flatten();

        let mut map = self.items.write().await;
        if let Some(it) = map.get_mut(id) {
            it.filename = final_name;
            it.downloaded_size = final_downloaded;
            if it.total_size.is_none() {
                it.total_size = Some(final_downloaded);
            }
            for c in &mut it.chunks {
                c.downloaded = c.total_bytes();
                c.completed = true;
            }
            it.status = DownloadStatus::Completed;
            it.speed_bps = 0;
            it.eta_seconds = Some(0);
            it.completed_at = Some(Utc::now());
            it.sha256 = sha256;
            self.db.upsert_download(it)?;
            let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
        }

        Ok(())
    }

    pub async fn add_media_download(
        self: &Arc<Self>,
        url: String,
        format_id: String,
        is_audio_only: bool,
        save_dir: Option<String>,
        title: Option<String>,
    ) -> Result<DownloadItem> {
        let settings = self.settings.read().await.clone();
        let category = if is_audio_only {
            Category::Music
        } else {
            Category::Video
        };
        let final_dir = resolve_save_dir(
            &settings.default_save_dir,
            save_dir,
            category,
            settings.organize_by_category,
        );

        let ext = if is_audio_only { "mp3" } else { "mp4" };
        let clean_title = title.filter(|t| !t.trim().is_empty());
        let custom_stem = clean_title.map(|raw| {
            let s = sanitize_filename(&raw);
            s.strip_suffix(".mp4")
                .or_else(|| s.strip_suffix(".mp3"))
                .unwrap_or(&s)
                .to_string()
        });
        let final_name = match &custom_stem {
            Some(stem) => format!("{stem}.{ext}"),
            None => format!("video.{ext}"),
        };

        let item = DownloadItem {
            id: Uuid::new_v4().to_string(),
            url: url.clone(),
            filename: final_name,
            save_dir: final_dir.clone(),
            category,
            total_size: None,
            downloaded_size: 0,
            status: DownloadStatus::Downloading,
            supports_range: false,
            threads: settings.default_threads.clamp(1, 32),
            speed_bps: 0,
            eta_seconds: None,
            error_message: None,
            chunks: vec![],
            queue_name: "Main Download Queue".to_string(),
            created_at: Utc::now(),
            completed_at: None,
            sha256: None,
        };

        self.db.upsert_download(&item)?;
        self.items.write().await.insert(item.id.clone(), item.clone());
        self.media_specs
            .lock()
            .await
            .insert(item.id.clone(), (format_id.clone(), is_audio_only));
        let _ = self.events.send(DownloadEvent::Added { item: item.clone() });

        let (cancel_tx, cancel_rx) = watch::channel(false);
        self.active_cancels
            .lock()
            .await
            .insert(item.id.clone(), cancel_tx);

        let manager = Arc::clone(self);
        let id = item.id.clone();
        let dir_path = PathBuf::from(&final_dir);
        tokio::spawn(async move {
            manager
                .run_media_download_task(
                    id,
                    url,
                    format_id,
                    is_audio_only,
                    dir_path,
                    custom_stem,
                    cancel_rx,
                )
                .await;
        });

        Ok(item)
    }

    async fn mark_media_error(&self, id: &str, err_msg: String) {
        let mut map = self.items.write().await;
        if let Some(it) = map.get_mut(id) {
            it.status = DownloadStatus::Error;
            it.speed_bps = 0;
            it.eta_seconds = None;
            it.error_message = Some(err_msg);
            let _ = self.db.upsert_download(it);
            let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
        }
    }

    async fn run_media_download_task(
        self: Arc<Self>,
        id: String,
        url: String,
        format_id: String,
        is_audio_only: bool,
        dir_path: PathBuf,
        custom_stem: Option<String>,
        mut cancel_rx: watch::Receiver<bool>,
    ) {
        let _ = std::fs::create_dir_all(&dir_path);

        let ytdlp = match crate::media::ensure_binary("yt-dlp").await {
            Ok(p) => p,
            Err(e) => {
                self.active_cancels.lock().await.remove(&id);
                self.mark_media_error(&id, e.to_string()).await;
                return;
            }
        };
        let ffmpeg_path = crate::media::ensure_binary("ffmpeg").await.ok();
        let ext = if is_audio_only { "mp3" } else { "mp4" };

        let resolved_plan = match crate::media::resolve_media_streams(&url, &format_id, is_audio_only).await {
            Ok(plan) => {
                if custom_stem.is_none() {
                    let clean = sanitize_filename(&plan.title);
                    let mut map = self.items.write().await;
                    if let Some(it) = map.get_mut(&id) {
                        it.filename = format!("{clean}.{ext}");
                        let _ = self.db.upsert_download(it);
                        let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                    }
                }
                Some(plan)
            }
            Err(e) => {
                tracing::warn!("resolve_media_streams failed ({e}), falling back to yt-dlp");
                None
            }
        };

        if *cancel_rx.borrow() {
            self.active_cancels.lock().await.remove(&id);
            return;
        }

        if let Some(plan) = &resolved_plan {
            if plan.can_direct_multithread {
                let stem = custom_stem
                    .clone()
                    .unwrap_or_else(|| sanitize_filename(&plan.title));
                let desired_filename = format!("{stem}.{ext}");
                match self
                    .try_direct_media_download(
                        &id,
                        plan,
                        is_audio_only,
                        &dir_path,
                        &desired_filename,
                        ffmpeg_path.as_deref(),
                        &mut cancel_rx,
                    )
                    .await
                {
                    Ok(DirectMediaOutcome::Completed) | Ok(DirectMediaOutcome::Cancelled) => {
                        self.active_cancels.lock().await.remove(&id);
                        return;
                    }
                    Err(e) => {
                        tracing::warn!("Direct multithread media download failed ({e}), falling back to yt-dlp");
                        crate::media::invalidate_media_cache(&url);
                    }
                }
            }
        }

        let resolved_stem = custom_stem.or_else(|| {
            resolved_plan
                .as_ref()
                .map(|p| sanitize_filename(&p.title))
        });

        self.run_ytdlp_fallback(
            &id,
            &ytdlp,
            ffmpeg_path.as_deref(),
            &url,
            &format_id,
            is_audio_only,
            &dir_path,
            resolved_stem.as_deref(),
            &mut cancel_rx,
        )
        .await;
        self.active_cancels.lock().await.remove(&id);
    }

    async fn try_direct_media_download(
        self: &Arc<Self>,
        id: &str,
        plan: &crate::media::ResolvedMediaPlan,
        is_audio_only: bool,
        dir_path: &Path,
        desired_filename: &str,
        ffmpeg_path: Option<&Path>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<DirectMediaOutcome> {
        const MEDIA_SUBRANGE_BYTES: u64 = 8 * 1024 * 1024;

        let needs_ffmpeg = is_audio_only
            || plan.streams.len() > 1
            || plan.streams.first().map(|s| s.ext.as_str()) != Some("mp4");
        if needs_ffmpeg && ffmpeg_path.is_none() {
            return Err(anyhow!("ffmpeg not available for remuxing"));
        }

        let settings = self.settings.read().await.clone();
        let requested_threads = settings.default_threads.clamp(1, 32);

        let stream_sizes: Vec<u64> = plan
            .streams
            .iter()
            .map(|s| s.filesize.unwrap_or(0))
            .collect();
        if stream_sizes.iter().any(|&sz| sz == 0) {
            return Err(anyhow!("Missing stream filesize"));
        }
        let total_bytes: u64 = stream_sizes.iter().sum();

        let thread_counts: Vec<usize> = if plan.streams.len() == 2 {
            let audio_threads = if stream_sizes[1] >= 2 * 1024 * 1024 {
                2
            } else {
                1
            };
            let video_threads = requested_threads.saturating_sub(audio_threads).max(1);
            vec![video_threads, audio_threads]
        } else {
            vec![requested_threads]
        };

        struct WorkerSpec {
            stream_url: String,
            headers: Vec<(HeaderName, HeaderValue)>,
            file_handle: Arc<File>,
            file_start: u64,
            file_end: u64,
            progress: Arc<AtomicU64>,
        }

        let mut part_paths = Vec::with_capacity(plan.streams.len());
        let mut combined_chunks = Vec::new();
        let mut shared_chunks = Vec::new();
        let mut worker_specs = Vec::new();
        let mut logical_offset = 0u64;
        let mut chunk_index = 0usize;

        for (s_idx, stream) in plan.streams.iter().enumerate() {
            let sz = stream_sizes[s_idx];
            let part_path = dir_path.join(format!(".openidm_{id}_s{s_idx}.{}.part", stream.ext));
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .read(true)
                .truncate(true)
                .open(&part_path)
                .context("Failed to create temp media part file")?;
            enable_sparse_file(&file);
            file.set_len(sz).context("Failed to pre-allocate temp media part file")?;
            let file_arc = Arc::new(file);
            part_paths.push(part_path);

            let mut hdrs = Vec::new();
            for (k, v) in &stream.http_headers {
                let lower = k.to_ascii_lowercase();
                if lower == "range" || lower == "host" {
                    continue;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    hdrs.push((hn, hv));
                }
            }

            let stream_chunks = build_chunks(sz, thread_counts[s_idx]);
            for sc in stream_chunks {
                let progress = Arc::new(AtomicU64::new(0));
                combined_chunks.push(ChunkState {
                    index: chunk_index,
                    start: logical_offset + sc.start,
                    end: logical_offset + sc.end,
                    downloaded: 0,
                    completed: false,
                });
                shared_chunks.push(Arc::clone(&progress));
                worker_specs.push(WorkerSpec {
                    stream_url: stream.url.clone(),
                    headers: hdrs.clone(),
                    file_handle: Arc::clone(&file_arc),
                    file_start: sc.start,
                    file_end: sc.end,
                    progress,
                });
                chunk_index += 1;
            }
            logical_offset += sz;
        }

        let thread_count_u64 = combined_chunks.len().max(1) as u64;
        {
            let mut map = self.items.write().await;
            if let Some(it) = map.get_mut(id) {
                it.total_size = Some(total_bytes);
                it.downloaded_size = 0;
                it.supports_range = true;
                it.threads = combined_chunks.len();
                it.chunks = combined_chunks.clone();
                let _ = self.db.upsert_download(it);
                let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
            }
        }

        let worker_failed = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(worker_specs.len());
        for spec in worker_specs {
            let client = self.client.clone();
            let mut rx = cancel_rx.clone();
            let speed_limit_ref = Arc::clone(&self.speed_limit_kbps);
            let worker_failed_flag = Arc::clone(&worker_failed);

            let handle = tokio::spawn(async move {
                let chunk_len = spec.file_end - spec.file_start + 1;
                let mut current_downloaded = 0u64;
                let mut window_start = Instant::now();
                let mut window_bytes = 0u64;
                let mut write_buf = Vec::with_capacity(WRITE_BUF_CAPACITY);

                while current_downloaded < chunk_len {
                    if *rx.borrow() || worker_failed_flag.load(Ordering::Relaxed) {
                        return Ok::<(), anyhow::Error>(());
                    }

                    let sub_end = (spec.file_start + current_downloaded + MEDIA_SUBRANGE_BYTES - 1)
                        .min(spec.file_end);
                    let mut attempt = 0u32;

                    loop {
                        if *rx.borrow() || worker_failed_flag.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                        let req_start = spec.file_start + current_downloaded;
                        if req_start > sub_end {
                            break;
                        }

                        let res: Result<(), anyhow::Error> = async {
                            let mut req = client.get(&spec.stream_url);
                            for (hk, hv) in &spec.headers {
                                req = req.header(hk, hv);
                            }
                            let resp = req
                                .header(RANGE, format!("bytes={req_start}-{sub_end}"))
                                .send()
                                .await?
                                .error_for_status()?;

                            let mut stream = resp.bytes_stream();
                            loop {
                                tokio::select! {
                                    _ = rx.changed() => {
                                        if *rx.borrow() {
                                            flush_chunk_buf(&spec.file_handle, spec.file_start, &mut current_downloaded, &spec.progress, &mut write_buf)?;
                                            return Ok(());
                                        }
                                    }
                                    next_bytes = stream.next() => {
                                        match next_bytes {
                                            Some(Ok(bytes)) => {
                                                let total_pending = current_downloaded + write_buf.len() as u64;
                                                let remaining = chunk_len.saturating_sub(total_pending) as usize;
                                                let slice = if bytes.len() > remaining {
                                                    &bytes[..remaining]
                                                } else {
                                                    &bytes[..]
                                                };
                                                write_buf.extend_from_slice(slice);
                                                if write_buf.len() >= WRITE_BUF_CAPACITY {
                                                    flush_chunk_buf(&spec.file_handle, spec.file_start, &mut current_downloaded, &spec.progress, &mut write_buf)?;
                                                }
                                                window_bytes += slice.len() as u64;

                                                let limit_kbps = speed_limit_ref.load(Ordering::Relaxed);
                                                apply_per_thread_limit(
                                                    limit_kbps,
                                                    thread_count_u64,
                                                    &mut window_start,
                                                    &mut window_bytes,
                                                )
                                                .await;
                                            }
                                            Some(Err(e)) => {
                                                let _ = flush_chunk_buf(&spec.file_handle, spec.file_start, &mut current_downloaded, &spec.progress, &mut write_buf);
                                                return Err(e.into());
                                            }
                                            None => {
                                                flush_chunk_buf(&spec.file_handle, spec.file_start, &mut current_downloaded, &spec.progress, &mut write_buf)?;
                                                break;
                                            }
                                        }
                                    }
                                }
                            }
                            Ok(())
                        }
                        .await;

                        match res {
                            Ok(()) => break,
                            Err(e) => {
                                if *rx.borrow() {
                                    return Ok(());
                                }
                                if is_non_retryable_http_error(&e) {
                                    worker_failed_flag.store(true, Ordering::Relaxed);
                                    return Err(e);
                                }
                                attempt += 1;
                                if attempt >= 5 {
                                    worker_failed_flag.store(true, Ordering::Relaxed);
                                    return Err(e);
                                }
                                tokio::time::sleep(Duration::from_millis(500 * attempt as u64)).await;
                            }
                        }
                    }
                }
                Ok(())
            });
            handles.push(handle);
        }

        let mut last_total = 0u64;
        let mut last_tick = Instant::now();
        let mut db_tick = Instant::now();
        let mut smoothed_speed: f64 = 0.0;

        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;

            if *cancel_rx.borrow() || worker_failed.load(Ordering::Relaxed) {
                break;
            }

            let all_finished = handles.iter().all(|h| h.is_finished());
            let mut total_downloaded = 0u64;
            let mut updated_chunks = combined_chunks.clone();

            for (i, c) in updated_chunks.iter_mut().enumerate() {
                let d = shared_chunks[i].load(Ordering::Relaxed).min(c.total_bytes());
                c.downloaded = d;
                c.completed = d >= c.total_bytes();
                total_downloaded += d;
            }

            let elapsed = last_tick.elapsed().as_secs_f64().max(0.001);
            let delta = total_downloaded.saturating_sub(last_total);
            let instant_speed = delta as f64 / elapsed;
            smoothed_speed = if smoothed_speed == 0.0 {
                instant_speed
            } else {
                smoothed_speed * 0.65 + instant_speed * 0.35
            };
            let speed_bps = smoothed_speed as u64;
            last_total = total_downloaded;
            last_tick = Instant::now();

            let eta_seconds = if speed_bps > 0 && total_bytes > total_downloaded {
                Some((total_bytes - total_downloaded) / speed_bps)
            } else {
                None
            };

            {
                let mut map = self.items.write().await;
                if let Some(it) = map.get_mut(id) {
                    if it.status != DownloadStatus::Downloading {
                        break;
                    }
                    it.downloaded_size = total_downloaded;
                    it.chunks = updated_chunks;
                    it.speed_bps = speed_bps;
                    it.eta_seconds = eta_seconds;

                    if db_tick.elapsed() >= Duration::from_secs(1) {
                        let _ = self.db.upsert_download(it);
                        db_tick = Instant::now();
                    }
                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                }
            }

            if all_finished {
                break;
            }
        }

        if *cancel_rx.borrow() {
            for h in handles {
                h.abort();
            }
            cleanup_part_files(&part_paths);
            return Ok(DirectMediaOutcome::Cancelled);
        }

        if worker_failed.load(Ordering::Relaxed) {
            for h in &handles {
                h.abort();
            }
            let mut first_err = None;
            for h in handles {
                if let Ok(Err(e)) = h.await {
                    first_err = Some(e);
                    break;
                }
            }
            cleanup_part_files(&part_paths);
            return Err(first_err.unwrap_or_else(|| anyhow!("Direct media worker failed")));
        }

        for h in handles {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    cleanup_part_files(&part_paths);
                    return Err(e);
                }
                Err(e) => {
                    cleanup_part_files(&part_paths);
                    return Err(anyhow!("Media worker panicked: {e}"));
                }
            }
        }

        let target_path = unique_target_path(dir_path, desired_filename);
        let remux_res = remux_media_streams(
            ffmpeg_path,
            &part_paths,
            &plan.streams,
            is_audio_only,
            &target_path,
        )
        .await;
        cleanup_part_files(&part_paths);
        remux_res?;

        let final_len = std::fs::metadata(&target_path)
            .map(|m| m.len())
            .unwrap_or(total_bytes);
        let final_name = target_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(desired_filename)
            .to_string();

        let mut map = self.items.write().await;
        if let Some(it) = map.get_mut(id) {
            it.filename = final_name;
            it.total_size = Some(final_len);
            it.downloaded_size = final_len;
            for c in &mut it.chunks {
                c.downloaded = c.total_bytes();
                c.completed = true;
            }
            it.status = DownloadStatus::Completed;
            it.speed_bps = 0;
            it.eta_seconds = Some(0);
            it.completed_at = Some(Utc::now());
            let _ = self.db.upsert_download(it);
            let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
        }

        Ok(DirectMediaOutcome::Completed)
    }

    async fn run_ytdlp_fallback(
        self: &Arc<Self>,
        id: &str,
        ytdlp: &Path,
        ffmpeg_path: Option<&Path>,
        url: &str,
        format_id: &str,
        is_audio_only: bool,
        dir_path: &Path,
        resolved_stem: Option<&str>,
        cancel_rx: &mut watch::Receiver<bool>,
    ) {
        use std::process::Stdio;
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::process::Command;

        let ext = if is_audio_only { "mp3" } else { "mp4" };
        let has_resolved_stem = resolved_stem.is_some();
        let output_template = match resolved_stem {
            Some(stem) => {
                let unique = unique_target_path(dir_path, &format!("{stem}.{ext}"));
                let unique_stem = unique
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or(stem);
                dir_path.join(format!("{unique_stem}.%(ext)s"))
            }
            None => dir_path.join("%(title)s.%(ext)s"),
        };

        let upgraded_format = crate::media::upgrade_media_format_selector(format_id, is_audio_only);
        let mut cmd = Command::new(ytdlp);
        cmd.args([
            "--newline",
            "--no-playlist",
            "--no-warnings",
            "--no-simulate",
            "--progress",
            "--progress-delta",
            "0.25",
            "--force-overwrites",
            "--windows-filenames",
            "-N",
            "16",
            "--http-chunk-size",
            "10M",
            "--retries",
            "10",
            "--fragment-retries",
            "10",
            "--buffer-size",
            "64K",
            "--print",
            "pre_process:OPENIDM_TITLE|%(title)j",
            "--print",
            "after_move:OPENIDM_FILE|%(filepath)j",
            "--progress-template",
            "OPENIDM|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|%(progress.total_bytes_estimate)s|%(progress.speed)s|%(progress.eta)s",
            "-f",
            &upgraded_format,
        ]);

        if is_audio_only {
            cmd.args(["-x", "--audio-format", "mp3"]);
        } else {
            cmd.args(["--merge-output-format", "mp4"]);
        }

        if let Some(ffmpeg) = ffmpeg_path {
            cmd.args(["--ffmpeg-location", &ffmpeg.to_string_lossy()]);
        }
        if crate::media::find_binary("node").is_some() {
            cmd.args(["--js-runtimes", "node"]);
        }

        cmd.args(["-o", &output_template.to_string_lossy(), url]);
        cmd.env("PYTHONIOENCODING", "utf-8")
            .env("PYTHONUTF8", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        #[cfg(windows)]
        cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW

        let spawn_res = cmd.spawn();
        match spawn_res {
            Ok(mut child) => {
                let stderr_task = child.stderr.take().map(|err_pipe| {
                    tokio::spawn(async move {
                        let mut reader = BufReader::new(err_pipe);
                        let mut collected = Vec::new();
                        let mut buf = Vec::new();
                        loop {
                            buf.clear();
                            match reader.read_until(b'\n', &mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {
                                    let l = String::from_utf8_lossy(&buf)
                                        .trim_end_matches(&['\r', '\n'][..])
                                        .to_string();
                                    if !l.is_empty() {
                                        collected.push(l);
                                        if collected.len() > 8 {
                                            collected.remove(0);
                                        }
                                    }
                                }
                            }
                        }
                        collected.join(" | ")
                    })
                });

                let mut detected_final_path: Option<PathBuf> = None;
                let mut smoothed_speed: f64 = 0.0;

                let stdout = child.stdout.take();
                if let Some(out) = stdout {
                    let mut reader = BufReader::new(out);
                    let mut buf = Vec::new();
                    loop {
                        buf.clear();
                        tokio::select! {
                            _ = cancel_rx.changed() => {
                                if *cancel_rx.borrow() {
                                    let _ = child.kill().await;
                                    break;
                                }
                            }
                            read_res = reader.read_until(b'\n', &mut buf) => {
                                match read_res {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {
                                        let line = String::from_utf8_lossy(&buf);
                                        let line = line.trim_end_matches(&['\r', '\n'][..]);
                                        if let Some(raw_title) = line.strip_prefix("OPENIDM_TITLE|") {
                                            let t = parse_ytdlp_printed_field(raw_title);
                                            if !t.is_empty() && !has_resolved_stem {
                                                let new_name = format!("{}.{ext}", sanitize_filename(&t));
                                                let mut map = self.items.write().await;
                                                if let Some(it) = map.get_mut(id) {
                                                    it.filename = new_name;
                                                    let _ = self.db.upsert_download(it);
                                                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                                                }
                                            }
                                        } else if let Some(fp) = line.strip_prefix("OPENIDM_FILE|") {
                                            let decoded = parse_ytdlp_printed_field(fp);
                                            let p = PathBuf::from(decoded.trim());
                                            if let Some(fname) = p.file_name().and_then(|n| n.to_str()) {
                                                let mut map = self.items.write().await;
                                                if let Some(it) = map.get_mut(id) {
                                                    it.filename = fname.to_string();
                                                    let _ = self.db.upsert_download(it);
                                                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                                                }
                                            }
                                            detected_final_path = Some(p);
                                        } else if let Some(rest) = line.strip_prefix("OPENIDM|") {
                                            let parts: Vec<&str> = rest.split('|').collect();
                                            if parts.len() >= 5 {
                                                let dl = parts[0].trim().parse::<f64>().unwrap_or(0.0) as u64;
                                                let total = parts[1]
                                                    .trim()
                                                    .parse::<f64>()
                                                    .ok()
                                                    .or_else(|| parts[2].trim().parse::<f64>().ok())
                                                    .map(|v| v as u64);
                                                let raw_speed = parts[3].trim().parse::<f64>().unwrap_or(0.0);
                                                smoothed_speed = if smoothed_speed == 0.0 {
                                                    raw_speed
                                                } else {
                                                    smoothed_speed * 0.65 + raw_speed * 0.35
                                                };
                                                let speed = smoothed_speed as u64;
                                                let eta = parts[4].trim().parse::<f64>().ok().map(|v| v as u64);

                                                let mut map = self.items.write().await;
                                                if let Some(it) = map.get_mut(id) {
                                                    it.downloaded_size = dl;
                                                    if total.is_some() {
                                                        it.total_size = total;
                                                    }
                                                    it.speed_bps = speed;
                                                    it.eta_seconds = eta;
                                                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                let status = child.wait().await;
                let stderr_msg = match stderr_task {
                    Some(t) => t.await.unwrap_or_default(),
                    None => String::new(),
                };

                if *cancel_rx.borrow() {
                    return;
                }

                let mut map = self.items.write().await;
                if let Some(it) = map.get_mut(id) {
                    if status.map(|s| s.success()).unwrap_or(false) {
                        let final_path = detected_final_path.unwrap_or_else(|| dir_path.join(&it.filename));
                        if let Ok(meta) = std::fs::metadata(&final_path) {
                            it.total_size = Some(meta.len());
                            it.downloaded_size = meta.len();
                        }
                        it.status = DownloadStatus::Completed;
                        it.speed_bps = 0;
                        it.eta_seconds = Some(0);
                        it.completed_at = Some(Utc::now());
                    } else {
                        it.status = DownloadStatus::Error;
                        it.speed_bps = 0;
                        it.error_message = Some(if stderr_msg.is_empty() {
                            "yt-dlp exited with an error".to_string()
                        } else {
                            stderr_msg
                        });
                    }
                    let _ = self.db.upsert_download(it);
                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                }
            }
            Err(e) => {
                self.mark_media_error(id, format!("Failed to launch yt-dlp: {e}"))
                    .await;
            }
        }
    }
}

enum DirectMediaOutcome {
    Completed,
    Cancelled,
}

async fn apply_per_thread_limit(
    limit_kbps: u64,
    thread_count: u64,
    window_start: &mut Instant,
    window_bytes: &mut u64,
) {
    if limit_kbps == 0 {
        return;
    }
    let per_thread_bps = (limit_kbps * 1024) / thread_count.max(1);
    if per_thread_bps == 0 {
        return;
    }
    let expected = Duration::from_secs_f64(*window_bytes as f64 / per_thread_bps as f64);
    let elapsed = window_start.elapsed();
    if expected > elapsed {
        tokio::time::sleep(expected - elapsed).await;
    }
    if window_start.elapsed() >= Duration::from_secs(1) {
        *window_start = Instant::now();
        *window_bytes = 0;
    }
}

fn cleanup_part_files(paths: &[PathBuf]) {
    for p in paths {
        let _ = std::fs::remove_file(p);
    }
}

fn parse_ytdlp_printed_field(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('"') {
        if let Ok(decoded) = serde_json::from_str::<String>(trimmed) {
            return decoded;
        }
    }
    trimmed.to_string()
}

async fn remux_media_streams(
    ffmpeg_path: Option<&Path>,
    part_paths: &[PathBuf],
    streams: &[crate::media::ResolvedMediaStream],
    is_audio_only: bool,
    target_path: &Path,
) -> Result<()> {
    use std::process::Stdio;
    use tokio::process::Command;

    if !is_audio_only && part_paths.len() == 1 && streams[0].ext == "mp4" {
        std::fs::rename(&part_paths[0], target_path)
            .context("Failed to finalize direct mp4 media file")?;
        return Ok(());
    }

    let ffmpeg = ffmpeg_path.ok_or_else(|| anyhow!("ffmpeg not found for media remuxing"))?;
    let mut cmd = Command::new(ffmpeg);
    cmd.arg("-y");
    for p in part_paths {
        cmd.arg("-i").arg(p);
    }

    if is_audio_only {
        cmd.args(["-vn", "-c:a", "libmp3lame", "-q:a", "2"]);
    } else if part_paths.len() == 2 {
        let s0_mp4 = streams[0].ext == "mp4";
        let s1_aac = streams[1].ext == "m4a" || streams[1].ext == "mp4";
        if s0_mp4 && s1_aac {
            cmd.args(["-c", "copy", "-movflags", "+faststart"]);
        } else {
            cmd.args(["-c:v", "copy", "-c:a", "aac", "-b:a", "192k", "-movflags", "+faststart"]);
        }
    } else {
        cmd.args(["-c", "copy", "-movflags", "+faststart"]);
    }

    cmd.arg(target_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    #[cfg(windows)]
    cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW

    let output = cmd.output().await.context("Failed to run ffmpeg remux")?;
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow!("ffmpeg remux failed: {}", err.trim()));
    }
    Ok(())
}

fn compute_sha256(path: &Path) -> Option<String> {
    let meta = std::fs::metadata(path).ok()?;
    if meta.len() > 512 * 1024 * 1024 {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 65536];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Some(hex::encode(hasher.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_ytdlp_printed_field() {
        assert_eq!(
            parse_ytdlp_printed_field(
                r#""GPU vs TPU: V\u00ec Sao NVIDIA Kh\u00f4ng Th\u1ec3 B\u1eaft K\u1ecbp Google?""#
            ),
            "GPU vs TPU: Vì Sao NVIDIA Không Thể Bắt Kịp Google?"
        );
        assert_eq!(parse_ytdlp_printed_field("plain_title"), "plain_title");
    }

    #[test]
    fn test_resolve_save_dir_by_category() {
        let base = r"C:\Users\hoang\Downloads\OpenIDM";
        assert_eq!(
            resolve_save_dir(base, None, Category::Programs, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Programs"
        );
        assert_eq!(
            resolve_save_dir(base, Some(format!(r"{base}\")), Category::Video, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Video"
        );
        assert_eq!(
            resolve_save_dir(base, None, Category::Compressed, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Compressed"
        );
        assert_eq!(
            resolve_save_dir(base, None, Category::Documents, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Documents"
        );
        assert_eq!(
            resolve_save_dir(base, None, Category::Music, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Music"
        );
        assert_eq!(
            resolve_save_dir(base, None, Category::General, true),
            base
        );
        // Preserves already-categorized or custom folder without double-nesting
        assert_eq!(
            resolve_save_dir(base, Some(r"C:\Users\hoang\Downloads\OpenIDM\Video".into()), Category::Video, true),
            r"C:\Users\hoang\Downloads\OpenIDM\Video"
        );
        assert_eq!(
            resolve_save_dir(base, Some(r"D:\Custom".into()), Category::Programs, true),
            r"D:\Custom"
        );
        // Disabled setting keeps base
        assert_eq!(
            resolve_save_dir(base, None, Category::Programs, false),
            base
        );
    }

    #[test]
    fn test_sparse_file_high_offset_write_is_instant() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sparse_10gb.part");
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        enable_sparse_file(&file);
        let ten_gib: u64 = 10 * 1024 * 1024 * 1024;
        file.set_len(ten_gib).unwrap();
        let started = Instant::now();
        write_at_offset(&file, ten_gib - 4096, &[42u8; 4096]).unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "Sparse high-offset write took too long: {elapsed:?}"
        );
    }

    #[tokio::test]
    #[ignore]
    async fn test_live_youtube_multithread_download() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let save_dir = dir.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();

        let manager = DownloadManager::new(&db_path).unwrap();
        let probe_t0 = Instant::now();
        let probe = crate::media::probe_media("https://www.youtube.com/watch?v=cryDNN1eIZI")
            .await
            .unwrap();
        println!(
            "First probe ({:.2}s): top_option={} [{}]",
            probe_t0.elapsed().as_secs_f64(),
            probe.formats[0].label,
            probe.formats[0].format_id
        );

        let cache_t0 = Instant::now();
        let cached_probe = crate::media::probe_media("https://www.youtube.com/watch?v=cryDNN1eIZI&t=53s")
            .await
            .unwrap();
        let cache_ms = cache_t0.elapsed().as_millis();
        println!("Cached probe with &t=53s took {}ms", cache_ms);
        assert!(cache_ms < 50, "Expected <50ms cache hit, got {cache_ms}ms");
        assert_eq!(cached_probe.formats[0].format_id, probe.formats[0].format_id);

        let started = Instant::now();
        let item = manager
            .add_media_download(
                "https://www.youtube.com/watch?v=cryDNN1eIZI".to_string(),
                probe.formats[0].format_id.clone(),
                false,
                Some(save_dir.to_string_lossy().to_string()),
                None,
            )
            .await
            .unwrap();

        let mut rx = manager.subscribe();
        let final_item = tokio::time::timeout(Duration::from_secs(180), async {
            loop {
                let items = manager.list_downloads().await;
                if let Some(current) = items.into_iter().find(|i| i.id == item.id) {
                    if current.status == DownloadStatus::Completed
                        || current.status == DownloadStatus::Error
                    {
                        return current;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
            }
        })
        .await
        .expect("Live download timed out");

        let elapsed = started.elapsed().as_secs_f64();
        println!(
            "Final item: status={:?}, filename={}, size={:?}, threads={}, supports_range={}, err={:?}, elapsed={:.2}s",
            final_item.status,
            final_item.filename,
            final_item.total_size,
            final_item.threads,
            final_item.supports_range,
            final_item.error_message,
            elapsed
        );

        assert_eq!(final_item.status, DownloadStatus::Completed);
        assert!(final_item.supports_range);
        assert!(final_item.threads >= 8);
        assert!(final_item.filename.contains("Vì Sao NVIDIA Không Thể Bắt Kịp Google"));
        assert!(!final_item.filename.contains('\u{FFFD}'));
        let out_path = save_dir.join(&final_item.filename);
        let meta = std::fs::metadata(&out_path).expect("Output mp4 should exist on disk");
        assert!(meta.len() > 50 * 1024 * 1024, "Expected >50MB, got {}", meta.len());
        let avg_mb_s = (meta.len() as f64 / (1024.0 * 1024.0)) / elapsed;
        println!("Average speed: {:.2} MB/s ({} bytes in {:.2}s)", avg_mb_s, meta.len(), elapsed);
    }
}
