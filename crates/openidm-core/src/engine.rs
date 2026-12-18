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
use std::collections::{HashMap, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Mutex, RwLock, watch};
use url::Url;
use uuid::Uuid;

const MIN_MULTI_THREAD_SIZE: u64 = 256 * 1024; // 256 KB
const WRITE_BUF_CAPACITY: usize = 256 * 1024; // 256 KiB
const PART_SUFFIX: &str = ".openidm.part";
const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36";
const MIN_STEAL_BYTES: u64 = 512 * 1024; // 512 KiB minimum remaining before splitting
const MAX_DYNAMIC_SEGMENTS: usize = 128;
const CHUNK_SEND_TIMEOUT: Duration = Duration::from_secs(15);
const CHUNK_READ_TIMEOUT: Duration = Duration::from_secs(12);
const WRITE_FLUSH_INTERVAL: Duration = Duration::from_millis(300);
const MAX_SEGMENT_RETRIES: u32 = 8;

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

fn is_rate_limit_or_busy_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<reqwest::Error>()
        .and_then(|e| e.status())
        .map_or(false, |s| matches!(s.as_u16(), 429 | 503))
}

#[derive(Clone)]
struct StreamTarget {
    url: String,
    headers: Vec<(HeaderName, HeaderValue)>,
    file: Arc<File>,
    logical_offset: u64,
    subrange_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
struct LiveSegment {
    id: usize,
    target_idx: usize,
    file_start: u64,
    file_end: u64, // inclusive
    downloaded: u64,
    in_flight_to: u64,
    active: bool,
}

impl LiveSegment {
    fn total_bytes(&self) -> u64 {
        if self.file_end >= self.file_start {
            self.file_end - self.file_start + 1
        } else {
            0
        }
    }

    fn is_complete(&self) -> bool {
        self.downloaded >= self.total_bytes()
    }
}

struct SegmentPool {
    segments: Vec<LiveSegment>,
    next_id: usize,
    allow_splitting: bool,
}

impl SegmentPool {
    fn new(mut segments: Vec<LiveSegment>, allow_splitting: bool) -> Self {
        segments.sort_by_key(|s| (s.target_idx, s.file_start));
        let next_id = segments.iter().map(|s| s.id + 1).max().unwrap_or(0);
        Self {
            segments,
            next_id,
            allow_splitting,
        }
    }

    fn find_idx(&self, seg_id: usize) -> Option<usize> {
        self.segments.iter().position(|s| s.id == seg_id)
    }

    fn claim_or_steal(&mut self) -> Option<usize> {
        if let Some(seg) = self
            .segments
            .iter_mut()
            .find(|s| !s.active && s.file_end >= s.file_start && s.file_start + s.downloaded <= s.file_end)
        {
            seg.active = true;
            seg.in_flight_to = seg.file_start + seg.downloaded;
            return Some(seg.id);
        }

        if !self.allow_splitting || self.segments.len() >= MAX_DYNAMIC_SEGMENTS {
            return None;
        }

        let mut best: Option<(usize, u64, u64)> = None;
        for (idx, s) in self.segments.iter().enumerate() {
            if !s.active || s.file_end < s.file_start {
                continue;
            }
            let safe_pos = s.in_flight_to.max(s.file_start + s.downloaded);
            let remaining = (s.file_end + 1).saturating_sub(safe_pos);
            if remaining >= MIN_STEAL_BYTES {
                if best.map_or(true, |(_, _, best_rem)| remaining > best_rem) {
                    best = Some((idx, safe_pos, remaining));
                }
            }
        }

        let (best_idx, best_safe_pos, best_remaining) = best?;
        let mid = best_safe_pos + (best_remaining / 2) - 1;
        let old_end = self.segments[best_idx].file_end;
        if mid >= old_end {
            return None;
        }
        let target_idx = self.segments[best_idx].target_idx;
        self.segments[best_idx].file_end = mid;

        let new_id = self.next_id;
        self.next_id += 1;
        let new_start = mid + 1;
        self.segments.insert(
            best_idx + 1,
            LiveSegment {
                id: new_id,
                target_idx,
                file_start: new_start,
                file_end: old_end,
                downloaded: 0,
                in_flight_to: new_start,
                active: true,
            },
        );
        Some(new_id)
    }

    fn get_segment_bounds(&self, seg_id: usize) -> Option<(usize, u64, u64, u64)> {
        self.find_idx(seg_id).map(|idx| {
            let s = &self.segments[idx];
            (s.target_idx, s.file_start, s.downloaded, s.file_end)
        })
    }

    fn prepare_flush(&mut self, seg_id: usize, buf_len: usize) -> Option<(u64, usize, u64)> {
        let idx = self.find_idx(seg_id)?;
        let s = &mut self.segments[idx];
        let seg_total = s.total_bytes();
        let remaining = seg_total.saturating_sub(s.downloaded);
        let to_write = (buf_len as u64).min(remaining) as usize;
        let write_offset = s.file_start + s.downloaded;
        s.in_flight_to = write_offset + to_write as u64;
        Some((write_offset, to_write, seg_total))
    }

    fn commit_flush(&mut self, seg_id: usize, written: usize) -> (bool, u64) {
        if let Some(idx) = self.find_idx(seg_id) {
            let s = &mut self.segments[idx];
            s.downloaded += written as u64;
            s.in_flight_to = s.file_start + s.downloaded;
            return (s.is_complete(), s.total_bytes());
        }
        (true, 0)
    }

    fn abort_flush(&mut self, seg_id: usize) {
        if let Some(idx) = self.find_idx(seg_id) {
            let s = &mut self.segments[idx];
            s.in_flight_to = s.file_start + s.downloaded;
        }
    }

    fn release(&mut self, seg_id: usize) {
        if let Some(idx) = self.find_idx(seg_id) {
            let s = &mut self.segments[idx];
            s.in_flight_to = s.file_start + s.downloaded;
            s.active = false;
        }
    }

    fn is_complete(&self, seg_id: usize) -> bool {
        self.find_idx(seg_id)
            .map_or(true, |idx| self.segments[idx].is_complete())
    }

    fn all_completed(&self) -> bool {
        self.segments.iter().all(|s| s.is_complete())
    }

    fn total_downloaded(&self) -> u64 {
        self.segments
            .iter()
            .map(|s| s.downloaded.min(s.total_bytes()))
            .sum()
    }

    fn snapshot(&self, targets: &[StreamTarget]) -> (Vec<ChunkState>, u64) {
        let mut total_downloaded = 0u64;
        let mut chunks = Vec::with_capacity(self.segments.len());
        for s in &self.segments {
            let total = s.total_bytes();
            let d = s.downloaded.min(total);
            total_downloaded += d;
            let off = targets
                .get(s.target_idx)
                .map(|t| t.logical_offset)
                .unwrap_or(0);
            chunks.push(ChunkState {
                index: s.id,
                start: off + s.file_start,
                end: off + s.file_end,
                downloaded: d,
                completed: d >= total,
            });
        }
        (chunks, total_downloaded)
    }
}

fn flush_segment_buf(
    pool: &Arc<std::sync::Mutex<SegmentPool>>,
    file: &File,
    seg_id: usize,
    write_buf: &mut Vec<u8>,
) -> std::io::Result<(bool, u64)> {
    let prep = {
        let mut p = pool.lock().unwrap();
        p.prepare_flush(seg_id, write_buf.len())
    };
    let Some((write_offset, to_write, _)) = prep else {
        write_buf.clear();
        return Ok((true, 0));
    };

    if to_write > 0 {
        if let Err(e) = write_at_offset(file, write_offset, &write_buf[..to_write]) {
            let mut p = pool.lock().unwrap();
            p.abort_flush(seg_id);
            return Err(e);
        }
    }

    let (done, seg_len) = {
        let mut p = pool.lock().unwrap();
        p.commit_flush(seg_id, to_write)
    };
    write_buf.clear();
    Ok((done, seg_len))
}

async fn wait_cancelled(r1: &mut watch::Receiver<bool>, r2: &mut watch::Receiver<bool>) {
    let mut r1_closed = false;
    let mut r2_closed = false;
    loop {
        if *r1.borrow_and_update() || *r2.borrow_and_update() {
            return;
        }
        match (r1_closed, r2_closed) {
            (true, true) => return,
            (true, false) => {
                if r2.changed().await.is_err() {
                    r2_closed = true;
                }
            }
            (false, true) => {
                if r1.changed().await.is_err() {
                    r1_closed = true;
                }
            }
            (false, false) => {
                tokio::select! {
                    res = r1.changed() => {
                        if res.is_err() { r1_closed = true; }
                    }
                    res = r2.changed() => {
                        if res.is_err() { r2_closed = true; }
                    }
                }
            }
        }
    }
}

struct ActiveWorkerGuard {
    count: Arc<AtomicUsize>,
    decremented: bool,
}

impl ActiveWorkerGuard {
    fn decrement_once(&mut self) {
        if !self.decremented {
            self.decremented = true;
            let _ = self
                .count
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    Some(n.saturating_sub(1))
                });
        }
    }
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.decrement_once();
    }
}

enum TransferOutcome {
    Completed(u64),
    Cancelled,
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
    chunk_client: Client,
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
            .user_agent(BROWSER_USER_AGENT)
            .redirect(reqwest::redirect::Policy::limited(10))
            .connect_timeout(Duration::from_secs(15))
            .pool_max_idle_per_host(32)
            .tcp_keepalive(Some(Duration::from_secs(15)))
            .tcp_nodelay(true)
            .http2_adaptive_window(true)
            .build()?;

        // Multi-connection HTTP/1.1 client guarantees an independent TCP socket per worker
        let chunk_client = Client::builder()
            .user_agent(BROWSER_USER_AGENT)
            .redirect(reqwest::redirect::Policy::limited(10))
            .connect_timeout(Duration::from_secs(12))
            .pool_max_idle_per_host(64)
            .pool_idle_timeout(Duration::from_secs(60))
            .tcp_keepalive(Some(Duration::from_secs(15)))
            .tcp_nodelay(true)
            .http1_only()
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
            chunk_client,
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
            let send_fut = tokio::time::timeout(CHUNK_SEND_TIMEOUT, self.client.get(&item.url).send());
            let resp = tokio::select! {
                _ = cancel_rx.changed() => {
                    if *cancel_rx.borrow() {
                        return Ok(());
                    }
                    return Ok(());
                }
                res = send_fut => {
                    res.map_err(|_| anyhow!("Timed out waiting for server response"))??
                }
            }
            .error_for_status()?;

            let mut stream = resp.bytes_stream();
            let mut offset = 0u64;
            let mut samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(16);
            samples.push_back((Instant::now(), 0));
            let mut last_tick = Instant::now();

            loop {
                tokio::select! {
                    _ = cancel_rx.changed() => {
                        if *cancel_rx.borrow() {
                            return Ok(());
                        }
                    }
                    chunk_res = tokio::time::timeout(CHUNK_READ_TIMEOUT, stream.next()) => {
                        match chunk_res {
                            Ok(Some(Ok(bytes))) => {
                                write_at_offset(&file, offset, &bytes)?;
                                offset += bytes.len() as u64;

                                if last_tick.elapsed() >= Duration::from_millis(200) {
                                    let now = Instant::now();
                                    samples.push_back((now, offset));
                                    while samples.len() > 2 {
                                        if let Some(&(oldest_t, _)) = samples.front() {
                                            if now.duration_since(oldest_t) > Duration::from_secs(2) {
                                                samples.pop_front();
                                            } else {
                                                break;
                                            }
                                        }
                                    }
                                    let speed = if let (Some(&(ot, ob)), Some(&(nt, nb))) = (samples.front(), samples.back()) {
                                        let secs = nt.duration_since(ot).as_secs_f64();
                                        if secs > 0.01 { (nb.saturating_sub(ob) as f64 / secs) as u64 } else { 0 }
                                    } else {
                                        0
                                    };
                                    last_tick = now;

                                    let mut map = self.items.write().await;
                                    if let Some(it) = map.get_mut(&id) {
                                        it.downloaded_size = offset;
                                        it.speed_bps = speed;
                                        let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                                    }
                                }
                            }
                            Ok(Some(Err(e))) => return Err(e.into()),
                            Ok(None) => break,
                            Err(_) => return Err(anyhow!("Connection stalled (read timeout)")),
                        }
                    }
                }
            }

            drop(file);
            return self.finalize_download(&id, &part_path, &save_dir, &item.filename, offset).await;
        }

        let targets = vec![StreamTarget {
            url: item.url.clone(),
            headers: vec![],
            file,
            logical_offset: 0,
            subrange_bytes: None,
        }];
        let initial_segments: Vec<LiveSegment> = item
            .chunks
            .iter()
            .map(|c| {
                let total = c.total_bytes();
                let d = c.downloaded.min(total);
                LiveSegment {
                    id: c.index,
                    target_idx: 0,
                    file_start: c.start,
                    file_end: c.end,
                    downloaded: d,
                    in_flight_to: c.start + d,
                    active: false,
                }
            })
            .collect();

        let worker_count = if item.supports_range {
            item.threads.clamp(1, 32)
        } else {
            1
        };

        match self
            .run_segmented_transfer(
                &id,
                targets,
                initial_segments,
                worker_count,
                item.supports_range,
                item.total_size,
                &mut cancel_rx,
                true,
            )
            .await?
        {
            TransferOutcome::Cancelled => Ok(()),
            TransferOutcome::Completed(final_downloaded) => {
                self.finalize_download(&id, &part_path, &save_dir, &item.filename, final_downloaded)
                    .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_segmented_transfer(
        self: &Arc<Self>,
        id: &str,
        targets: Vec<StreamTarget>,
        initial_segments: Vec<LiveSegment>,
        worker_count: usize,
        allow_splitting: bool,
        total_size: Option<u64>,
        cancel_rx: &mut watch::Receiver<bool>,
        save_chunks_on_cancel: bool,
    ) -> Result<TransferOutcome> {
        let targets = Arc::new(targets);
        let pool = Arc::new(std::sync::Mutex::new(SegmentPool::new(
            initial_segments,
            allow_splitting,
        )));
        let initial_downloaded = pool.lock().unwrap().total_downloaded();
        let worker_count = worker_count.clamp(1, 32);
        let client = if worker_count > 1 {
            self.chunk_client.clone()
        } else {
            self.client.clone()
        };

        let (internal_cancel_tx, internal_cancel_rx) = watch::channel(false);
        let worker_failed = Arc::new(AtomicBool::new(false));
        let alive_workers = Arc::new(AtomicUsize::new(worker_count));

        let mut handles = Vec::with_capacity(worker_count);
        for _worker_idx in 0..worker_count {
            let client = client.clone();
            let targets = Arc::clone(&targets);
            let pool = Arc::clone(&pool);
            let mut rx = cancel_rx.clone();
            let mut irx = internal_cancel_rx.clone();
            let internal_tx = internal_cancel_tx.clone();
            let speed_limit_ref = Arc::clone(&self.speed_limit_kbps);
            let worker_failed_flag = Arc::clone(&worker_failed);
            let alive_ref = Arc::clone(&alive_workers);

            let handle = tokio::spawn(async move {
                let mut _guard = ActiveWorkerGuard {
                    count: Arc::clone(&alive_ref),
                    decremented: false,
                };

                loop {
                    if *rx.borrow() || *irx.borrow() || worker_failed_flag.load(Ordering::Relaxed) {
                        return Ok::<(), anyhow::Error>(());
                    }

                    let seg_id = {
                        let mut p = pool.lock().unwrap();
                        p.claim_or_steal()
                    };
                    let Some(seg_id) = seg_id else {
                        return Ok(());
                    };

                    let seg_res: Result<(), anyhow::Error> = async {
                        loop {
                            if *rx.borrow()
                                || *irx.borrow()
                                || worker_failed_flag.load(Ordering::Relaxed)
                            {
                                return Ok(());
                            }

                            let bounds = {
                                let p = pool.lock().unwrap();
                                p.get_segment_bounds(seg_id)
                            };
                            let Some((target_idx, file_start, mut current_downloaded, file_end)) = bounds
                            else {
                                return Ok(());
                            };
                            let req_start = file_start + current_downloaded;
                            if req_start > file_end {
                                return Ok(());
                            }

                            let target = &targets[target_idx];
                            let req_end = match target.subrange_bytes {
                                Some(sr) => (req_start + sr - 1).min(file_end),
                                None => file_end,
                            };
                            let subrange_target_downloaded = req_end - file_start + 1;

                            let mut attempt = 0u32;
                            loop {
                                if *rx.borrow()
                                    || *irx.borrow()
                                    || worker_failed_flag.load(Ordering::Relaxed)
                                {
                                    return Ok(());
                                }

                                let latest = {
                                    let p = pool.lock().unwrap();
                                    p.get_segment_bounds(seg_id)
                                };
                                let Some((_, l_start, l_dl, l_end)) = latest else {
                                    return Ok(());
                                };
                                current_downloaded = l_dl;
                                let attempt_start = l_start + current_downloaded;
                                if attempt_start > l_end || attempt_start > req_end {
                                    break;
                                }
                                let attempt_end = req_end.min(l_end);

                                let res: Result<(), anyhow::Error> = async {
                                    let mut req = client.get(&target.url);
                                    for (hk, hv) in &target.headers {
                                        req = req.header(hk, hv);
                                    }
                                    let send_range =
                                        allow_splitting || attempt_start > 0 || targets.len() > 1;
                                    if send_range {
                                        req = req.header(
                                            RANGE,
                                            format!("bytes={attempt_start}-{attempt_end}"),
                                        );
                                    }

                                    let resp = tokio::select! {
                                        _ = wait_cancelled(&mut rx, &mut irx) => {
                                            return Ok(());
                                        }
                                        res = tokio::time::timeout(CHUNK_SEND_TIMEOUT, req.send()) => {
                                            res.map_err(|_| anyhow!("Timed out waiting for chunk response"))??
                                        }
                                    }
                                    .error_for_status()?;

                                    if attempt_start > 0 && resp.status() == reqwest::StatusCode::OK {
                                        return Err(anyhow!("Server ignored Range header (HTTP 200)"));
                                    }

                                    let mut stream = resp.bytes_stream();
                                    let mut window_start = Instant::now();
                                    let mut window_bytes = 0u64;
                                    let mut last_flush = Instant::now();
                                    let mut write_buf = Vec::with_capacity(WRITE_BUF_CAPACITY);
                                    let mut cached_seg_len = l_end - l_start + 1;

                                    loop {
                                        tokio::select! {
                                            _ = wait_cancelled(&mut rx, &mut irx) => {
                                                let _ = flush_segment_buf(&pool, &target.file, seg_id, &mut write_buf);
                                                return Ok(());
                                            }
                                            next_res = tokio::time::timeout(CHUNK_READ_TIMEOUT, stream.next()) => {
                                                match next_res {
                                                    Ok(Some(Ok(bytes))) => {
                                                        write_buf.extend_from_slice(&bytes);
                                                        window_bytes += bytes.len() as u64;

                                                        let pending_total = current_downloaded + write_buf.len() as u64;
                                                        let need_flush = write_buf.len() >= WRITE_BUF_CAPACITY
                                                            || last_flush.elapsed() >= WRITE_FLUSH_INTERVAL
                                                            || pending_total >= cached_seg_len;

                                                        if need_flush {
                                                            let (done, seg_len) = flush_segment_buf(
                                                                &pool,
                                                                &target.file,
                                                                seg_id,
                                                                &mut write_buf,
                                                            )?;
                                                            cached_seg_len = seg_len;
                                                            current_downloaded = pool
                                                                .lock()
                                                                .unwrap()
                                                                .get_segment_bounds(seg_id)
                                                                .map(|b| b.2)
                                                                .unwrap_or(current_downloaded);
                                                            last_flush = Instant::now();
                                                            if done {
                                                                break;
                                                            }
                                                        }

                                                        let limit_kbps = speed_limit_ref.load(Ordering::Relaxed);
                                                        let share_threads = alive_ref.load(Ordering::Relaxed).max(1) as u64;
                                                        apply_per_thread_limit(
                                                            limit_kbps,
                                                            share_threads,
                                                            &mut window_start,
                                                            &mut window_bytes,
                                                        )
                                                        .await;
                                                    }
                                                    Ok(Some(Err(e))) => {
                                                        let _ = flush_segment_buf(&pool, &target.file, seg_id, &mut write_buf);
                                                        return Err(e.into());
                                                    }
                                                    Ok(None) => {
                                                        let (done, _) = flush_segment_buf(
                                                            &pool,
                                                            &target.file,
                                                            seg_id,
                                                            &mut write_buf,
                                                        )?;
                                                        if !done {
                                                            let cur_dl = pool
                                                                .lock()
                                                                .unwrap()
                                                                .get_segment_bounds(seg_id)
                                                                .map(|b| b.2)
                                                                .unwrap_or(0);
                                                            let subrange_done = target.subrange_bytes.is_some()
                                                                && cur_dl >= subrange_target_downloaded;
                                                            if !subrange_done {
                                                                return Err(anyhow!(
                                                                    "Premature EOF at offset {}",
                                                                    l_start + cur_dl
                                                                ));
                                                            }
                                                        }
                                                        break;
                                                    }
                                                    Err(_) => {
                                                        let _ = flush_segment_buf(&pool, &target.file, seg_id, &mut write_buf);
                                                        return Err(anyhow!("Connection stalled (read timeout)"));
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
                                        if *rx.borrow() || *irx.borrow() {
                                            return Ok(());
                                        }
                                        if is_non_retryable_http_error(&e) {
                                            return Err(e);
                                        }
                                        if is_rate_limit_or_busy_error(&e) && attempt >= 2 {
                                            let stepped_down = alive_ref
                                                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                                    if n > 1 { Some(n - 1) } else { None }
                                                })
                                                .is_ok();
                                            if stepped_down {
                                                _guard.decremented = true;
                                                return Ok(());
                                            }
                                        }
                                        attempt += 1;
                                        if attempt >= MAX_SEGMENT_RETRIES {
                                            return Err(e);
                                        }
                                        let backoff = Duration::from_millis((300 * attempt as u64).min(2000));
                                        tokio::select! {
                                            _ = wait_cancelled(&mut rx, &mut irx) => return Ok(()),
                                            _ = tokio::time::sleep(backoff) => {}
                                        }
                                    }
                                }
                            }

                            if target.subrange_bytes.is_none() || pool.lock().unwrap().is_complete(seg_id) {
                                return Ok(());
                            }
                        }
                    }
                    .await;

                    {
                        let mut p = pool.lock().unwrap();
                        p.release(seg_id);
                    }

                    if let Err(e) = seg_res {
                        worker_failed_flag.store(true, Ordering::Relaxed);
                        let _ = internal_tx.send(true);
                        return Err(e);
                    }
                    if _guard.decremented {
                        return Ok(());
                    }
                }
            });
            handles.push(handle);
        }

        // Progress reporter loop with 2-second sliding window speed average
        let mut samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(16);
        samples.push_back((Instant::now(), initial_downloaded));
        let mut db_tick = Instant::now();
        let mut reporter_irx = internal_cancel_rx.clone();

        loop {
            tokio::select! {
                _ = wait_cancelled(cancel_rx, &mut reporter_irx) => {
                    break;
                }
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }

            if *cancel_rx.borrow() || worker_failed.load(Ordering::Relaxed) {
                break;
            }

            let all_finished = handles.iter().all(|h| h.is_finished());
            let (updated_chunks, total_downloaded) = {
                let p = pool.lock().unwrap();
                p.snapshot(&targets)
            };

            let now = Instant::now();
            samples.push_back((now, total_downloaded));
            while samples.len() > 2 {
                if let Some(&(oldest_t, _)) = samples.front() {
                    if now.duration_since(oldest_t) > Duration::from_secs(2) {
                        samples.pop_front();
                    } else {
                        break;
                    }
                }
            }
            let speed_bps = if let (Some(&(ot, ob)), Some(&(nt, nb))) = (samples.front(), samples.back()) {
                let secs = nt.duration_since(ot).as_secs_f64();
                if secs > 0.01 {
                    (nb.saturating_sub(ob) as f64 / secs) as u64
                } else {
                    0
                }
            } else {
                0
            };

            let eta_seconds = total_size.and_then(|total| {
                if speed_bps > 0 && total > total_downloaded {
                    Some((total - total_downloaded) / speed_bps)
                } else {
                    None
                }
            });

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
            let _ = internal_cancel_tx.send(true);
            let drain = tokio::time::timeout(Duration::from_secs(2), async {
                for h in &mut handles {
                    let _ = h.await;
                }
            })
            .await;
            if drain.is_err() {
                for h in handles {
                    h.abort();
                }
            }

            if save_chunks_on_cancel {
                let (final_chunks, final_downloaded) = {
                    let p = pool.lock().unwrap();
                    p.snapshot(&targets)
                };
                let mut map = self.items.write().await;
                if let Some(it) = map.get_mut(id) {
                    it.chunks = final_chunks;
                    it.downloaded_size = final_downloaded;
                    it.speed_bps = 0;
                    it.eta_seconds = None;
                    let _ = self.db.upsert_download(it);
                    let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
                }
            }
            drop(targets);
            return Ok(TransferOutcome::Cancelled);
        }

        let mut first_err = None;
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(e) => {
                    if first_err.is_none() && !e.is_cancelled() {
                        first_err = Some(anyhow!("Download worker panicked: {e}"));
                    }
                }
            }
        }
        if let Some(err) = first_err {
            drop(targets);
            return Err(err);
        }

        let (all_done, final_chunks, final_downloaded) = {
            let p = pool.lock().unwrap();
            let done = p.all_completed();
            let (chunks, total_dl) = p.snapshot(&targets);
            (done, chunks, total_dl)
        };
        if !all_done {
            drop(targets);
            return Err(anyhow!("Incomplete download: missing bytes"));
        }

        {
            let mut map = self.items.write().await;
            if let Some(it) = map.get_mut(id) {
                it.chunks = final_chunks;
                it.downloaded_size = final_downloaded;
            }
        }

        drop(targets);
        Ok(TransferOutcome::Completed(final_downloaded))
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

        let mut part_paths = Vec::with_capacity(plan.streams.len());
        let mut targets = Vec::with_capacity(plan.streams.len());
        let mut initial_segments = Vec::new();
        let mut combined_chunks = Vec::new();
        let mut logical_offset = 0u64;
        let mut seg_id = 0usize;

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
                if lower == "range" || lower == "host" || lower == "accept-encoding" {
                    continue;
                }
                if let (Ok(hn), Ok(hv)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    hdrs.push((hn, hv));
                }
            }

            targets.push(StreamTarget {
                url: stream.url.clone(),
                headers: hdrs,
                file: file_arc,
                logical_offset,
                subrange_bytes: Some(MEDIA_SUBRANGE_BYTES),
            });

            let stream_chunks = build_chunks(sz, thread_counts[s_idx]);
            for sc in stream_chunks {
                combined_chunks.push(ChunkState {
                    index: seg_id,
                    start: logical_offset + sc.start,
                    end: logical_offset + sc.end,
                    downloaded: 0,
                    completed: false,
                });
                initial_segments.push(LiveSegment {
                    id: seg_id,
                    target_idx: s_idx,
                    file_start: sc.start,
                    file_end: sc.end,
                    downloaded: 0,
                    in_flight_to: sc.start,
                    active: false,
                });
                seg_id += 1;
            }
            logical_offset += sz;
        }

        let actual_workers = combined_chunks.len().clamp(1, requested_threads);
        {
            let mut map = self.items.write().await;
            if let Some(it) = map.get_mut(id) {
                it.total_size = Some(total_bytes);
                it.downloaded_size = 0;
                it.supports_range = true;
                it.threads = actual_workers;
                it.chunks = combined_chunks;
                let _ = self.db.upsert_download(it);
                let _ = self.events.send(DownloadEvent::Updated { item: it.clone() });
            }
        }

        match self
            .run_segmented_transfer(
                id,
                targets,
                initial_segments,
                actual_workers,
                true,
                Some(total_bytes),
                cancel_rx,
                false,
            )
            .await
        {
            Ok(TransferOutcome::Cancelled) => {
                cleanup_part_files(&part_paths);
                return Ok(DirectMediaOutcome::Cancelled);
            }
            Ok(TransferOutcome::Completed(_)) => {}
            Err(e) => {
                cleanup_part_files(&part_paths);
                return Err(e);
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

    #[test]
    fn test_segment_pool_dynamic_splitting() {
        let total = 4 * 1024 * 1024u64;
        let chunks = build_chunks(total, 2);
        let initial: Vec<LiveSegment> = chunks
            .into_iter()
            .map(|c| LiveSegment {
                id: c.index,
                target_idx: 0,
                file_start: c.start,
                file_end: c.end,
                downloaded: 0,
                in_flight_to: c.start,
                active: false,
            })
            .collect();

        // When allow_splitting is false, only initial segments can be claimed
        let mut no_split = SegmentPool::new(initial.clone(), false);
        let s0 = no_split.claim_or_steal().unwrap();
        let s1 = no_split.claim_or_steal().unwrap();
        assert_ne!(s0, s1);
        assert!(no_split.claim_or_steal().is_none());

        // When allow_splitting is true, idle workers split largest active tail cleanly
        let mut pool = SegmentPool::new(initial, true);
        let c0 = pool.claim_or_steal().unwrap();
        let c1 = pool.claim_or_steal().unwrap();
        assert_eq!(c0, 0);
        assert_eq!(c1, 1);

        // Advance segment 0's in-flight boundary to verify stealer respects it
        let prep = pool.prepare_flush(c0, 256 * 1024).unwrap();
        assert_eq!(prep.0, 0);
        assert_eq!(prep.1, 256 * 1024);

        let stolen = pool.claim_or_steal().unwrap();
        assert_eq!(stolen, 2);
        assert_eq!(pool.segments.len(), 3);

        // Verify contiguous byte partition [0..total-1] with zero overlap or gap
        let mut cursor = 0u64;
        for seg in &pool.segments {
            assert_eq!(seg.file_start, cursor);
            assert!(seg.file_end >= seg.file_start);
            assert!(seg.total_bytes() >= 256 * 1024);
            cursor = seg.file_end + 1;
        }
        assert_eq!(cursor, total);

        // Segments smaller than MIN_STEAL_BYTES must not be split further
        let tiny_pool_segs = vec![LiveSegment {
            id: 0,
            target_idx: 0,
            file_start: 0,
            file_end: MIN_STEAL_BYTES - 2,
            downloaded: 0,
            in_flight_to: 0,
            active: true,
        }];
        let mut tiny_pool = SegmentPool::new(tiny_pool_segs, true);
        assert!(tiny_pool.claim_or_steal().is_none());
    }

    async fn spawn_test_range_server(
        payload: Arc<Vec<u8>>,
        throttle_slow_bytes: Option<(usize, Duration)>,
        throttle_enabled: Arc<AtomicBool>,
    ) -> (u16, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let req_counter = Arc::new(AtomicUsize::new(0));

        let handle = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                let data = Arc::clone(&payload);
                let counter = Arc::clone(&req_counter);
                let flag = Arc::clone(&throttle_enabled);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = socket.into_split();
                    let mut reader = BufReader::new(read_half);
                    loop {
                        let mut request_line = String::new();
                        match reader.read_line(&mut request_line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {}
                        }
                        if request_line.trim().is_empty() {
                            continue;
                        }
                        let is_head = request_line.starts_with("HEAD ");
                        let mut range_header: Option<String> = None;
                        loop {
                            let mut line = String::new();
                            match reader.read_line(&mut line).await {
                                Ok(0) | Err(_) => return,
                                Ok(_) => {
                                    if line == "\r\n" || line == "\n" {
                                        break;
                                    }
                                    if let Some((k, v)) = line.split_once(':') {
                                        if k.trim().eq_ignore_ascii_case("range") {
                                            range_header = Some(v.trim().to_string());
                                        }
                                    }
                                }
                            }
                        }

                        let total = data.len() as u64;
                        let parsed_range = range_header.and_then(|val| {
                            let spec = val.strip_prefix("bytes=")?;
                            let (s_str, e_str) = spec.split_once('-')?;
                            let s = s_str.parse::<u64>().ok()?;
                            let e = if e_str.is_empty() {
                                total - 1
                            } else {
                                e_str.parse::<u64>().ok()?.min(total - 1)
                            };
                            (s <= e && s < total).then_some((s, e))
                        });

                        let (status, start, end) = match parsed_range {
                            Some((s, e)) => ("206 Partial Content", s, e),
                            None => ("200 OK", 0, total - 1),
                        };
                        let len = end - start + 1;

                        let mut resp = format!(
                            "HTTP/1.1 {status}\r\nAccept-Ranges: bytes\r\nContent-Length: {len}\r\n"
                        );
                        if parsed_range.is_some() {
                            resp.push_str(&format!("Content-Range: bytes {start}-{end}/{total}\r\n"));
                        }
                        resp.push_str("\r\n");

                        if write_half.write_all(resp.as_bytes()).await.is_err() {
                            break;
                        }
                        if is_head {
                            let _ = write_half.flush().await;
                            continue;
                        }

                        let is_first_range = !is_head
                            && parsed_range.is_some()
                            && start == 0
                            && counter.fetch_add(1, Ordering::Relaxed) == 0;

                        let slice = &data[start as usize..=end as usize];
                        if let Some((chunk_sz, delay)) = throttle_slow_bytes {
                            if flag.load(Ordering::Relaxed) && (is_first_range || !is_first_range && delay <= Duration::from_millis(20)) {
                                // When delay > 20ms, only throttle the straggler (chunk 0);
                                // otherwise throttle all GET requests (for pause/resume testing).
                                let mut pos = 0;
                                while pos < slice.len() {
                                    let take = (slice.len() - pos).min(chunk_sz);
                                    if write_half.write_all(&slice[pos..pos + take]).await.is_err() {
                                        return;
                                    }
                                    pos += take;
                                    tokio::time::sleep(delay).await;
                                }
                            } else {
                                if write_half.write_all(slice).await.is_err() {
                                    return;
                                }
                            }
                        } else if write_half.write_all(slice).await.is_err() {
                            return;
                        }
                        let _ = write_half.flush().await;
                    }
                });
            }
        });

        (port, handle)
    }

    #[tokio::test]
    async fn test_multithread_download_with_slow_straggler_work_stealing() {
        let size = 4 * 1024 * 1024usize;
        let payload: Vec<u8> = (0..size).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let expected_sha = hex::encode(Sha256::digest(&payload));
        let payload = Arc::new(payload);
        let throttle_flag = Arc::new(AtomicBool::new(true));

        let (port, server_handle) = spawn_test_range_server(
            Arc::clone(&payload),
            Some((16 * 1024, Duration::from_millis(35))),
            throttle_flag,
        )
        .await;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let save_dir = dir.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let manager = DownloadManager::new(&db_path).unwrap();

        let item = manager
            .add_download(
                format!("http://127.0.0.1:{port}/straggler.bin"),
                Some(save_dir.to_string_lossy().to_string()),
                None,
                Some(4),
                true,
            )
            .await
            .unwrap();

        let mut rx = manager.subscribe();
        let final_item = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let items = manager.list_downloads().await;
                if let Some(current) = items.into_iter().find(|i| i.id == item.id) {
                    if matches!(current.status, DownloadStatus::Completed | DownloadStatus::Error) {
                        return current;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            }
        })
        .await
        .expect("Straggler test timed out");

        server_handle.abort();
        assert_eq!(final_item.status, DownloadStatus::Completed, "err={:?}", final_item.error_message);
        assert!(
            final_item.chunks.len() > 4,
            "Expected work-stealing to split slow chunk #0 (>4 segments), got {}",
            final_item.chunks.len()
        );
        assert_eq!(final_item.sha256.as_deref(), Some(expected_sha.as_str()));

        let downloaded = std::fs::read(save_dir.join(&final_item.filename)).unwrap();
        assert_eq!(downloaded.len(), size);
        assert_eq!(downloaded, *payload);
    }

    #[tokio::test]
    async fn test_pause_and_resume_after_dynamic_splits() {
        let size = 4 * 1024 * 1024usize;
        let payload: Vec<u8> = (0..size).map(|i| ((i * 17 + 13) % 253) as u8).collect();
        let expected_sha = hex::encode(Sha256::digest(&payload));
        let payload = Arc::new(payload);
        let throttle_flag = Arc::new(AtomicBool::new(true));

        let (port, server_handle) = spawn_test_range_server(
            Arc::clone(&payload),
            Some((32 * 1024, Duration::from_millis(15))),
            Arc::clone(&throttle_flag),
        )
        .await;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let save_dir = dir.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let manager = DownloadManager::new(&db_path).unwrap();

        let item = manager
            .add_download(
                format!("http://127.0.0.1:{port}/resume_test.bin"),
                Some(save_dir.to_string_lossy().to_string()),
                None,
                Some(4),
                true,
            )
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(220)).await;
        manager.pause_download(&item.id).await.unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let paused_item = manager
            .list_downloads()
            .await
            .into_iter()
            .find(|i| i.id == item.id)
            .unwrap();
        assert_eq!(paused_item.status, DownloadStatus::Paused);
        assert!(paused_item.downloaded_size < size as u64);

        // Remove throttling and resume to completion
        throttle_flag.store(false, Ordering::Relaxed);
        manager.start_download(item.id.clone()).await.unwrap();

        let mut rx = manager.subscribe();
        let final_item = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let items = manager.list_downloads().await;
                if let Some(current) = items.into_iter().find(|i| i.id == item.id) {
                    if matches!(current.status, DownloadStatus::Completed | DownloadStatus::Error) {
                        return current;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            }
        })
        .await
        .expect("Resume test timed out");

        server_handle.abort();
        assert_eq!(final_item.status, DownloadStatus::Completed, "err={:?}", final_item.error_message);
        assert_eq!(final_item.sha256.as_deref(), Some(expected_sha.as_str()));
        let downloaded = std::fs::read(save_dir.join(&final_item.filename)).unwrap();
        assert_eq!(downloaded, *payload);
    }

    #[tokio::test]
    #[ignore]
    async fn test_live_telegram_speed_benchmark() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("bench.db");
        let save_dir = dir.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();

        let manager = DownloadManager::new(&db_path).unwrap();
        let url = "https://td.telegram.org/win-x64/td-setup-win-x64-7.5.3.exe".to_string();

        let started = Instant::now();
        let item = manager
            .add_download(
                url,
                Some(save_dir.to_string_lossy().to_string()),
                None,
                Some(8),
                true,
            )
            .await
            .unwrap();

        let mut rx = manager.subscribe();
        let final_item = tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                let items = manager.list_downloads().await;
                if let Some(current) = items.into_iter().find(|i| i.id == item.id) {
                    if matches!(current.status, DownloadStatus::Completed | DownloadStatus::Error) {
                        return current;
                    }
                }
                let _ = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
            }
        })
        .await
        .expect("Live Telegram benchmark timed out");

        let elapsed = started.elapsed().as_secs_f64();
        let size = final_item.downloaded_size;
        let mb_s = (size as f64 / (1024.0 * 1024.0)) / elapsed;
        println!(
            "Live Telegram benchmark (8 workers): status={:?}, size={}, segments={}, elapsed={:.2}s, avg={:.2} MB/s, sha256={:?}, err={:?}",
            final_item.status,
            size,
            final_item.chunks.len(),
            elapsed,
            mb_s,
            final_item.sha256,
            final_item.error_message
        );

        assert_eq!(final_item.status, DownloadStatus::Completed);
        assert_eq!(size, 70_535_400);
        assert!(final_item.sha256.is_some());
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
