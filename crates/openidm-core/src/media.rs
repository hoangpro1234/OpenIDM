use anyhow::{anyhow, Context, Result};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaFormatOption {
    pub format_id: String,
    pub label: String,
    pub ext: String,
    pub height: Option<u32>,
    pub is_audio_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaProbeResult {
    pub url: String,
    pub title: String,
    pub duration: Option<f64>,
    pub thumbnail: Option<String>,
    pub formats: Vec<MediaFormatOption>,
}

#[derive(Debug, Clone)]
pub struct ResolvedMediaStream {
    pub url: String,
    pub ext: String,
    pub protocol: String,
    pub filesize: Option<u64>,
    pub http_headers: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct ResolvedMediaPlan {
    pub title: String,
    pub streams: Vec<ResolvedMediaStream>,
    pub can_direct_multithread: bool,
}

pub fn find_binary(name: &str) -> Option<PathBuf> {
    let exe_name = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_string()
    };

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(&exe_name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }

    if let Some(local_app) = dirs::data_local_dir() {
        let winget_link = local_app.join("Microsoft").join("WinGet").join("Links").join(&exe_name);
        if winget_link.is_file() {
            return Some(winget_link);
        }
        let openidm_bin = local_app.join("OpenIDM").join("bin").join(&exe_name);
        if openidm_bin.is_file() {
            return Some(openidm_bin);
        }

        // Also check WinGet Packages folder for ffmpeg/yt-dlp
        let winget_pkgs = local_app.join("Microsoft").join("WinGet").join("Packages");
        if winget_pkgs.is_dir() {
            if let Ok(entries) = std::fs::read_dir(winget_pkgs) {
                for entry in entries.flatten() {
                    let p = entry.path();
                    if p.to_string_lossy().to_ascii_lowercase().contains(&name.to_ascii_lowercase()) {
                        if let Some(found) = find_file_recursive(&p, &exe_name, 3) {
                            return Some(found);
                        }
                    }
                }
            }
        }
    }

    None
}

fn find_file_recursive(dir: &PathBuf, target: &str, depth: usize) -> Option<PathBuf> {
    if depth == 0 {
        return None;
    }
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file() && p.file_name().and_then(|n| n.to_str()) == Some(target) {
            return Some(p);
        }
        if p.is_dir() {
            if let Some(found) = find_file_recursive(&p, target, depth - 1) {
                return Some(found);
            }
        }
    }
    None
}

pub fn is_media_page_url(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    if !(lower.starts_with("http://") || lower.starts_with("https://")) {
        return false;
    }
    lower.contains("youtube.com/watch")
        || lower.contains("youtube.com/shorts/")
        || lower.contains("youtu.be/")
        || lower.contains("tiktok.com/")
        || lower.contains("vimeo.com/")
        || lower.contains("dailymotion.com/")
        || lower.contains("facebook.com/watch")
        || lower.contains("fb.watch/")
}

#[derive(Debug, Deserialize)]
struct YtDlpJson {
    title: Option<String>,
    duration: Option<f64>,
    thumbnail: Option<String>,
    formats: Option<Vec<YtDlpFormat>>,
    requested_formats: Option<Vec<YtDlpRequestedFormat>>,
    url: Option<String>,
    ext: Option<String>,
    protocol: Option<String>,
    filesize: Option<u64>,
    http_headers: Option<HashMap<String, String>>,
}

#[derive(Debug, Deserialize)]
struct YtDlpFormat {
    format_id: Option<String>,
    height: Option<u32>,
    vcodec: Option<String>,
    acodec: Option<String>,
    ext: Option<String>,
    protocol: Option<String>,
    filesize: Option<u64>,
    filesize_approx: Option<u64>,
    url: Option<String>,
    http_headers: Option<HashMap<String, String>>,
}

#[derive(Debug, Deserialize)]
struct YtDlpRequestedFormat {
    url: Option<String>,
    ext: Option<String>,
    protocol: Option<String>,
    filesize: Option<u64>,
    http_headers: Option<HashMap<String, String>>,
}

static BIN_DOWNLOAD_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn bin_download_lock() -> &'static Mutex<()> {
    BIN_DOWNLOAD_LOCK.get_or_init(|| Mutex::new(()))
}

fn openidm_bin_dir() -> Result<PathBuf> {
    let local_app = dirs::data_local_dir()
        .ok_or_else(|| anyhow!("Could not locate LocalAppData directory"))?;
    let dir = local_app.join("OpenIDM").join("bin");
    std::fs::create_dir_all(&dir)?;
    Ok(dir)
}

async fn download_to_file(url: &str, dest: &PathBuf) -> Result<()> {
    let client = reqwest::Client::builder()
        .user_agent("OpenIDM/0.1")
        .redirect(reqwest::redirect::Policy::limited(10))
        .build()?;
    let resp = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("Failed to download {url}"))?;
    if !resp.status().is_success() {
        return Err(anyhow!("HTTP {} while downloading {}", resp.status(), url));
    }

    let part_path = dest.with_extension("part");
    let mut file = tokio::fs::File::create(&part_path).await?;
    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let bytes = chunk?;
        file.write_all(&bytes).await?;
    }
    file.flush().await?;
    drop(file);

    if dest.exists() {
        let _ = std::fs::remove_file(dest);
    }
    std::fs::rename(&part_path, dest)?;
    Ok(())
}

pub async fn ensure_binary(name: &str) -> Result<PathBuf> {
    if let Some(found) = find_binary(name) {
        return Ok(found);
    }

    let _guard = bin_download_lock().lock().await;
    if let Some(found) = find_binary(name) {
        return Ok(found);
    }

    if !cfg!(windows) {
        return Err(anyhow!("{name} not found. Please install {name} on your system."));
    }

    let bin_dir = openidm_bin_dir()?;
    match name {
        "yt-dlp" => {
            let dest = bin_dir.join("yt-dlp.exe");
            tracing::info!("Auto-downloading yt-dlp.exe to {:?}", dest);
            download_to_file(
                "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe",
                &dest,
            )
            .await
            .context("Failed to auto-download yt-dlp.exe")?;
            Ok(dest)
        }
        "ffmpeg" => {
            let dest = bin_dir.join("ffmpeg.exe");
            let zip_path = bin_dir.join("ffmpeg-download.zip");
            let extract_dir = bin_dir.join("ffmpeg-extract-tmp");
            let _ = std::fs::remove_dir_all(&extract_dir);
            let _ = std::fs::remove_file(&zip_path);

            tracing::info!("Auto-downloading ffmpeg.exe to {:?}", dest);
            download_to_file(
                "https://github.com/yt-dlp/FFmpeg-Builds/releases/download/latest/ffmpeg-master-latest-win64-gpl.zip",
                &zip_path,
            )
            .await
            .context("Failed to auto-download ffmpeg archive")?;

            let mut ps = Command::new("powershell");
            ps.args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                &format!(
                    "Expand-Archive -Path '{}' -DestinationPath '{}' -Force",
                    zip_path.to_string_lossy().replace('\'', "''"),
                    extract_dir.to_string_lossy().replace('\'', "''")
                ),
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

            #[cfg(windows)]
            ps.creation_flags(0x08000000);

            let out = ps.output().await.context("Failed to extract ffmpeg archive")?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr);
                let _ = std::fs::remove_file(&zip_path);
                let _ = std::fs::remove_dir_all(&extract_dir);
                return Err(anyhow!("Failed to extract ffmpeg: {}", err.trim()));
            }

            let extracted_ffmpeg = find_file_recursive(&extract_dir, "ffmpeg.exe", 4)
                .ok_or_else(|| anyhow!("ffmpeg.exe not found inside downloaded archive"))?;
            if dest.exists() {
                let _ = std::fs::remove_file(&dest);
            }
            std::fs::rename(&extracted_ffmpeg, &dest)?;

            if let Some(extracted_ffprobe) = find_file_recursive(&extract_dir, "ffprobe.exe", 4) {
                let ffprobe_dest = bin_dir.join("ffprobe.exe");
                if ffprobe_dest.exists() {
                    let _ = std::fs::remove_file(&ffprobe_dest);
                }
                let _ = std::fs::rename(&extracted_ffprobe, &ffprobe_dest);
            }

            let _ = std::fs::remove_file(&zip_path);
            let _ = std::fs::remove_dir_all(&extract_dir);
            Ok(dest)
        }
        _ => Err(anyhow!("{name} not found on system.")),
    }
}

fn format_selector_for_height(h: u32) -> String {
    if h >= 1440 {
        format!(
            "bv*[height<={h}][protocol=https][ext=mp4]+ba[ext=m4a][protocol=https]/bv*[height<={h}][protocol=https]+ba[ext=m4a][protocol=https]/bv*[height<={h}][protocol=https]+ba[protocol=https]/bv*[height<={h}]+ba/b[height<={h}]"
        )
    } else {
        format!(
            "bv*[height<={h}][vcodec^=avc1][protocol=https]+ba[ext=m4a][protocol=https]/bv*[height<={h}][protocol=https]+ba[ext=m4a][protocol=https]/bv*[height<={h}][protocol=https]+ba[protocol=https]/bv*[height<={h}]+ba/b[height<={h}]"
        )
    }
}

const BEST_QUALITY_SELECTOR: &str = "bv*[height>=1440][protocol=https][ext=mp4]+ba[protocol=https][ext=m4a]/bv*[vcodec^=avc1][protocol=https]+ba[protocol=https][ext=m4a]/bv*[protocol=https][ext=mp4]+ba[protocol=https][ext=m4a]/bv*[protocol=https]+ba[protocol=https]/bv*+ba/b";
const AUDIO_ONLY_SELECTOR: &str = "ba[ext=m4a][protocol=https]/ba[protocol=https]/ba/b";
const MEDIA_CACHE_TTL: Duration = Duration::from_secs(600);
const MEDIA_CACHE_MAX_ENTRIES: usize = 32;

struct CachedMediaProbe {
    created_at: Instant,
    probe: MediaProbeResult,
    plans: HashMap<String, ResolvedMediaPlan>,
}

static MEDIA_PROBE_CACHE: OnceLock<std::sync::Mutex<HashMap<String, CachedMediaProbe>>> =
    OnceLock::new();
static MEDIA_KEY_LOCKS: OnceLock<std::sync::Mutex<HashMap<String, Arc<Mutex<()>>>>> =
    OnceLock::new();

fn media_cache() -> &'static std::sync::Mutex<HashMap<String, CachedMediaProbe>> {
    MEDIA_PROBE_CACHE.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn media_key_lock(key: &str) -> Arc<Mutex<()>> {
    let locks = MEDIA_KEY_LOCKS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut guard = locks.lock().expect("media key locks poisoned");
    Arc::clone(
        guard
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(Mutex::new(()))),
    )
}

pub fn normalize_media_cache_key(url: &str) -> String {
    let trimmed = url.trim();
    if let Ok(parsed) = url::Url::parse(trimmed) {
        let host = parsed
            .host_str()
            .unwrap_or("")
            .to_ascii_lowercase();
        if host == "youtu.be" {
            if let Some(id) = parsed
                .path_segments()
                .and_then(|mut segs| segs.next())
                .filter(|s| !s.is_empty())
            {
                return format!("yt:{id}");
            }
        } else if host == "youtube.com" || host.ends_with(".youtube.com") {
            let path = parsed.path();
            if path == "/watch" {
                if let Some((_, v)) = parsed.query_pairs().find(|(k, _)| k == "v") {
                    if !v.is_empty() {
                        return format!("yt:{v}");
                    }
                }
            }
            if let Some(rest) = path.strip_prefix("/shorts/") {
                let id = rest.split('/').next().unwrap_or("");
                if !id.is_empty() {
                    return format!("yt:{id}");
                }
            }
        }
    }
    trimmed.split('#').next().unwrap_or(trimmed).to_string()
}

pub fn invalidate_media_cache(url: &str) {
    let key = normalize_media_cache_key(url);
    if let Ok(mut guard) = media_cache().lock() {
        guard.remove(&key);
    }
}

pub fn upgrade_media_format_selector(format_id: &str, is_audio_only: bool) -> String {
    let trimmed = format_id.trim();
    if is_audio_only || trimmed == "ba/b" {
        if trimmed.contains("[protocol=https]") || trimmed != "ba/b" && !trimmed.is_empty() {
            return trimmed.to_string();
        }
        return AUDIO_ONLY_SELECTOR.to_string();
    }
    if trimmed.contains("[protocol=https]") {
        return trimmed.to_string();
    }
    if trimmed.is_empty() || trimmed == "bv*+ba/b" {
        return BEST_QUALITY_SELECTOR.to_string();
    }
    if let Some(rest) = trimmed.strip_prefix("bv*[height<=") {
        if let Some(num_str) = rest.split(']').next() {
            if let Ok(h) = num_str.parse::<u32>() {
                return format_selector_for_height(h);
            }
        }
    }
    trimmed.to_string()
}

async fn run_ytdlp_dump_json(url: &str, format_id: Option<&str>) -> Result<Vec<u8>> {
    let ytdlp = ensure_binary("yt-dlp").await?;

    let mut cmd = Command::new(ytdlp);
    cmd.args([
        "--dump-single-json",
        "--no-playlist",
        "--no-warnings",
        "--socket-timeout",
        "15",
    ]);
    if find_binary("deno").is_some() {
        cmd.args(["--js-runtimes", "deno"]);
    } else if find_binary("node").is_some() {
        cmd.args(["--js-runtimes", "node"]);
    }
    if let Some(fmt) = format_id {
        cmd.args(["-f", fmt]);
    }
    cmd.arg(url)
        .env("PYTHONIOENCODING", "utf-8")
        .env("PYTHONUTF8", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    #[cfg(windows)]
    cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW

    let child = cmd.spawn().context("Failed to execute yt-dlp")?;
    let output = tokio::time::timeout(std::time::Duration::from_secs(30), child.wait_with_output())
        .await
        .map_err(|_| {
            anyhow!("Timed out while checking video info (yt-dlp took > 30s). Please try again.")
        })?
        .context("Failed to execute yt-dlp")?;
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        return Err(anyhow!("yt-dlp probe failed: {}", err.trim()));
    }
    Ok(output.stdout)
}

pub fn parse_resolved_media_plan(json_bytes: &[u8]) -> Result<ResolvedMediaPlan> {
    let parsed: YtDlpJson =
        serde_json::from_slice(json_bytes).context("Failed to parse yt-dlp JSON")?;

    let title = parsed
        .title
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "video".to_string());

    let mut streams = Vec::new();
    if let Some(req) = parsed.requested_formats {
        for f in req {
            if let Some(url) = f.url.filter(|u| !u.is_empty()) {
                streams.push(ResolvedMediaStream {
                    url,
                    ext: f.ext.unwrap_or_else(|| "mp4".to_string()),
                    protocol: f.protocol.unwrap_or_default(),
                    filesize: f.filesize,
                    http_headers: f.http_headers.unwrap_or_default(),
                });
            }
        }
    } else if let Some(url) = parsed.url.filter(|u| !u.is_empty()) {
        streams.push(ResolvedMediaStream {
            url,
            ext: parsed.ext.unwrap_or_else(|| "mp4".to_string()),
            protocol: parsed.protocol.unwrap_or_default(),
            filesize: parsed.filesize,
            http_headers: parsed.http_headers.unwrap_or_default(),
        });
    }

    let can_direct_multithread = !streams.is_empty()
        && streams.len() <= 2
        && streams.iter().all(is_direct_https_stream);

    Ok(ResolvedMediaPlan {
        title,
        streams,
        can_direct_multithread,
    })
}

pub async fn resolve_media_streams(
    url: &str,
    format_id: &str,
    is_audio_only: bool,
) -> Result<ResolvedMediaPlan> {
    let key = normalize_media_cache_key(url);
    {
        if let Ok(guard) = media_cache().lock() {
            if let Some(entry) = guard.get(&key) {
                if entry.created_at.elapsed() < MEDIA_CACHE_TTL {
                    let upgraded = upgrade_media_format_selector(format_id, is_audio_only);
                    if let Some(plan) = entry
                        .plans
                        .get(format_id)
                        .or_else(|| entry.plans.get(&upgraded))
                        .or_else(|| {
                            if is_audio_only {
                                entry.plans.get(AUDIO_ONLY_SELECTOR)
                            } else if format_id == "bv*+ba/b" {
                                entry.plans.get(BEST_QUALITY_SELECTOR)
                            } else {
                                None
                            }
                        })
                    {
                        return Ok(plan.clone());
                    }
                }
            }
        }
    }

    let selector = upgrade_media_format_selector(format_id, is_audio_only);
    let stdout = run_ytdlp_dump_json(url, Some(&selector)).await?;
    parse_resolved_media_plan(&stdout)
}

fn format_size_human(bytes: u64) -> String {
    if bytes >= 1024 * 1024 * 1024 {
        format!("{:.2} GB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
    } else if bytes >= 1024 * 1024 {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    } else {
        format!("{:.0} KB", (bytes as f64 / 1024.0).max(1.0))
    }
}

fn format_to_stream(f: &YtDlpFormat) -> Option<ResolvedMediaStream> {
    let url = f.url.as_ref().filter(|u| !u.is_empty())?.clone();
    Some(ResolvedMediaStream {
        url,
        ext: f.ext.clone().unwrap_or_else(|| "mp4".to_string()),
        protocol: f.protocol.clone().unwrap_or_default(),
        filesize: f.filesize.or(f.filesize_approx),
        http_headers: f.http_headers.clone().unwrap_or_default(),
    })
}

fn is_direct_https_stream(s: &ResolvedMediaStream) -> bool {
    (s.protocol == "https" || s.protocol == "http")
        && s.filesize.unwrap_or(0) >= 65_536
        && !s.url.is_empty()
}

pub fn build_probe_and_plans(
    url: &str,
    json_bytes: &[u8],
) -> Result<(MediaProbeResult, HashMap<String, ResolvedMediaPlan>)> {
    let parsed: YtDlpJson =
        serde_json::from_slice(json_bytes).context("Failed to parse yt-dlp JSON")?;

    let title = parsed
        .title
        .filter(|t| !t.trim().is_empty())
        .unwrap_or_else(|| "video".to_string());

    let fmts = parsed.formats.unwrap_or_default();
    let mut best_audio: Option<((bool, bool, bool, u64), &YtDlpFormat)> = None;
    let mut best_video_by_height: BTreeMap<u32, ((u8, bool, u64), &YtDlpFormat)> = BTreeMap::new();

    for f in &fmts {
        let size = f.filesize.or(f.filesize_approx);
        let is_https = matches!(f.protocol.as_deref(), Some("https" | "http"));
        let vcodec = f.vcodec.as_deref();
        let acodec = f.acodec.as_deref();

        if vcodec == Some("none") && acodec != Some("none") {
            let is_m4a = f.ext.as_deref() == Some("m4a");
            let score = (is_https, is_m4a, f.filesize.is_some(), size.unwrap_or(0));
            if best_audio.as_ref().map_or(true, |(cur, _)| score > *cur) {
                best_audio = Some((score, f));
            }
            continue;
        }

        if let Some(h) = f.height {
            if vcodec != Some("none") && h >= 144 {
                let is_mp4 = f.ext.as_deref() == Some("mp4");
                let is_avc1 = vcodec.map_or(false, |v| v.starts_with("avc1"));
                let rank: u8 = if h <= 1080 {
                    if is_avc1 && is_https {
                        4
                    } else if is_mp4 && is_https {
                        3
                    } else if is_https {
                        2
                    } else {
                        1
                    }
                } else if is_mp4 && is_https {
                    3
                } else if is_https {
                    2
                } else {
                    1
                };
                let score = (rank, f.filesize.is_some(), size.unwrap_or(0));
                let replace = best_video_by_height
                    .get(&h)
                    .map_or(true, |(cur_score, _)| score > *cur_score);
                if replace {
                    best_video_by_height.insert(h, (score, f));
                }
            }
        }
    }

    let best_audio_fmt = best_audio.map(|(_, f)| f);
    let best_audio_stream = best_audio_fmt.and_then(format_to_stream);
    let best_audio_size = best_audio_fmt.and_then(|f| f.filesize.or(f.filesize_approx));

    let standard_heights: Vec<(u32, &YtDlpFormat)> = best_video_by_height
        .iter()
        .rev()
        .filter(|(&h, _)| matches!(h, 4320 | 2160 | 1440 | 1080 | 720 | 480 | 360 | 240 | 144))
        .map(|(&h, (_, f))| (h, *f))
        .collect();
    let chosen_heights: Vec<(u32, &YtDlpFormat)> = if standard_heights.is_empty() {
        best_video_by_height
            .iter()
            .rev()
            .map(|(&h, (_, f))| (h, *f))
            .collect()
    } else {
        standard_heights
    };

    let mut plans: HashMap<String, ResolvedMediaPlan> = HashMap::new();
    let mut tier_options: Vec<(MediaFormatOption, Option<u64>, Option<ResolvedMediaPlan>)> =
        Vec::with_capacity(chosen_heights.len());

    for (h, v_fmt) in chosen_heights {
        let needs_audio = matches!(v_fmt.acodec.as_deref(), None | Some("none"));
        let mut streams = Vec::new();
        if let Some(vs) = format_to_stream(v_fmt) {
            streams.push(vs);
            if needs_audio {
                if let Some(aud_s) = &best_audio_stream {
                    streams.push(aud_s.clone());
                }
            }
        }

        let can_direct = !streams.is_empty()
            && streams.len() <= 2
            && streams.iter().all(is_direct_https_stream);

        let est_size = if !streams.is_empty() && streams.iter().all(|s| s.filesize.is_some()) {
            Some(streams.iter().filter_map(|s| s.filesize).sum())
        } else {
            v_fmt
                .filesize
                .or(v_fmt.filesize_approx)
                .map(|vs| vs + if needs_audio { best_audio_size.unwrap_or(0) } else { 0 })
        };

        let fallback_selector = format_selector_for_height(h);
        let option_format_id = if can_direct {
            match (
                v_fmt.format_id.as_deref().filter(|s| !s.is_empty()),
                if streams.len() == 2 {
                    best_audio_fmt
                        .and_then(|a| a.format_id.as_deref())
                        .filter(|s| !s.is_empty())
                } else {
                    None
                },
            ) {
                (Some(vid), Some(aud)) => format!("{vid}+{aud}"),
                (Some(vid), None) if streams.len() == 1 => vid.to_string(),
                _ => fallback_selector.clone(),
            }
        } else {
            fallback_selector.clone()
        };

        let plan_opt = if !streams.is_empty() {
            let plan = ResolvedMediaPlan {
                title: title.clone(),
                streams,
                can_direct_multithread: can_direct,
            };
            plans.insert(option_format_id.clone(), plan.clone());
            plans.insert(fallback_selector, plan.clone());
            Some(plan)
        } else {
            None
        };

        let tag = match h {
            4320 => "4320p (8K)".to_string(),
            2160 => "2160p (4K)".to_string(),
            1440 => "1440p (2K)".to_string(),
            1080 => "1080p (Full HD)".to_string(),
            720 => "720p (HD)".to_string(),
            _ => format!("{h}p"),
        };
        let sz_suffix = est_size
            .map(|sz| format!(" (~{})", format_size_human(sz)))
            .unwrap_or_default();

        tier_options.push((
            MediaFormatOption {
                format_id: option_format_id,
                label: format!("{tag} - MP4{sz_suffix}"),
                ext: "mp4".to_string(),
                height: Some(h),
                is_audio_only: false,
            },
            est_size,
            plan_opt,
        ));
    }

    let mut options = Vec::with_capacity(tier_options.len() + 2);
    if let Some((top_opt, top_size, top_plan)) = tier_options.first() {
        let mh = top_opt.height;
        let sz_suffix = top_size
            .map(|sz| format!(" ~{}", format_size_human(sz)))
            .unwrap_or_default();
        let best_label = match mh {
            Some(h) => format!("Best Quality ({h}p - MP4{sz_suffix})"),
            None => "Best Quality (Auto MP4)".to_string(),
        };
        options.push(MediaFormatOption {
            format_id: top_opt.format_id.clone(),
            label: best_label,
            ext: "mp4".to_string(),
            height: mh,
            is_audio_only: false,
        });
        if let Some(plan) = top_plan {
            plans.insert(BEST_QUALITY_SELECTOR.to_string(), plan.clone());
            plans.insert("bv*+ba/b".to_string(), plan.clone());
        }
    } else {
        options.push(MediaFormatOption {
            format_id: BEST_QUALITY_SELECTOR.to_string(),
            label: "Best Quality (Auto MP4)".to_string(),
            ext: "mp4".to_string(),
            height: None,
            is_audio_only: false,
        });
    }

    for (opt, _, _) in tier_options {
        options.push(opt);
    }

    let audio_streams: Vec<ResolvedMediaStream> = best_audio_stream.into_iter().collect();
    let audio_can_direct = !audio_streams.is_empty() && audio_streams.iter().all(is_direct_https_stream);
    let audio_format_id = if audio_can_direct {
        best_audio_fmt
            .and_then(|a| a.format_id.as_deref())
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| AUDIO_ONLY_SELECTOR.to_string())
    } else {
        AUDIO_ONLY_SELECTOR.to_string()
    };
    if !audio_streams.is_empty() {
        let audio_plan = ResolvedMediaPlan {
            title: title.clone(),
            streams: audio_streams,
            can_direct_multithread: audio_can_direct,
        };
        plans.insert(audio_format_id.clone(), audio_plan.clone());
        plans.insert(AUDIO_ONLY_SELECTOR.to_string(), audio_plan.clone());
        plans.insert("ba/b".to_string(), audio_plan);
    }
    let audio_suffix = best_audio_size
        .map(|s| format!(" (~{})", format_size_human(s)))
        .unwrap_or_default();
    options.push(MediaFormatOption {
        format_id: audio_format_id,
        label: format!("Audio Only - MP3{audio_suffix}"),
        ext: "mp3".to_string(),
        height: None,
        is_audio_only: true,
    });

    Ok((
        MediaProbeResult {
            url: url.to_string(),
            title,
            duration: parsed.duration,
            thumbnail: parsed.thumbnail,
            formats: options,
        },
        plans,
    ))
}

pub fn build_media_probe_result(url: &str, json_bytes: &[u8]) -> Result<MediaProbeResult> {
    build_probe_and_plans(url, json_bytes).map(|(probe, _)| probe)
}

pub async fn probe_media(url: &str) -> Result<MediaProbeResult> {
    let key = normalize_media_cache_key(url);
    {
        if let Ok(guard) = media_cache().lock() {
            if let Some(entry) = guard.get(&key) {
                if entry.created_at.elapsed() < MEDIA_CACHE_TTL {
                    let mut res = entry.probe.clone();
                    res.url = url.to_string();
                    return Ok(res);
                }
            }
        }
    }

    let lock = media_key_lock(&key);
    let _in_flight = lock.lock().await;

    {
        if let Ok(guard) = media_cache().lock() {
            if let Some(entry) = guard.get(&key) {
                if entry.created_at.elapsed() < MEDIA_CACHE_TTL {
                    let mut res = entry.probe.clone();
                    res.url = url.to_string();
                    return Ok(res);
                }
            }
        }
    }

    let stdout = run_ytdlp_dump_json(url, None).await?;
    let (probe, plans) = build_probe_and_plans(url, &stdout)?;

    if let Ok(mut guard) = media_cache().lock() {
        guard.retain(|_, v| v.created_at.elapsed() < MEDIA_CACHE_TTL);
        if guard.len() >= MEDIA_CACHE_MAX_ENTRIES {
            if let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, v)| v.created_at)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest_key);
            }
        }
        guard.insert(
            key,
            CachedMediaProbe {
                created_at: Instant::now(),
                probe: probe.clone(),
                plans,
            },
        );
    }

    Ok(probe)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_media_cache_key() {
        assert_eq!(
            normalize_media_cache_key("https://www.youtube.com/watch?v=EVccRZUCmrA&t=53s"),
            "yt:EVccRZUCmrA"
        );
        assert_eq!(
            normalize_media_cache_key("https://www.youtube.com/watch?v=EVccRZUCmrA&t=3s&si=xyz"),
            "yt:EVccRZUCmrA"
        );
        assert_eq!(
            normalize_media_cache_key("https://youtu.be/EVccRZUCmrA?t=10"),
            "yt:EVccRZUCmrA"
        );
        assert_eq!(
            normalize_media_cache_key("https://www.youtube.com/shorts/EVccRZUCmrA?feature=share"),
            "yt:EVccRZUCmrA"
        );
    }

    #[test]
    fn test_upgrade_media_format_selector() {
        assert!(upgrade_media_format_selector("bv*+ba/b", false).contains("[protocol=https]"));
        assert!(upgrade_media_format_selector("bv*[height<=1080]+ba/b[height<=1080]", false)
            .contains("[vcodec^=avc1][protocol=https]"));
        assert!(upgrade_media_format_selector("bv*[height<=2160]+ba/b[height<=2160]", false)
            .contains("[protocol=https][ext=mp4]"));
        assert!(upgrade_media_format_selector("ba/b", true).contains("ba[ext=m4a][protocol=https]"));
        assert_eq!(upgrade_media_format_selector("137+140", false), "137+140");
        assert_eq!(upgrade_media_format_selector("140", true), "140");
    }

    #[test]
    fn test_parse_resolved_media_plan_direct_https() {
        let json = br#"{
            "title": "GPU vs TPU: V\u00ec Sao NVIDIA Kh\u00f4ng Th\u1ec3 B\u1eaft K\u1ecbp Google?",
            "requested_formats": [
                {
                    "url": "https://rr1.googlevideo.com/videoplayback?id=1",
                    "ext": "mp4",
                    "protocol": "https",
                    "filesize": 123439871,
                    "http_headers": {"User-Agent": "Mozilla/5.0"}
                },
                {
                    "url": "https://rr1.googlevideo.com/videoplayback?id=2",
                    "ext": "m4a",
                    "protocol": "https",
                    "filesize": 12457559,
                    "http_headers": {"User-Agent": "Mozilla/5.0"}
                }
            ]
        }"#;
        let plan = parse_resolved_media_plan(json).unwrap();
        assert_eq!(
            plan.title,
            "GPU vs TPU: Vì Sao NVIDIA Không Thể Bắt Kịp Google?"
        );
        assert!(plan.can_direct_multithread);
        assert_eq!(plan.streams.len(), 2);
        assert_eq!(plan.streams[0].filesize, Some(123439871));
    }

    #[test]
    fn test_parse_resolved_media_plan_hls_fallback() {
        let json = br#"{
            "title": "HLS Stream",
            "requested_formats": [
                {
                    "url": "https://manifest.googlevideo.com/api/manifest/hls_playlist/...",
                    "ext": "mp4",
                    "protocol": "m3u8_native",
                    "http_headers": {}
                }
            ]
        }"#;
        let plan = parse_resolved_media_plan(json).unwrap();
        assert!(!plan.can_direct_multithread);
        assert_eq!(plan.streams.len(), 1);
    }

    #[test]
    fn test_build_media_probe_result_only_real_heights() {
        let json = br#"{
            "title": "Sample 1080p Video",
            "duration": 120.0,
            "formats": [
                {"format_id": "136", "height": 720, "vcodec": "avc1.4D401F", "acodec": "none", "ext": "mp4", "protocol": "https", "filesize": 40000000, "url": "https://rr1.example/720"},
                {"format_id": "137", "height": 1080, "vcodec": "avc1.640028", "acodec": "none", "ext": "mp4", "protocol": "https", "filesize": 90000000, "url": "https://rr1.example/1080"},
                {"format_id": "140", "vcodec": "none", "acodec": "mp4a.40.2", "ext": "m4a", "protocol": "https", "filesize": 10000000, "url": "https://rr1.example/audio"}
            ]
        }"#;
        let (res, plans) = build_probe_and_plans("https://youtube.com/watch?v=abc", json).unwrap();
        let labels: Vec<&str> = res.formats.iter().map(|f| f.label.as_str()).collect();
        assert!(labels.iter().any(|l| l.contains("Best Quality (1080p - MP4 ~95.4 MB)")), "labels={labels:?}");
        assert!(labels.iter().any(|l| l.contains("1080p (Full HD) - MP4 (~95.4 MB)")), "labels={labels:?}");
        assert!(labels.iter().any(|l| l.contains("720p (HD) - MP4 (~47.7 MB)")), "labels={labels:?}");
        assert!(labels.iter().any(|l| l.contains("Audio Only - MP3 (~9.5 MB)")), "labels={labels:?}");
        assert!(!labels.iter().any(|l| l.contains("2160p") || l.contains("1440p")), "labels={labels:?}");

        let best = &res.formats[0];
        assert_eq!(best.format_id, "137+140");
        let plan_best = plans.get(&best.format_id).expect("cached plan for 137+140");
        assert!(plan_best.can_direct_multithread);
        assert_eq!(
            plan_best.streams.iter().filter_map(|s| s.filesize).sum::<u64>(),
            100_000_000
        );

        let audio = res.formats.last().unwrap();
        assert_eq!(audio.format_id, "140");
        let plan_audio = plans.get(&audio.format_id).expect("cached plan for 140");
        assert_eq!(plan_audio.streams[0].filesize, Some(10_000_000));
    }
}
