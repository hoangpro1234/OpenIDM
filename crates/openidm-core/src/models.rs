use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DownloadStatus {
    Queued,
    Downloading,
    Paused,
    Completed,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Category {
    Compressed,
    Documents,
    Music,
    Programs,
    Video,
    General,
}

impl Category {
    pub fn from_filename(filename: &str) -> Self {
        let ext = filename
            .rsplit('.')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();

        match ext.as_str() {
            "zip" | "rar" | "7z" | "tar" | "gz" | "bz2" | "xz" | "iso" | "cab" => Self::Compressed,
            "pdf" | "doc" | "docx" | "xls" | "xlsx" | "ppt" | "pptx" | "txt" | "csv" | "md"
            | "epub" | "rtf" => Self::Documents,
            "mp3" | "flac" | "wav" | "aac" | "ogg" | "m4a" | "wma" | "opus" => Self::Music,
            "exe" | "msi" | "msix" | "apk" | "dmg" | "deb" | "rpm" | "appimage" | "bat" => {
                Self::Programs
            }
            "mp4" | "mkv" | "avi" | "mov" | "wmv" | "flv" | "webm" | "m4v" | "m3u8" | "ts" => {
                Self::Video
            }
            _ => Self::General,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Compressed => "compressed",
            Self::Documents => "documents",
            Self::Music => "music",
            Self::Programs => "programs",
            Self::Video => "video",
            Self::General => "general",
        }
    }

    pub fn folder_name(&self) -> Option<&'static str> {
        match self {
            Self::Compressed => Some("Compressed"),
            Self::Documents => Some("Documents"),
            Self::Music => Some("Music"),
            Self::Programs => Some("Programs"),
            Self::Video => Some("Video"),
            Self::General => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChunkState {
    pub index: usize,
    pub start: u64,
    pub end: u64, // inclusive
    pub downloaded: u64,
    pub completed: bool,
}

impl ChunkState {
    pub fn total_bytes(&self) -> u64 {
        if self.end >= self.start {
            self.end - self.start + 1
        } else {
            0
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadItem {
    pub id: String,
    pub url: String,
    pub filename: String,
    pub save_dir: String,
    pub category: Category,
    pub total_size: Option<u64>,
    pub downloaded_size: u64,
    pub status: DownloadStatus,
    pub supports_range: bool,
    pub threads: usize,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub error_message: Option<String>,
    pub chunks: Vec<ChunkState>,
    pub queue_name: String,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub sha256: Option<String>,
}

pub const DEFAULT_UPDATE_REPO: &str = "hoangpro1234/OpenIDM";

fn default_true() -> bool {
    true
}

fn default_update_repo() -> String {
    DEFAULT_UPDATE_REPO.to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppSettings {
    pub default_save_dir: String,
    pub default_threads: usize,
    pub max_concurrent_downloads: usize,
    pub speed_limit_kbps: u64, // 0 = unlimited
    pub theme: String,         // "classic" | "modern-light" | "modern-dark"
    pub clipboard_monitor: bool,
    #[serde(default)]
    pub launch_on_startup: bool,
    #[serde(default = "default_true")]
    pub minimize_to_tray_on_close: bool,
    #[serde(default = "default_true")]
    pub auto_check_updates: bool,
    #[serde(default = "default_update_repo")]
    pub update_repo: String,
    #[serde(default = "default_true")]
    pub organize_by_category: bool,
}

impl Default for AppSettings {
    fn default() -> Self {
        let downloads_dir = dirs::download_dir()
            .unwrap_or_else(|| std::path::PathBuf::from("C:\\Downloads"))
            .join("OpenIDM");
        Self {
            default_save_dir: downloads_dir.to_string_lossy().to_string(),
            default_threads: 16,
            max_concurrent_downloads: 3,
            speed_limit_kbps: 0,
            theme: "classic".to_string(),
            clipboard_monitor: false,
            launch_on_startup: false,
            minimize_to_tray_on_close: true,
            auto_check_updates: true,
            update_repo: default_update_repo(),
            organize_by_category: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UrlProbeResult {
    pub url: String,
    pub filename: String,
    pub total_size: Option<u64>,
    pub supports_range: bool,
    pub content_type: Option<String>,
    pub category: Category,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DownloadEvent {
    Added { item: DownloadItem },
    Updated { item: DownloadItem },
    Removed { id: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_legacy_settings_deserialize_with_defaults() {
        let legacy = r#"{
            "default_save_dir": "D:\\Downloads",
            "default_threads": 16,
            "max_concurrent_downloads": 3,
            "speed_limit_kbps": 0,
            "theme": "modern-dark",
            "clipboard_monitor": false
        }"#;
        let parsed: AppSettings = serde_json::from_str(legacy).unwrap();
        assert_eq!(parsed.default_save_dir, "D:\\Downloads");
        assert_eq!(parsed.theme, "modern-dark");
        assert!(!parsed.clipboard_monitor);
        assert!(!parsed.launch_on_startup);
        assert!(parsed.minimize_to_tray_on_close);
        assert!(parsed.auto_check_updates);
        assert_eq!(parsed.update_repo, "hoangpro1234/OpenIDM");
        assert!(parsed.organize_by_category);
    }
}
