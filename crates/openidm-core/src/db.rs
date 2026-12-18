use crate::models::{AppSettings, Category, ChunkState, DownloadItem, DownloadStatus};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};
use std::path::Path;
use std::sync::Mutex;

pub struct Database {
    conn: Mutex<Connection>,
}

impl Database {
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path).context("Failed to open SQLite database")?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            CREATE TABLE IF NOT EXISTS downloads (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                filename TEXT NOT NULL,
                save_dir TEXT NOT NULL,
                category TEXT NOT NULL,
                total_size INTEGER,
                downloaded_size INTEGER NOT NULL,
                status TEXT NOT NULL,
                supports_range INTEGER NOT NULL,
                threads INTEGER NOT NULL,
                error_message TEXT,
                chunks_json TEXT NOT NULL,
                queue_name TEXT NOT NULL,
                created_at TEXT NOT NULL,
                completed_at TEXT,
                sha256 TEXT
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            ",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    pub fn upsert_download(&self, item: &DownloadItem) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let chunks_json = serde_json::to_string(&item.chunks)?;
        let status_str = serde_json::to_string(&item.status)?.trim_matches('"').to_string();
        let cat_str = item.category.as_str();
        conn.execute(
            "INSERT INTO downloads (
                id, url, filename, save_dir, category, total_size, downloaded_size,
                status, supports_range, threads, error_message, chunks_json,
                queue_name, created_at, completed_at, sha256
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)
            ON CONFLICT(id) DO UPDATE SET
                url=excluded.url,
                filename=excluded.filename,
                save_dir=excluded.save_dir,
                category=excluded.category,
                total_size=excluded.total_size,
                downloaded_size=excluded.downloaded_size,
                status=excluded.status,
                supports_range=excluded.supports_range,
                threads=excluded.threads,
                error_message=excluded.error_message,
                chunks_json=excluded.chunks_json,
                queue_name=excluded.queue_name,
                completed_at=excluded.completed_at,
                sha256=excluded.sha256",
            params![
                item.id,
                item.url,
                item.filename,
                item.save_dir,
                cat_str,
                item.total_size.map(|v| v as i64),
                item.downloaded_size as i64,
                status_str,
                item.supports_range as i32,
                item.threads as i64,
                item.error_message,
                chunks_json,
                item.queue_name,
                item.created_at.to_rfc3339(),
                item.completed_at.map(|d| d.to_rfc3339()),
                item.sha256,
            ],
        )?;
        Ok(())
    }

    pub fn delete_download(&self, id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM downloads WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn list_downloads(&self) -> Result<Vec<DownloadItem>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT id, url, filename, save_dir, category, total_size, downloaded_size,
                    status, supports_range, threads, error_message, chunks_json,
                    queue_name, created_at, completed_at, sha256
             FROM downloads
             ORDER BY created_at DESC",
        )?;

        let rows = stmt.query_map([], |row| {
            let cat_str: String = row.get(4)?;
            let category = match cat_str.as_str() {
                "compressed" => Category::Compressed,
                "documents" => Category::Documents,
                "music" => Category::Music,
                "programs" => Category::Programs,
                "video" => Category::Video,
                _ => Category::General,
            };

            let status_str: String = row.get(7)?;
            let mut status = match status_str.as_str() {
                "queued" => DownloadStatus::Queued,
                "downloading" => DownloadStatus::Downloading,
                "paused" => DownloadStatus::Paused,
                "completed" => DownloadStatus::Completed,
                "error" => DownloadStatus::Error,
                _ => DownloadStatus::Paused,
            };
            // On app restart, any previously active download is safely paused for resume
            if status == DownloadStatus::Downloading {
                status = DownloadStatus::Paused;
            }

            let chunks_json: String = row.get(11)?;
            let chunks: Vec<ChunkState> = serde_json::from_str(&chunks_json).unwrap_or_default();

            let created_str: String = row.get(13)?;
            let created_at = DateTime::parse_from_rfc3339(&created_str)
                .map(|d| d.with_timezone(&Utc))
                .unwrap_or_else(|_| Utc::now());

            let completed_str: Option<String> = row.get(14)?;
            let completed_at = completed_str.and_then(|s| {
                DateTime::parse_from_rfc3339(&s)
                    .ok()
                    .map(|d| d.with_timezone(&Utc))
            });

            Ok(DownloadItem {
                id: row.get(0)?,
                url: row.get(1)?,
                filename: row.get(2)?,
                save_dir: row.get(3)?,
                category,
                total_size: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                downloaded_size: row.get::<_, i64>(6)? as u64,
                status,
                supports_range: row.get::<_, i32>(8)? != 0,
                threads: row.get::<_, i64>(9)? as usize,
                speed_bps: 0,
                eta_seconds: None,
                error_message: row.get(10)?,
                chunks,
                queue_name: row.get(12)?,
                created_at,
                completed_at,
                sha256: row.get(15)?,
            })
        })?;

        let mut items = Vec::new();
        for row in rows {
            items.push(row?);
        }
        Ok(items)
    }

    pub fn load_settings(&self) -> Result<AppSettings> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT value FROM settings WHERE key = 'app_settings'")?;
        let mut rows = stmt.query([])?;
        if let Some(row) = rows.next()? {
            let json: String = row.get(0)?;
            if let Ok(mut settings) = serde_json::from_str::<AppSettings>(&json) {
                if settings.update_repo.trim().is_empty() {
                    settings.update_repo = crate::models::DEFAULT_UPDATE_REPO.to_string();
                }
                return Ok(settings);
            }
        }
        Ok(AppSettings::default())
    }

    pub fn save_settings(&self, settings: &AppSettings) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let json = serde_json::to_string(settings)?;
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ('app_settings', ?1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            params![json],
        )?;
        Ok(())
    }
}
