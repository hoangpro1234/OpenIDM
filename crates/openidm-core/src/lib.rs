pub mod db;
pub mod engine;
pub mod media;
pub mod models;
pub mod updater;

pub use db::Database;
pub use engine::{build_chunks, extract_filename, DownloadManager};
pub use media::{find_binary, is_media_page_url, probe_media, MediaFormatOption, MediaProbeResult};
pub use models::{
    AppSettings, Category, ChunkState, DownloadEvent, DownloadItem, DownloadStatus, UrlProbeResult,
};
pub use updater::{check_github_update, is_newer_version, UpdateInfo};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_category_detection() {
        assert_eq!(Category::from_filename("movie.mp4"), Category::Video);
        assert_eq!(Category::from_filename("archive.7z"), Category::Compressed);
        assert_eq!(Category::from_filename("installer.exe"), Category::Programs);
        assert_eq!(Category::from_filename("song.flac"), Category::Music);
        assert_eq!(Category::from_filename("report.pdf"), Category::Documents);
        assert_eq!(Category::from_filename("data.unknown"), Category::General);
    }

    #[test]
    fn test_chunk_splitting() {
        let chunks = build_chunks(10 * 1024 * 1024, 8);
        assert_eq!(chunks.len(), 8);
        assert_eq!(chunks[0].start, 0);
        assert_eq!(chunks[7].end, 10 * 1024 * 1024 - 1);
        let sum: u64 = chunks.iter().map(|c| c.total_bytes()).sum();
        assert_eq!(sum, 10 * 1024 * 1024);

        // Small files should use 1 chunk
        let small = build_chunks(100 * 1024, 8);
        assert_eq!(small.len(), 1);
    }

    #[test]
    fn test_extract_filename() {
        assert_eq!(
            extract_filename("https://example.com/files/setup.exe?token=123", None),
            "setup.exe"
        );
        assert_eq!(
            extract_filename(
                "https://example.com/dl",
                Some("attachment; filename=\"my_video.mp4\"")
            ),
            "my_video.mp4"
        );
    }

    #[test]
    fn test_sqlite_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");
        let db = Database::open(&db_path).unwrap();

        let item = DownloadItem {
            id: "dl-1".to_string(),
            url: "https://example.com/test.zip".to_string(),
            filename: "test.zip".to_string(),
            save_dir: dir.path().to_string_lossy().to_string(),
            category: Category::Compressed,
            total_size: Some(1024),
            downloaded_size: 512,
            status: DownloadStatus::Paused,
            supports_range: true,
            threads: 4,
            speed_bps: 0,
            eta_seconds: None,
            error_message: None,
            chunks: build_chunks(1024, 4),
            queue_name: "Main Download Queue".to_string(),
            created_at: chrono::Utc::now(),
            completed_at: None,
            sha256: None,
        };

        db.upsert_download(&item).unwrap();
        let list = db.list_downloads().unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].filename, "test.zip");
        assert_eq!(list[0].downloaded_size, 512);
    }
}
