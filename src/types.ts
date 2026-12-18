export type DownloadStatus =
  | "queued"
  | "downloading"
  | "paused"
  | "completed"
  | "error";

export type Category =
  | "compressed"
  | "documents"
  | "music"
  | "programs"
  | "video"
  | "general";

export type ThemeMode = "classic" | "modern-light" | "modern-dark";

export interface ChunkState {
  index: number;
  start: number;
  end: number;
  downloaded: number;
  completed: boolean;
}

export interface DownloadItem {
  id: string;
  url: string;
  filename: string;
  save_dir: string;
  category: Category;
  total_size: number | null;
  downloaded_size: number;
  status: DownloadStatus;
  supports_range: boolean;
  threads: number;
  speed_bps: number;
  eta_seconds: number | null;
  error_message: string | null;
  chunks: ChunkState[];
  queue_name: string;
  created_at: string;
  completed_at: string | null;
  sha256: string | null;
}

export interface AppSettings {
  default_save_dir: string;
  default_threads: number;
  max_concurrent_downloads: number;
  speed_limit_kbps: number;
  theme: ThemeMode;
  clipboard_monitor: boolean;
  launch_on_startup: boolean;
  minimize_to_tray_on_close: boolean;
  auto_check_updates: boolean;
  update_repo: string;
}

export interface UpdateInfo {
  current_version: string;
  latest_version: string;
  has_update: boolean;
  release_url: string;
  download_url: string | null;
  release_notes: string;
  published_at: string | null;
}

export interface UrlProbeResult {
  url: string;
  filename: string;
  total_size: number | null;
  supports_range: boolean;
  content_type: string | null;
  category: Category;
}

export interface MediaFormatOption {
  format_id: string;
  label: string;
  ext: string;
  height: number | null;
  is_audio_only: boolean;
}

export interface MediaProbeResult {
  url: string;
  title: string;
  duration: number | null;
  thumbnail: string | null;
  formats: MediaFormatOption[];
}

export function isMediaUrl(url: string): boolean {
  const lower = url.trim().toLowerCase();
  return (
    lower.includes("youtube.com/watch") ||
    lower.includes("youtube.com/shorts/") ||
    lower.includes("youtu.be/") ||
    lower.includes("tiktok.com/") ||
    lower.includes("vimeo.com/") ||
    lower.includes("dailymotion.com/") ||
    lower.includes("facebook.com/watch") ||
    lower.includes("fb.watch/")
  );
}

export type DownloadEvent =
  | { type: "added"; item: DownloadItem }
  | { type: "updated"; item: DownloadItem }
  | { type: "removed"; id: string };

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes == null || isNaN(bytes)) return "Unknown";
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const val = bytes / Math.pow(1024, i);
  return `${val.toFixed(i === 0 ? 0 : 2)} ${units[i]}`;
}

export function formatSpeed(bps: number): string {
  if (!bps || bps <= 0) return "";
  return `${formatBytes(bps)}/s`;
}

export function formatEta(secs: number | null | undefined): string {
  if (secs == null || secs < 0) return "";
  if (secs === 0) return "0s";
  const h = Math.floor(secs / 3600);
  const m = Math.floor((secs % 3600) / 60);
  const s = Math.floor(secs % 60);
  if (h > 0) return `${h}h ${m}m ${s}s`;
  if (m > 0) return `${m}m ${s}s`;
  return `${s}s`;
}
