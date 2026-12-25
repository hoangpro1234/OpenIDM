import { useState, useEffect } from "react";
import { invoke } from "@tauri-apps/api/core";
import { open } from "@tauri-apps/plugin-dialog";
import { X, FolderOpen, Search, Zap, Film } from "lucide-react";
import {
  AppSettings,
  Category,
  DownloadItem,
  MediaFormatOption,
  MediaProbeResult,
  UrlProbeResult,
  categoryFolderName,
  detectCategoryFromName,
  formatBytes,
  isMediaUrl,
} from "../types";

const BEST_MEDIA_SELECTOR =
  "bv*[height>=1440][protocol=https][ext=mp4]+ba[protocol=https][ext=m4a]/bv*[vcodec^=avc1][protocol=https]+ba[protocol=https][ext=m4a]/bv*[protocol=https][ext=mp4]+ba[protocol=https][ext=m4a]/bv*[protocol=https]+ba[protocol=https]/bv*+ba/b";
const AUDIO_MEDIA_SELECTOR = "ba[ext=m4a][protocol=https]/ba[protocol=https]/ba/b";

const FALLBACK_MEDIA_FORMATS: MediaFormatOption[] = [
  { format_id: BEST_MEDIA_SELECTOR, label: "Best Quality (Auto MP4)", ext: "mp4", height: null, is_audio_only: false },
  { format_id: AUDIO_MEDIA_SELECTOR, label: "Audio Only - MP3", ext: "mp3", height: null, is_audio_only: true },
];

interface Props {
  settings: AppSettings;
  initialUrl?: string;
  onClose: () => void;
  onAdded: (createdId?: string, startedNow?: boolean) => void;
}

export function AddDownloadModal({ settings, initialUrl = "", onClose, onAdded }: Props) {
  const [url, setUrl] = useState(initialUrl);
  const [filename, setFilename] = useState("");
  const [saveDir, setSaveDir] = useState(settings.default_save_dir);
  const [customDirChosen, setCustomDirChosen] = useState(false);
  const [threads, setThreads] = useState(settings.default_threads);
  const [probe, setProbe] = useState<UrlProbeResult | null>(null);
  const [mediaProbe, setMediaProbe] = useState<MediaProbeResult | null>(null);
  const [selectedFormatId, setSelectedFormatId] = useState(BEST_MEDIA_SELECTOR);
  const [probing, setProbing] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const isMedia = Boolean(mediaProbe) || isMediaUrl(url);

  useEffect(() => {
    if (customDirChosen) return;
    const base = settings.default_save_dir.replace(/[\\/]+$/, "");
    if (!base) return;
    if (!settings.organize_by_category) {
      setSaveDir(base);
      return;
    }
    let cat: Category;
    if (isMedia) {
      const availableFormats = mediaProbe?.formats ?? FALLBACK_MEDIA_FORMATS;
      const fmt = availableFormats.find((f) => f.format_id === selectedFormatId);
      const audioOnly = fmt?.is_audio_only ?? selectedFormatId === AUDIO_MEDIA_SELECTOR;
      cat = audioOnly ? "music" : "video";
    } else {
      cat = probe?.category ?? detectCategoryFromName(filename || url);
    }
    const sub = categoryFolderName(cat);
    setSaveDir(sub ? `${base}\\${sub}` : base);
  }, [
    customDirChosen,
    isMedia,
    selectedFormatId,
    mediaProbe,
    probe,
    filename,
    url,
    settings.default_save_dir,
    settings.organize_by_category,
  ]);

  useEffect(() => {
    if (initialUrl) {
      setUrl(initialUrl);
      setFilename("");
      setCustomDirChosen(false);
      handleProbe(initialUrl, true);
    }
  }, [initialUrl]);

  async function handleProbe(targetUrl = url, force = false) {
    if (probing && !force) return;
    const trimmed = targetUrl.trim();
    if (!trimmed.startsWith("http://") && !trimmed.startsWith("https://")) {
      return;
    }
    setProbing(true);
    setError(null);
    setProbe(null);
    setMediaProbe(null);

    try {
      if (isMediaUrl(trimmed)) {
        const res = await invoke<MediaProbeResult>("probe_media", { url: trimmed });
        setMediaProbe(res);
        setFilename(res.title);
        if (res.formats.length > 0) {
          setSelectedFormatId(res.formats[0].format_id);
        }
      } else {
        const res = await invoke<UrlProbeResult>("probe_url", { url: trimmed });
        setProbe(res);
        setFilename(res.filename);
      }
    } catch (e) {
      setError(String(e));
    } finally {
      setProbing(false);
    }
  }

  async function handleBrowseDir() {
    const selected = await open({
      directory: true,
      multiple: false,
      defaultPath: saveDir,
    });
    if (typeof selected === "string") {
      setCustomDirChosen(true);
      setSaveDir(selected);
    }
  }

  async function handleSubmit(startNow: boolean) {
    const trimmed = url.trim();
    if (!trimmed) {
      setError("Please enter a valid HTTP/HTTPS URL.");
      return;
    }
    setSubmitting(true);
    setError(null);
    try {
      let created: DownloadItem;
      if (mediaProbe || isMediaUrl(trimmed)) {
        const availableFormats = mediaProbe?.formats ?? FALLBACK_MEDIA_FORMATS;
        const fmt = availableFormats.find((f) => f.format_id === selectedFormatId);
        created = await invoke<DownloadItem>("add_media_download", {
          url: trimmed,
          formatId: selectedFormatId,
          isAudioOnly: fmt?.is_audio_only ?? selectedFormatId === AUDIO_MEDIA_SELECTOR,
          saveDir: saveDir.trim() || null,
          title: filename.trim() || mediaProbe?.title || null,
        });
        onAdded(created.id, true);
      } else {
        created = await invoke<DownloadItem>("add_download", {
          url: trimmed,
          saveDir: saveDir.trim() || null,
          filename: filename.trim() || null,
          threads,
          startNow,
        });
        onAdded(created.id, startNow);
      }
      onClose();
    } catch (e) {
      setError(String(e));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal-card" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <span>{isMedia ? "Download Video / Audio" : "Download File Info"}</span>
          <button className="menu-btn" onClick={onClose}>
            <X size={16} />
          </button>
        </div>

        <div className="modal-body">
          <div className="form-row">
            <label>URL (Address)</label>
            <div className="input-group">
              <input
                type="url"
                placeholder="https://example.com/file.zip or YouTube URL"
                value={url}
                onChange={(e) => setUrl(e.target.value)}
                onPaste={(e) => {
                  const pasted = e.clipboardData.getData("text").trim();
                  if (!probing && (pasted.startsWith("http://") || pasted.startsWith("https://"))) {
                    handleProbe(pasted);
                  }
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    handleProbe();
                  }
                }}
                autoFocus
              />
              <button className="btn" onClick={() => handleProbe()} disabled={probing}>
                <Search size={14} style={{ verticalAlign: "middle", marginRight: 4 }} />
                {probing ? "Checking..." : "Check"}
              </button>
            </div>
          </div>

          {probe && (
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                fontSize: 12,
                padding: "6px 10px",
                background: "var(--bg-app)",
                border: "1px solid var(--border-color)",
                borderRadius: 4,
              }}
            >
              <span>
                Size: <strong>{formatBytes(probe.total_size)}</strong>
              </span>
              <span>
                Resume:{" "}
                <strong style={{ color: probe.supports_range ? "#16a34a" : "#d97706" }}>
                  {probe.supports_range ? "Yes (Multi-thread)" : "No (Single-thread)"}
                </strong>
              </span>
            </div>
          )}

          {probe &&
            probe.content_type &&
            probe.content_type.toLowerCase().includes("text/html") &&
            !probe.filename.toLowerCase().endsWith(".html") &&
            !probe.filename.toLowerCase().endsWith(".htm") && (
              <div
                style={{
                  fontSize: 12,
                  padding: "6px 10px",
                  background: "#fef3c7",
                  color: "#92400e",
                  border: "1px solid #f59e0b",
                  borderRadius: 4,
                }}
              >
                Warning: Server returned a web/login page (HTML) instead of a direct file. If
                downloading from Gmail, Google Drive, or ChatGPT, reload the OpenIDM browser
                extension (↻) so your login cookies are sent.
              </div>
            )}

          {isMedia && (
            <div className="form-row">
              <label>
                <Film size={12} style={{ verticalAlign: "middle", marginRight: 4 }} />
                Video / Audio Quality
              </label>
              {probing && !mediaProbe ? (
                <select disabled value="">
                  <option value="">Detecting available qualities...</option>
                </select>
              ) : (
                <select
                  value={selectedFormatId}
                  onChange={(e) => setSelectedFormatId(e.target.value)}
                >
                  {(mediaProbe?.formats ?? FALLBACK_MEDIA_FORMATS).map((f) => (
                    <option key={f.format_id} value={f.format_id}>
                      {f.label}
                    </option>
                  ))}
                </select>
              )}
            </div>
          )}

          <div className="form-row">
            <label>{isMedia ? "Video Title / File Name" : "Save As (File Name)"}</label>
            <input
              type="text"
              placeholder="Auto-detected from server"
              value={filename}
              onChange={(e) => setFilename(e.target.value)}
            />
          </div>

          <div className="form-row">
            <label>Save To Folder</label>
            <div className="input-group">
              <input
                type="text"
                value={saveDir}
                onChange={(e) => {
                  setCustomDirChosen(true);
                  setSaveDir(e.target.value);
                }}
              />
              <button className="btn" onClick={handleBrowseDir}>
                <FolderOpen size={14} style={{ verticalAlign: "middle" }} />
              </button>
            </div>
          </div>

          {!isMedia && (
            <div className="form-row">
              <label>
                <Zap size={12} style={{ verticalAlign: "middle", marginRight: 4 }} />
                Connections / Threads: {threads}
              </label>
              <input
                type="range"
                min={1}
                max={32}
                value={threads}
                onChange={(e) => setThreads(Number(e.target.value))}
              />
            </div>
          )}

          {error && <div style={{ color: "#ef4444", fontSize: 12 }}>{error}</div>}
        </div>

        <div className="modal-footer">
          <button className="btn" onClick={onClose} disabled={submitting}>
            Cancel
          </button>
          {!isMedia && (
            <button className="btn" onClick={() => handleSubmit(false)} disabled={submitting}>
              Download Later
            </button>
          )}
          <button
            className="btn btn-primary"
            onClick={() => handleSubmit(true)}
            disabled={submitting}
          >
            Start Download
          </button>
        </div>
      </div>
    </div>
  );
}
