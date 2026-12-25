import { useEffect, useMemo, useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import {
  PlusCircle,
  Play,
  Pause,
  Square,
  Trash2,
  Settings,
  FolderOpen,
  FileArchive,
  FileText,
  Music,
  Cpu,
  Video,
  Layers,
  Clock,
  CheckCircle2,
  Search,
  Info,
  Puzzle,
  Download,
  RefreshCw,
  ExternalLink,
  Power,
} from "lucide-react";
import {
  AppSettings,
  Category,
  DownloadEvent,
  DownloadItem,
  ThemeMode,
  UpdateInfo,
  formatBytes,
  formatEta,
  formatSpeed,
} from "./types";
import { AddDownloadModal } from "./components/AddDownloadModal";
import { OptionsModal } from "./components/OptionsModal";
import { ProgressModal } from "./components/ProgressModal";

type FilterKey =
  | "all"
  | "unfinished"
  | "finished"
  | Category;

const DEFAULT_SETTINGS: AppSettings = {
  default_save_dir: "",
  default_threads: 16,
  max_concurrent_downloads: 3,
  speed_limit_kbps: 0,
  theme: "classic",
  clipboard_monitor: false,
  launch_on_startup: false,
  minimize_to_tray_on_close: true,
  auto_check_updates: true,
  update_repo: "hoangpro1234/OpenIDM",
  organize_by_category: true,
};

export function App() {
  const [downloads, setDownloads] = useState<DownloadItem[]>([]);
  const [settings, setSettings] = useState<AppSettings>(DEFAULT_SETTINGS);
  const [filter, setFilter] = useState<FilterKey>("all");
  const [search, setSearch] = useState("");
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const [showAddModal, setShowAddModal] = useState(false);
  const [capturedUrl, setCapturedUrl] = useState("");
  const [showOptions, setShowOptions] = useState(false);
  const [showExtModal, setShowExtModal] = useState(false);
  const [extPathCopied, setExtPathCopied] = useState("");
  const [copiedBtn, setCopiedBtn] = useState(false);
  const [detailId, setDetailId] = useState<string | null>(null);
  const [updateInfo, setUpdateInfo] = useState<UpdateInfo | null>(null);
  const [dismissedUpdate, setDismissedUpdate] = useState(false);
  const [showAboutModal, setShowAboutModal] = useState(false);
  const [checkingUpdate, setCheckingUpdate] = useState(false);
  const [updateError, setUpdateError] = useState<string | null>(null);
  const [appVersion, setAppVersion] = useState("0.1.6");
  const [extensionOutdated, setExtensionOutdated] = useState(false);

  async function refreshAll(): Promise<AppSettings> {
    const [list, cfg, ver] = await Promise.all([
      invoke<DownloadItem[]>("list_downloads"),
      invoke<AppSettings>("get_settings"),
      invoke<string>("get_app_version").catch(() => "0.1.6"),
    ]);
    setDownloads(list);
    setSettings(cfg);
    setAppVersion(ver);
    return cfg;
  }

  async function handleCheckUpdates(silent = false, repoOverride?: string) {
    setCheckingUpdate(true);
    setUpdateError(null);
    try {
      const info = await invoke<UpdateInfo>("check_for_updates", {
        repoOverride: repoOverride ?? null,
      });
      setUpdateInfo(info);
      if (info.has_update) {
        setDismissedUpdate(false);
      }
    } catch (e) {
      if (!silent) {
        setUpdateError(String(e));
      }
    } finally {
      setCheckingUpdate(false);
    }
  }

  function handleDownloadUpdate(info: UpdateInfo) {
    if (info.download_url) {
      setCapturedUrl(info.download_url);
      setShowAboutModal(false);
      setShowAddModal(true);
    } else if (info.release_url) {
      invoke("open_url", { url: info.release_url });
    }
  }

  useEffect(() => {
    refreshAll().then((cfg) => {
      if (cfg.auto_check_updates && cfg.update_repo.trim()) {
        handleCheckUpdates(true, cfg.update_repo);
      }
    });
    const unlistenPromise = listen<DownloadEvent>("download-event", (event) => {
      const payload = event.payload;
      setDownloads((prev) => {
        if (payload.type === "added") {
          return [payload.item, ...prev.filter((d) => d.id !== payload.item.id)];
        }
        if (payload.type === "updated") {
          const exists = prev.some((d) => d.id === payload.item.id);
          if (!exists) return [payload.item, ...prev];
          return prev.map((d) => (d.id === payload.item.id ? payload.item : d));
        }
        if (payload.type === "removed") {
          return prev.filter((d) => d.id !== payload.id);
        }
        return prev;
      });
    });

    const unlistenCapturePromise = listen<string>("capture-url", (event) => {
      if (event.payload) {
        setCapturedUrl(event.payload);
        setShowAddModal(true);
      }
    });

    const unlistenUpdatePromise = listen("check-updates", () => {
      setShowAboutModal(true);
      handleCheckUpdates(false);
    });

    const unlistenExtOutdatedPromise = listen("extension-outdated", () => {
      setExtensionOutdated(true);
    });

    const unlistenExtOkPromise = listen("extension-ok", () => {
      setExtensionOutdated(false);
    });

    return () => {
      unlistenPromise.then((unlisten) => unlisten());
      unlistenCapturePromise.then((unlisten) => unlisten());
      unlistenUpdatePromise.then((unlisten) => unlisten());
      unlistenExtOutdatedPromise.then((unlisten) => unlisten());
      unlistenExtOkPromise.then((unlisten) => unlisten());
    };
  }, []);

  const selectedItem = useMemo(
    () => downloads.find((d) => d.id === selectedId) ?? null,
    [downloads, selectedId]
  );

  const detailItem = useMemo(
    () => downloads.find((d) => d.id === detailId) ?? null,
    [downloads, detailId]
  );

  const filteredDownloads = useMemo(() => {
    return downloads.filter((d) => {
      if (filter === "unfinished" && d.status === "completed") return false;
      if (filter === "finished" && d.status !== "completed") return false;
      if (
        filter !== "all" &&
        filter !== "unfinished" &&
        filter !== "finished" &&
        d.category !== filter
      ) {
        return false;
      }
      if (search.trim()) {
        const q = search.toLowerCase();
        return (
          d.filename.toLowerCase().includes(q) || d.url.toLowerCase().includes(q)
        );
      }
      return true;
    });
  }, [downloads, filter, search]);

  const counts = useMemo(() => {
    const c: Record<FilterKey, number> = {
      all: downloads.length,
      unfinished: 0,
      finished: 0,
      compressed: 0,
      documents: 0,
      music: 0,
      programs: 0,
      video: 0,
      general: 0,
    };
    for (const d of downloads) {
      if (d.status === "completed") c.finished += 1;
      else c.unfinished += 1;
      c[d.category] = (c[d.category] || 0) + 1;
    }
    return c;
  }, [downloads]);

  const totalSpeed = useMemo(
    () =>
      downloads
        .filter((d) => d.status === "downloading")
        .reduce((acc, d) => acc + d.speed_bps, 0),
    [downloads]
  );

  const activeCount = useMemo(
    () => downloads.filter((d) => d.status === "downloading").length,
    [downloads]
  );

  async function handleSaveSettings(next: AppSettings) {
    await invoke("update_settings", { settings: next });
    setSettings(next);
  }

  async function handleThemeChange(theme: ThemeMode) {
    const next = { ...settings, theme };
    await handleSaveSettings(next);
  }

  async function handleResume(id: string) {
    await invoke("start_download", { id });
  }

  async function handlePause(id: string) {
    await invoke("pause_download", { id });
  }

  async function handleStopAll() {
    const active = downloads.filter((d) => d.status === "downloading");
    await Promise.all(active.map((d) => invoke("pause_download", { id: d.id })));
  }

  async function handleDelete(id: string, deleteFile = false) {
    await invoke("remove_download", { id, deleteFile });
    if (selectedId === id) setSelectedId(null);
    if (detailId === id) setDetailId(null);
  }

  async function handleDeleteCompleted() {
    const completed = downloads.filter((d) => d.status === "completed");
    await Promise.all(
      completed.map((d) => invoke("remove_download", { id: d.id, deleteFile: false }))
    );
  }

  async function handleOpenFolder(dir: string) {
    await invoke("open_folder", { path: dir });
  }

  async function handlePrepareExtension(browser: "chrome" | "edge" | "none") {
    const p = await invoke<string>("prepare_browser_extension", { browser });
    setExtPathCopied(p);
  }

  async function openAddModalFromClipboard() {
    const clipUrl = await invoke<string | null>("read_clipboard_url").catch(() => null);
    setCapturedUrl(clipUrl ?? "");
    setShowAddModal(true);
  }

  async function handleAdded(createdId?: string, startedNow?: boolean) {
    await refreshAll();
    if (createdId && startedNow) {
      setSelectedId(createdId);
      setDetailId(createdId);
    }
  }

  async function handleRowDoubleClick(item: DownloadItem) {
    if (item.status === "completed") {
      const fullPath = `${item.save_dir}\\${item.filename}`;
      await invoke("open_file", { path: fullPath });
    } else {
      setDetailId(item.id);
    }
  }

  return (
    <div className="app-shell" data-theme={settings.theme}>
      {/* Menu Bar */}
      <div className="menubar">
        <div className="menubar-items">
          <button className="menu-btn" onClick={openAddModalFromClipboard}>
            Tasks
          </button>
          <button
            className="menu-btn"
            onClick={() => selectedItem && handleOpenFolder(selectedItem.save_dir)}
          >
            File
          </button>
          <button className="menu-btn" onClick={() => setShowOptions(true)}>
            Downloads
          </button>
          <button
            className="menu-btn"
            onClick={() =>
              handleThemeChange(
                settings.theme === "classic"
                  ? "modern-light"
                  : settings.theme === "modern-light"
                  ? "modern-dark"
                  : "classic"
              )
            }
          >
            View
          </button>
          <button
            className="menu-btn"
            onClick={() => {
              setShowAboutModal(true);
              if (settings.update_repo.trim()) {
                handleCheckUpdates(false, settings.update_repo);
              }
            }}
          >
            Help
          </button>
        </div>

        <div className="theme-switcher">
          <button
            className={`theme-pill ${settings.theme === "classic" ? "active" : ""}`}
            onClick={() => handleThemeChange("classic")}
          >
            Classic IDM
          </button>
          <button
            className={`theme-pill ${settings.theme === "modern-light" ? "active" : ""}`}
            onClick={() => handleThemeChange("modern-light")}
          >
            Modern Light
          </button>
          <button
            className={`theme-pill ${settings.theme === "modern-dark" ? "active" : ""}`}
            onClick={() => handleThemeChange("modern-dark")}
          >
            Modern Dark
          </button>
        </div>
      </div>

      {/* Toolbar */}
      <div className="toolbar">
        <button className="tool-btn" onClick={openAddModalFromClipboard}>
          <PlusCircle size={20} color="#16a34a" />
          <span>Add URL</span>
        </button>

        <button
          className="tool-btn"
          disabled={!selectedItem || selectedItem.status === "completed" || selectedItem.status === "downloading"}
          onClick={() => selectedItem && handleResume(selectedItem.id)}
        >
          <Play size={20} color="#2563eb" />
          <span>Resume</span>
        </button>

        <button
          className="tool-btn"
          disabled={!selectedItem || selectedItem.status !== "downloading"}
          onClick={() => selectedItem && handlePause(selectedItem.id)}
        >
          <Pause size={20} color="#d97706" />
          <span>Pause</span>
        </button>

        <button
          className="tool-btn"
          disabled={activeCount === 0}
          onClick={handleStopAll}
        >
          <Square size={20} color="#dc2626" />
          <span>Stop All</span>
        </button>

        <div className="tool-sep" />

        <button
          className="tool-btn"
          disabled={!selectedItem}
          onClick={() => selectedItem && handleDelete(selectedItem.id, false)}
        >
          <Trash2 size={20} color="#ef4444" />
          <span>Delete</span>
        </button>

        <button
          className="tool-btn"
          disabled={counts.finished === 0}
          onClick={handleDeleteCompleted}
        >
          <CheckCircle2 size={20} color="#64748b" />
          <span>Clear Done</span>
        </button>

        <div className="tool-sep" />

        <button
          className="tool-btn"
          disabled={!selectedItem}
          onClick={() => selectedItem && setDetailId(selectedItem.id)}
        >
          <Info size={20} color="#0284c7" />
          <span>Details</span>
        </button>

        <button
          className="tool-btn"
          disabled={!selectedItem}
          onClick={() => selectedItem && handleOpenFolder(selectedItem.save_dir)}
        >
          <FolderOpen size={20} color="#ca8a04" />
          <span>Open Dir</span>
        </button>

        <button className="tool-btn" onClick={() => setShowOptions(true)}>
          <Settings size={20} color="#475569" />
          <span>Options</span>
        </button>

        <button
          className="tool-btn"
          onClick={() => {
            setShowExtModal(true);
            handlePrepareExtension("none");
          }}
        >
          <Puzzle size={20} color="#7c3aed" />
          <span>Extension</span>
        </button>

        <div className="search-box">
          <Search size={14} opacity={0.6} />
          <input
            type="text"
            placeholder="Filter downloads..."
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
        </div>
      </div>

      {/* Outdated Browser Extension Warning Bar */}
      {extensionOutdated && (
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 10,
            padding: "6px 12px",
            background: "#fef3c7",
            color: "#92400e",
            borderBottom: "1px solid #f59e0b",
            fontSize: 12.5,
          }}
        >
          <span>
            Browser Extension đang chạy bản cũ (chưa gửi được Cookie cho Gmail / Google Drive /
            ChatGPT). Hãy mở <strong>edge://extensions</strong> hoặc{" "}
            <strong>chrome://extensions</strong> và bấm <strong>Reload (↻)</strong> thẻ{" "}
            <strong>OpenIDM Integration Module</strong>.
          </span>
          <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <button
              className="btn"
              style={{ padding: "3px 10px", fontSize: 12, whiteSpace: "nowrap" }}
              onClick={() => {
                setShowExtModal(true);
                handlePrepareExtension("none");
              }}
            >
              Extension Setup
            </button>
            <button
              className="menu-btn"
              style={{ color: "inherit" }}
              onClick={() => setExtensionOutdated(false)}
              title="Dismiss"
            >
              ✕
            </button>
          </div>
        </div>
      )}

      {/* Update Notification Bar */}
      {updateInfo?.has_update && !dismissedUpdate && (
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            gap: 10,
            padding: "6px 12px",
            background: "var(--bg-selected)",
            color: "var(--fg-selected)",
            borderBottom: "1px solid var(--border-color)",
            fontSize: 12.5,
          }}
        >
          <span>
            <Download size={14} style={{ verticalAlign: "middle", marginRight: 6 }} />
            <strong>OpenIDM v{updateInfo.latest_version}</strong> is available! (Current: v
            {updateInfo.current_version})
          </span>
          <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
            <button
              className="btn btn-primary"
              style={{ padding: "3px 10px", fontSize: 12 }}
              onClick={() => handleDownloadUpdate(updateInfo)}
            >
              Download Update
            </button>
            <button
              className="btn"
              style={{ padding: "3px 10px", fontSize: 12 }}
              onClick={() => setShowAboutModal(true)}
            >
              Release Notes
            </button>
            <button
              className="menu-btn"
              style={{ color: "inherit" }}
              onClick={() => setDismissedUpdate(true)}
              title="Dismiss"
            >
              ✕
            </button>
          </div>
        </div>
      )}

      {/* Main Workspace */}
      <div className="workspace">
        {/* Sidebar Categories */}
        <aside className="sidebar">
          <div
            className={`cat-item ${filter === "all" ? "active" : ""}`}
            onClick={() => setFilter("all")}
          >
            <span className="cat-left">
              <Layers size={15} /> All Downloads
            </span>
            <span className="cat-count">{counts.all}</span>
          </div>

          <div
            className={`cat-item ${filter === "compressed" ? "active" : ""}`}
            onClick={() => setFilter("compressed")}
          >
            <span className="cat-left">
              <FileArchive size={15} /> Compressed
            </span>
            <span className="cat-count">{counts.compressed}</span>
          </div>

          <div
            className={`cat-item ${filter === "documents" ? "active" : ""}`}
            onClick={() => setFilter("documents")}
          >
            <span className="cat-left">
              <FileText size={15} /> Documents
            </span>
            <span className="cat-count">{counts.documents}</span>
          </div>

          <div
            className={`cat-item ${filter === "music" ? "active" : ""}`}
            onClick={() => setFilter("music")}
          >
            <span className="cat-left">
              <Music size={15} /> Music
            </span>
            <span className="cat-count">{counts.music}</span>
          </div>

          <div
            className={`cat-item ${filter === "programs" ? "active" : ""}`}
            onClick={() => setFilter("programs")}
          >
            <span className="cat-left">
              <Cpu size={15} /> Programs
            </span>
            <span className="cat-count">{counts.programs}</span>
          </div>

          <div
            className={`cat-item ${filter === "video" ? "active" : ""}`}
            onClick={() => setFilter("video")}
          >
            <span className="cat-left">
              <Video size={15} /> Video
            </span>
            <span className="cat-count">{counts.video}</span>
          </div>

          <div className="cat-divider" />

          <div
            className={`cat-item ${filter === "unfinished" ? "active" : ""}`}
            onClick={() => setFilter("unfinished")}
          >
            <span className="cat-left">
              <Clock size={15} /> Unfinished
            </span>
            <span className="cat-count">{counts.unfinished}</span>
          </div>

          <div
            className={`cat-item ${filter === "finished" ? "active" : ""}`}
            onClick={() => setFilter("finished")}
          >
            <span className="cat-left">
              <CheckCircle2 size={15} /> Finished
            </span>
            <span className="cat-count">{counts.finished}</span>
          </div>
        </aside>

        {/* Download List Table */}
        <main className="table-pane">
          <div className="table-scroll">
            <table className="dl-table">
              <thead>
                <tr>
                  <th>File Name</th>
                  <th>Size</th>
                  <th>Status</th>
                  <th>Time Left</th>
                  <th>Transfer Rate</th>
                  <th>Threads</th>
                  <th>URL</th>
                </tr>
              </thead>
              <tbody>
                {filteredDownloads.length === 0 ? (
                  <tr>
                    <td
                      colSpan={7}
                      style={{
                        textAlign: "center",
                        padding: 40,
                        color: "var(--fg-muted)",
                      }}
                    >
                      No downloads yet. Click <strong>Add URL</strong> to start downloading.
                    </td>
                  </tr>
                ) : (
                  filteredDownloads.map((item) => {
                    const pct =
                      item.total_size && item.total_size > 0
                        ? Math.min(100, (item.downloaded_size / item.total_size) * 100)
                        : item.status === "completed"
                        ? 100
                        : 0;

                    return (
                      <tr
                        key={item.id}
                        className={selectedId === item.id ? "selected" : ""}
                        onClick={() => setSelectedId(item.id)}
                        onDoubleClick={() => handleRowDoubleClick(item)}
                      >
                        <td title={item.filename}>{item.filename}</td>
                        <td>{formatBytes(item.total_size)}</td>
                        <td>
                          <div className="progress-cell">
                            <div className="progress-track">
                              <div
                                className={`progress-fill ${
                                  item.status === "completed"
                                    ? "completed"
                                    : item.status === "error"
                                    ? "error"
                                    : ""
                                }`}
                                style={{ width: `${pct}%` }}
                              />
                            </div>
                            <span style={{ minWidth: 72, fontSize: 11.5 }}>
                              {item.status === "completed"
                                ? "Complete"
                                : item.status === "error"
                                ? "Error"
                                : `${pct.toFixed(1)}% (${item.status})`}
                            </span>
                          </div>
                        </td>
                        <td>{formatEta(item.eta_seconds)}</td>
                        <td>{formatSpeed(item.speed_bps)}</td>
                        <td>{item.threads}</td>
                        <td title={item.url}>{item.url}</td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </main>
      </div>

      {/* Status Bar */}
      <footer className="statusbar">
        <span>
          Items: {filteredDownloads.length} | Active: {activeCount}
        </span>
        <span>
          Total Speed: <strong>{formatSpeed(totalSpeed) || "0 B/s"}</strong>
          {settings.speed_limit_kbps > 0
            ? ` (Limit: ${settings.speed_limit_kbps} KB/s)`
            : " (Unlimited)"}
        </span>
      </footer>

      {showAddModal && (
        <AddDownloadModal
          settings={settings}
          initialUrl={capturedUrl}
          onClose={() => {
            setShowAddModal(false);
            setCapturedUrl("");
          }}
          onAdded={handleAdded}
        />
      )}

      {showExtModal && (
        <div className="modal-backdrop" onClick={() => setShowExtModal(false)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-header">
              <span>Browser Extension Setup (Chrome / Edge)</span>
              <button className="menu-btn" onClick={() => setShowExtModal(false)}>
                ✕
              </button>
            </div>
            <div className="modal-body" style={{ fontSize: 13, lineHeight: 1.5 }}>
              <div className="form-row">
                <label>Extension folder path:</label>
                <div className="input-group">
                  <input
                    type="text"
                    readOnly
                    value={extPathCopied || "Loading..."}
                    onFocus={(e) => e.target.select()}
                    style={{ fontFamily: "monospace", fontSize: 12 }}
                  />
                  <button
                    className="btn"
                    onClick={async () => {
                      if (!extPathCopied) return;
                      await navigator.clipboard.writeText(extPathCopied);
                      setCopiedBtn(true);
                      setTimeout(() => setCopiedBtn(false), 1800);
                    }}
                  >
                    {copiedBtn ? "Copied!" : "Copy"}
                  </button>
                  <button
                    className="btn"
                    onClick={() => extPathCopied && handleOpenFolder(extPathCopied)}
                  >
                    <FolderOpen size={14} style={{ verticalAlign: "middle" }} />
                  </button>
                </div>
              </div>
              <ol style={{ paddingLeft: 18, display: "flex", flexDirection: "column", gap: 4 }}>
                <li>Click <strong>Open Chrome</strong> or <strong>Open Edge</strong> below.</li>
                <li>Turn on <strong>Developer mode</strong> (top-right).</li>
                <li>Click <strong>Load unpacked</strong>, press <strong>Ctrl+V</strong>, and select the folder.</li>
              </ol>
            </div>
            <div className="modal-footer">
              <button className="btn" onClick={() => handlePrepareExtension("chrome")}>
                Open Chrome
              </button>
              <button className="btn btn-primary" onClick={() => handlePrepareExtension("edge")}>
                Open Edge
              </button>
              <button className="btn" onClick={() => setShowExtModal(false)}>
                Close
              </button>
            </div>
          </div>
        </div>
      )}

      {showOptions && (
        <OptionsModal
          settings={settings}
          onClose={() => setShowOptions(false)}
          onSave={handleSaveSettings}
        />
      )}

      {detailItem && (
        <ProgressModal
          item={detailItem}
          onClose={() => setDetailId(null)}
          onPause={handlePause}
          onResume={handleResume}
          onOpenFolder={handleOpenFolder}
        />
      )}

      {showAboutModal && (
        <div className="modal-backdrop" onClick={() => setShowAboutModal(false)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-header">
              <span>About OpenIDM & Updates</span>
              <button className="menu-btn" onClick={() => setShowAboutModal(false)}>
                ✕
              </button>
            </div>
            <div className="modal-body" style={{ fontSize: 13, lineHeight: 1.5 }}>
              <div>
                <strong>OpenIDM v{appVersion}</strong> — Open-Source Multi-Threaded Download Manager (Rust + Tauri)
              </div>
              <div style={{ fontSize: 12, color: "var(--fg-muted)" }}>
                GitHub Update Repo:{" "}
                <strong>{settings.update_repo.trim() || "Not configured (set in Options)"}</strong>
              </div>

              {updateError && (
                <div style={{ color: "#ef4444", fontSize: 12 }}>{updateError}</div>
              )}

              {updateInfo && !updateError && (
                <div
                  style={{
                    padding: "8px 10px",
                    background: "var(--bg-app)",
                    border: "1px solid var(--border-color)",
                    borderRadius: 4,
                    fontSize: 12.5,
                  }}
                >
                  {updateInfo.has_update ? (
                    <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                      <strong style={{ color: "#16a34a" }}>
                        New version available: v{updateInfo.latest_version}
                      </strong>
                      {updateInfo.release_notes && (
                        <pre
                          className="selectable"
                          style={{
                            whiteSpace: "pre-wrap",
                            fontFamily: "inherit",
                            maxHeight: 140,
                            overflowY: "auto",
                            fontSize: 12,
                          }}
                        >
                          {updateInfo.release_notes}
                        </pre>
                      )}
                    </div>
                  ) : (
                    <span>
                      You are running the latest version (<strong>v{updateInfo.current_version}</strong>).
                    </span>
                  )}
                </div>
              )}
            </div>
            <div className="modal-footer" style={{ justifyContent: "space-between" }}>
              <button
                className="btn"
                onClick={() => invoke("quit_app")}
                title="Completely exit OpenIDM from system tray"
              >
                <Power size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                Exit OpenIDM
              </button>
              <div style={{ display: "flex", gap: 8 }}>
                <button
                  className="btn"
                  onClick={() => handleCheckUpdates(false, settings.update_repo)}
                  disabled={checkingUpdate}
                >
                  <RefreshCw size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                  {checkingUpdate ? "Checking..." : "Check for Updates"}
                </button>
                {(updateInfo?.release_url || settings.update_repo.trim()) && (
                  <button
                    className="btn"
                    onClick={() =>
                      invoke("open_url", {
                        url:
                          updateInfo?.release_url ||
                          `https://github.com/${settings.update_repo.trim().replace(/^https?:\/\/github\.com\//i, "")}`,
                      })
                    }
                  >
                    <ExternalLink size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                    Open GitHub
                  </button>
                )}
                {updateInfo?.has_update && (
                  <button
                    className="btn btn-primary"
                    onClick={() => handleDownloadUpdate(updateInfo)}
                  >
                    Download Update
                  </button>
                )}
                <button className="btn" onClick={() => setShowAboutModal(false)}>
                  Close
                </button>
              </div>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

export default App;
