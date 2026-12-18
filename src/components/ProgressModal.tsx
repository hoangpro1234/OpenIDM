import { X, Pause, Play, FolderOpen } from "lucide-react";
import { DownloadItem, formatBytes, formatEta, formatSpeed } from "../types";

interface Props {
  item: DownloadItem;
  onClose: () => void;
  onPause: (id: string) => void;
  onResume: (id: string) => void;
  onOpenFolder: (dir: string) => void;
}

export function ProgressModal({ item, onClose, onPause, onResume, onOpenFolder }: Props) {
  const pct =
    item.total_size && item.total_size > 0
      ? Math.min(100, (item.downloaded_size / item.total_size) * 100)
      : 0;

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal-card" style={{ width: 560 }} onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <span>
            {pct.toFixed(1)}% - {item.filename}
          </span>
          <button className="menu-btn" onClick={onClose}>
            <X size={16} />
          </button>
        </div>

        <div className="modal-body">
          <div style={{ fontSize: 12, color: "var(--fg-muted)", wordBreak: "break-all" }}>
            {item.url}
          </div>

          <div style={{ display: "grid", gridTemplateColumns: "130px 1fr", gap: "6px 12px", fontSize: 12.5 }}>
            <span style={{ color: "var(--fg-muted)" }}>Status:</span>
            <strong style={{ textTransform: "capitalize" }}>{item.status}</strong>

            <span style={{ color: "var(--fg-muted)" }}>File Size:</span>
            <span>{formatBytes(item.total_size)}</span>

            <span style={{ color: "var(--fg-muted)" }}>Downloaded:</span>
            <span>
              {formatBytes(item.downloaded_size)} ({pct.toFixed(2)}%)
            </span>

            <span style={{ color: "var(--fg-muted)" }}>Transfer Rate:</span>
            <span>{formatSpeed(item.speed_bps) || "0 B/s"}</span>

            <span style={{ color: "var(--fg-muted)" }}>Time Left:</span>
            <span>{formatEta(item.eta_seconds) || "--"}</span>

            <span style={{ color: "var(--fg-muted)" }}>Resume Capability:</span>
            <span>{item.supports_range ? `Yes (${item.threads} connections)` : "No"}</span>

            {item.sha256 && (
              <>
                <span style={{ color: "var(--fg-muted)" }}>SHA-256:</span>
                <span style={{ fontFamily: "monospace", fontSize: 11, wordBreak: "break-all" }}>
                  {item.sha256}
                </span>
              </>
            )}
          </div>

          <div className="form-row">
            <label>Overall Progress</label>
            <div className="progress-track" style={{ height: 14 }}>
              <div
                className={`progress-fill ${item.status === "completed" ? "completed" : item.status === "error" ? "error" : ""}`}
                style={{ width: `${pct}%` }}
              />
            </div>
          </div>

          {item.chunks.length > 0 && (
            <div className="form-row">
              <label>
                Connections / Chunks ({item.threads}
                {item.chunks.length !== item.threads ? ` · ${item.chunks.length} segments` : ""})
              </label>
              <div className="chunk-bar">
                {item.chunks.map((c, idx) => {
                  const total = c.end - c.start + 1;
                  const segPct = total > 0 ? Math.min(100, (c.downloaded / total) * 100) : 0;
                  return (
                    <div
                      key={c.index}
                      className="chunk-seg"
                      style={{ flexGrow: Math.max(1, total), flexBasis: 0 }}
                      title={`Chunk #${idx + 1}: ${segPct.toFixed(1)}% (${formatBytes(total)})`}
                    >
                      <div className="chunk-seg-fill" style={{ width: `${segPct}%` }} />
                    </div>
                  );
                })}
              </div>
            </div>
          )}

          {item.error_message && (
            <div style={{ color: "#ef4444", fontSize: 12 }}>Error: {item.error_message}</div>
          )}
        </div>

        <div className="modal-footer">
          <button className="btn" onClick={() => onOpenFolder(item.save_dir)}>
            <FolderOpen size={14} style={{ verticalAlign: "middle", marginRight: 4 }} />
            Open Folder
          </button>
          {item.status === "downloading" ? (
            <button className="btn" onClick={() => onPause(item.id)}>
              <Pause size={14} style={{ verticalAlign: "middle", marginRight: 4 }} />
              Pause
            </button>
          ) : item.status !== "completed" ? (
            <button className="btn btn-primary" onClick={() => onResume(item.id)}>
              <Play size={14} style={{ verticalAlign: "middle", marginRight: 4 }} />
              Resume
            </button>
          ) : null}
          <button className="btn" onClick={onClose}>
            Close
          </button>
        </div>
      </div>
    </div>
  );
}
