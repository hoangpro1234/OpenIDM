import { useState } from "react";
import { invoke } from "@tauri-apps/api/core";
import { open } from "@tauri-apps/plugin-dialog";
import { X, FolderOpen, RefreshCw } from "lucide-react";
import { AppSettings, ThemeMode, UpdateInfo } from "../types";

interface Props {
  settings: AppSettings;
  onClose: () => void;
  onSave: (s: AppSettings) => Promise<void>;
}

export function OptionsModal({ settings, onClose, onSave }: Props) {
  const [form, setForm] = useState<AppSettings>({ ...settings });
  const [saving, setSaving] = useState(false);
  const [saveError, setSaveError] = useState<string | null>(null);
  const [checking, setChecking] = useState(false);
  const [checkMsg, setCheckMsg] = useState<{ ok: boolean; text: string } | null>(null);

  async function browseDir() {
    const selected = await open({
      directory: true,
      multiple: false,
      defaultPath: form.default_save_dir,
    });
    if (typeof selected === "string") {
      setForm({ ...form, default_save_dir: selected });
    }
  }

  async function handleCheckNow() {
    setChecking(true);
    setCheckMsg(null);
    try {
      const info = await invoke<UpdateInfo>("check_for_updates", {
        repoOverride: form.update_repo,
      });
      if (info.has_update) {
        setCheckMsg({
          ok: true,
          text: `Update available: v${info.latest_version} (current: v${info.current_version})`,
        });
      } else {
        setCheckMsg({
          ok: true,
          text: `Up to date (v${info.current_version})`,
        });
      }
    } catch (e) {
      setCheckMsg({ ok: false, text: String(e) });
    } finally {
      setChecking(false);
    }
  }

  async function handleSave() {
    setSaving(true);
    setSaveError(null);
    try {
      await onSave(form);
      onClose();
    } catch (e) {
      setSaveError(String(e));
    } finally {
      setSaving(false);
    }
  }

  return (
    <div className="modal-backdrop" onClick={onClose}>
      <div className="modal-card" onClick={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <span>OpenIDM Configuration</span>
          <button className="menu-btn" onClick={onClose}>
            <X size={16} />
          </button>
        </div>

        <div className="modal-body">
          <div className="form-row">
            <label>Default Download Folder</label>
            <div className="input-group">
              <input
                type="text"
                value={form.default_save_dir}
                onChange={(e) => setForm({ ...form, default_save_dir: e.target.value })}
              />
              <button className="btn" onClick={browseDir}>
                <FolderOpen size={14} />
              </button>
            </div>
          </div>

          <div className="form-row">
            <label>Default Max Connections (1 - 32)</label>
            <input
              type="number"
              min={1}
              max={32}
              value={form.default_threads}
              onChange={(e) =>
                setForm({ ...form, default_threads: Math.max(1, Math.min(32, Number(e.target.value) || 8)) })
              }
            />
          </div>

          <div className="form-row">
            <label>Speed Limiter (KB/s, 0 = Unlimited)</label>
            <input
              type="number"
              min={0}
              value={form.speed_limit_kbps}
              onChange={(e) =>
                setForm({ ...form, speed_limit_kbps: Math.max(0, Number(e.target.value) || 0) })
              }
            />
          </div>

          <div className="form-row">
            <label>Interface Theme</label>
            <select
              value={form.theme}
              onChange={(e) => setForm({ ...form, theme: e.target.value as ThemeMode })}
            >
              <option value="classic">Classic IDM (Windows Desktop)</option>
              <option value="modern-light">Modern Light (Fluent)</option>
              <option value="modern-dark">Modern Dark (Fluent)</option>
            </select>
          </div>

          <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 13, cursor: "pointer" }}>
            <input
              type="checkbox"
              checked={form.clipboard_monitor}
              onChange={(e) => setForm({ ...form, clipboard_monitor: e.target.checked })}
            />
            Auto-open download window when copying a link (Add URL still auto-fills from clipboard)
          </label>

          <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 13, cursor: "pointer" }}>
            <input
              type="checkbox"
              checked={form.organize_by_category}
              onChange={(e) => setForm({ ...form, organize_by_category: e.target.checked })}
            />
            Automatically organize downloads into category folders (Video, Programs, Music, ...)
          </label>

          <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 13, cursor: "pointer" }}>
            <input
              type="checkbox"
              checked={form.launch_on_startup}
              onChange={(e) => setForm({ ...form, launch_on_startup: e.target.checked })}
            />
            Start automatically with Windows (minimized to tray)
          </label>

          <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 13, cursor: "pointer" }}>
            <input
              type="checkbox"
              checked={form.minimize_to_tray_on_close}
              onChange={(e) => setForm({ ...form, minimize_to_tray_on_close: e.target.checked })}
            />
            Minimize to system tray when clicking Close (X)
          </label>

          <label style={{ display: "flex", alignItems: "center", gap: 8, fontSize: 13, cursor: "pointer" }}>
            <input
              type="checkbox"
              checked={form.auto_check_updates}
              onChange={(e) => setForm({ ...form, auto_check_updates: e.target.checked })}
            />
            Check for updates automatically on startup
          </label>

          <div className="form-row">
            <label>GitHub Repository for Updates (owner/repo)</label>
            <div className="input-group">
              <input
                type="text"
                placeholder="hoangpro1234/OpenIDM"
                value={form.update_repo}
                onChange={(e) => setForm({ ...form, update_repo: e.target.value })}
              />
              <button className="btn" onClick={handleCheckNow} disabled={checking}>
                <RefreshCw size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                {checking ? "Checking..." : "Check Now"}
              </button>
            </div>
            {checkMsg && (
              <span
                style={{
                  fontSize: 12,
                  color: checkMsg.ok ? "#16a34a" : "#ef4444",
                }}
              >
                {checkMsg.text}
              </span>
            )}
          </div>

          {saveError && (
            <div style={{ color: "#ef4444", fontSize: 12 }}>{saveError}</div>
          )}
        </div>

        <div className="modal-footer">
          <button className="btn" onClick={onClose}>
            Cancel
          </button>
          <button className="btn btn-primary" onClick={handleSave} disabled={saving}>
            {saving ? "Saving..." : "OK"}
          </button>
        </div>
      </div>
    </div>
  );
}
