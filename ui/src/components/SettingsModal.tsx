import { useEffect, useState } from 'react';
import { open } from '@tauri-apps/plugin-dialog';

import { api, ApiError } from '../lib/api';
import { useStore } from '../store/transferStore';

export function SettingsModal() {
  const isOpen = useStore((s) => s.settingsOpen);
  const close = useStore((s) => s.setSettingsOpen);
  const self = useStore((s) => s.self);
  const setSelf = useStore((s) => s.setSelf);
  const pushToast = useStore((s) => s.pushToast);

  const [deviceName, setDeviceName] = useState('');
  const [downloadsDir, setDownloadsDir] = useState('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (isOpen && self) {
      setDeviceName(self.device_name);
      setDownloadsDir(self.downloads_dir);
      setError(null);
    }
  }, [isOpen, self]);

  if (!isOpen || !self) return null;

  const dirty =
    deviceName.trim() !== self.device_name || downloadsDir !== self.downloads_dir;

  const onPickDir = async () => {
    try {
      const picked = await open({
        directory: true,
        multiple: false,
        defaultPath: downloadsDir || undefined,
      });
      if (typeof picked === 'string' && picked.length > 0) {
        setDownloadsDir(picked);
      }
    } catch (e) {
      setError(String(e));
    }
  };

  const onSave = async () => {
    if (!dirty) return;
    setBusy(true);
    setError(null);
    try {
      const updated = await api.updateSettings({
        deviceName: deviceName.trim(),
        downloadsDir,
      });
      setSelf(updated);
      pushToast({ level: 'success', title: 'Settings saved', ttl: 2500 });
      close(false);
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 grid place-items-center bg-slate-950/80 backdrop-blur-sm"
      onClick={() => close(false)}
    >
      <div
        className="w-full max-w-lg rounded-2xl border border-slate-700/60 bg-slate-900/95 p-6 shadow-2xl animate-fade-in"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="text-xs font-semibold uppercase tracking-wider text-slate-400">
          Settings
        </div>
        <h3 className="mt-1 text-lg font-semibold text-slate-50">Device & storage</h3>

        <div className="mt-5 space-y-4">
          <label className="block">
            <span className="text-xs font-medium text-slate-400">Device name</span>
            <input
              className="mt-1 w-full rounded-md border border-slate-700 bg-slate-950 px-2 py-1.5 text-sm text-slate-100 focus:border-accent-500 focus:outline-none"
              value={deviceName}
              maxLength={48}
              onChange={(e) => setDeviceName(e.target.value)}
            />
            <span className="mt-1 block text-[11px] text-slate-500">
              Shown to peers on the network. Saving will re-publish the mDNS record.
            </span>
          </label>

          <label className="block">
            <span className="text-xs font-medium text-slate-400">Downloads folder</span>
            <div className="mt-1 flex gap-2">
              <input
                className="flex-1 rounded-md border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-xs text-slate-100 focus:border-accent-500 focus:outline-none"
                value={downloadsDir}
                onChange={(e) => setDownloadsDir(e.target.value)}
                spellCheck={false}
              />
              <button
                className="rounded-md border border-slate-700 bg-slate-800/60 px-3 py-1.5 text-xs text-slate-100 hover:bg-slate-800"
                onClick={onPickDir}
              >
                Browse…
              </button>
            </div>
            <span className="mt-1 block text-[11px] text-slate-500">
              Inbound transfers default to this folder unless you choose another path
              when accepting.
            </span>
          </label>

          <div className="rounded-md border border-slate-800 bg-slate-950/60 p-3 font-mono text-[11px] text-slate-500">
            <div>device_id&nbsp;&nbsp;&nbsp;&nbsp;{self.device_id}</div>
            <div>platform&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;{self.platform}</div>
            <div>listen_port&nbsp;&nbsp;{self.listen_port ?? 'not bound'}</div>
          </div>

          {error && (
            <div className="rounded-md border border-rose-500/30 bg-rose-950/40 px-3 py-2 text-xs text-rose-200">
              {error}
            </div>
          )}
        </div>

        <div className="mt-6 flex justify-end gap-2">
          <button
            className="rounded-md border border-slate-700 bg-slate-800/60 px-3 py-1.5 text-sm text-slate-200 hover:bg-slate-800"
            onClick={() => close(false)}
            disabled={busy}
          >
            Cancel
          </button>
          <button
            className="rounded-md bg-accent-500/90 px-3 py-1.5 text-sm font-medium text-slate-900 hover:bg-accent-400 disabled:opacity-50"
            onClick={onSave}
            disabled={busy || !dirty}
          >
            {busy ? 'Saving…' : 'Save'}
          </button>
        </div>
      </div>
    </div>
  );
}
