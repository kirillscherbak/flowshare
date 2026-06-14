import { useMemo, useState } from 'react';
import { open } from '@tauri-apps/plugin-dialog';
import { readText } from '@tauri-apps/plugin-clipboard-manager';

import { api, ApiError } from '../lib/api';
import { useStore } from '../store/transferStore';

function utf8ToBase64(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let binary = '';
  for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);
  return btoa(binary);
}

export function SendActions() {
  const sessions = useStore((s) => s.sessions);
  const pushToast = useStore((s) => s.pushToast);
  const sessionList = useMemo(() => Object.values(sessions), [sessions]);

  const [target, setTarget] = useState<string>('');
  const [text, setText] = useState<string>('');
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const effectiveTarget = target || sessionList[0]?.peer.device_id || '';

  const sendText = async () => {
    if (!effectiveTarget || !text.trim()) return;
    setBusy(true);
    setError(null);
    try {
      await api.sendText(effectiveTarget, text);
      setText('');
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(false);
    }
  };

  const sendFile = async () => {
    if (!effectiveTarget) return;
    setBusy(true);
    setError(null);
    try {
      const picked = await open({ multiple: false, directory: false });
      if (!picked || Array.isArray(picked)) {
        setBusy(false);
        return;
      }
      await api.sendFile(effectiveTarget, picked);
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(false);
    }
  };

  const sendClipboard = async () => {
    if (!effectiveTarget) return;
    setBusy(true);
    setError(null);
    try {
      const clip = await readText();
      if (!clip || clip.length === 0) {
        setError('clipboard is empty');
        setBusy(false);
        return;
      }
      await api.sendClipboard(effectiveTarget, 'text/plain', utf8ToBase64(clip));
      pushToast({
        level: 'success',
        title: 'Clipboard sent',
        body: `${clip.length} chars to ${sessions[effectiveTarget]?.peer.device_name ?? effectiveTarget}`,
        ttl: 2500,
      });
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(false);
    }
  };

  if (sessionList.length === 0) {
    return (
      <div className="rounded-xl border border-slate-800/70 bg-slate-900/50 p-4 text-sm text-slate-400">
        Connect to a peer to start sending text or files.
      </div>
    );
  }

  return (
    <div className="rounded-xl border border-slate-800/70 bg-slate-900/50">
      <div className="border-b border-slate-800/70 px-4 py-2.5">
        <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-300">Send</h2>
      </div>
      <div className="space-y-3 p-4">
        <label className="block">
          <span className="text-xs font-medium text-slate-400">To</span>
          <select
            className="mt-1 w-full rounded-md border border-slate-700 bg-slate-950 px-2 py-1.5 text-sm text-slate-100 focus:border-accent-500 focus:outline-none"
            value={effectiveTarget}
            onChange={(e) => setTarget(e.target.value)}
          >
            {sessionList.map((s) => (
              <option key={s.peer.device_id} value={s.peer.device_id}>
                {s.peer.device_name} · {s.fingerprint}
              </option>
            ))}
          </select>
        </label>
        <div>
          <label className="block">
            <span className="text-xs font-medium text-slate-400">Text</span>
            <textarea
              className="mt-1 w-full resize-none rounded-md border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-sm text-slate-100 focus:border-accent-500 focus:outline-none"
              rows={3}
              placeholder="Type a message…"
              value={text}
              onChange={(e) => setText(e.target.value)}
            />
          </label>
          <div className="mt-2 flex gap-2">
            <button
              className="flex-1 rounded-md bg-accent-500/90 px-3 py-1.5 text-sm font-medium text-slate-900 transition hover:bg-accent-400 disabled:opacity-50"
              onClick={sendText}
              disabled={busy || !text.trim()}
            >
              Send text
            </button>
            <button
              className="flex-1 rounded-md border border-slate-700 bg-slate-800/60 px-3 py-1.5 text-sm text-slate-100 hover:bg-slate-800 disabled:opacity-50"
              onClick={sendFile}
              disabled={busy}
            >
              Send file…
            </button>
          </div>
          <button
            className="mt-2 w-full rounded-md border border-slate-700 bg-slate-800/40 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-800 disabled:opacity-50"
            onClick={sendClipboard}
            disabled={busy}
            title="Read the system clipboard and ship it to the selected peer"
          >
            Send clipboard
          </button>
        </div>
        {error && <div className="text-xs text-rose-300">{error}</div>}
      </div>
    </div>
  );
}
