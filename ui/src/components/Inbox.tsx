import { writeText } from '@tauri-apps/plugin-clipboard-manager';

import { useStore } from '../store/transferStore';

function timeAgo(ts: number): string {
  const diff = Math.max(0, Date.now() - ts) / 1000;
  if (diff < 60) return `${Math.round(diff)}s ago`;
  if (diff < 3600) return `${Math.round(diff / 60)}m ago`;
  return new Date(ts).toLocaleTimeString();
}

function base64ToUtf8(b64: string): string {
  try {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) bytes[i] = bin.charCodeAt(i);
    return new TextDecoder().decode(bytes);
  } catch {
    return '';
  }
}

export function Inbox() {
  const inbox = useStore((s) => s.inbox);
  const devices = useStore((s) => s.devices);
  const pushToast = useStore((s) => s.pushToast);

  const onCopy = async (raw: string, isBase64: boolean) => {
    const text = isBase64 ? base64ToUtf8(raw) : raw;
    if (!text) {
      pushToast({ level: 'warning', title: 'Nothing to copy', ttl: 1500 });
      return;
    }
    try {
      await writeText(text);
      pushToast({ level: 'success', title: 'Copied to clipboard', ttl: 1500 });
    } catch (e) {
      pushToast({ level: 'error', title: 'Clipboard write failed', body: String(e), ttl: 3000 });
    }
  };

  return (
    <div className="flex max-h-72 min-h-0 flex-col rounded-xl border border-slate-800/70 bg-slate-900/50">
      <div className="border-b border-slate-800/70 px-4 py-2.5">
        <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-300">
          Inbox
        </h2>
      </div>
      <div className="min-h-0 flex-1 overflow-y-auto">
        {inbox.length === 0 ? (
          <div className="grid h-full place-items-center p-6 text-sm text-slate-500">
            No messages received yet.
          </div>
        ) : (
          <ul className="divide-y divide-slate-800/60">
            {inbox.map((m) => {
              const peer =
                devices[m.fromDeviceId]?.device_name ?? m.fromDeviceId.slice(0, 8) + '…';
              return (
                <li key={m.id} className="px-4 py-3 text-sm">
                  <div className="flex items-center justify-between text-xs text-slate-400">
                    <span className="font-medium text-slate-200">{peer}</span>
                    <div className="flex items-center gap-2">
                      <span className="font-mono text-[11px]">
                        {m.type === 'clipboard' ? 'clipboard' : 'text'} · {timeAgo(m.receivedAt)}
                      </span>
                      <button
                        className="rounded border border-slate-700 bg-slate-800/40 px-1.5 py-0.5 text-[10px] uppercase tracking-wider text-slate-300 hover:bg-slate-800"
                        onClick={() => onCopy(m.body, m.type === 'clipboard')}
                      >
                        Copy
                      </button>
                    </div>
                  </div>
                  <pre className="mt-1 max-h-32 overflow-auto whitespace-pre-wrap break-words rounded bg-slate-950/60 px-2 py-1 font-mono text-[12px] text-slate-200">
                    {m.type === 'text'
                      ? m.body
                      : m.mimeType.startsWith('text/')
                        ? base64ToUtf8(m.body) || `[base64 · ${m.mimeType} · ${m.body.length} bytes]`
                        : `[base64 · ${m.mimeType} · ${m.body.length} bytes]`}
                  </pre>
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </div>
  );
}
