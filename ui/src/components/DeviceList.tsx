import { useMemo, useState } from 'react';

import { api, ApiError } from '../lib/api';
import { useStore } from '../store/transferStore';

export function DeviceList() {
  const devices = useStore((s) => Object.values(s.devices));
  const sessions = useStore((s) => s.sessions);
  const [busy, setBusy] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const sorted = useMemo(
    () =>
      [...devices].sort(
        (a, b) =>
          a.device_name.localeCompare(b.device_name) || a.device_id.localeCompare(b.device_id),
      ),
    [devices],
  );

  const onConnect = async (deviceId: string) => {
    setBusy(deviceId);
    setError(null);
    try {
      await api.connectTo(deviceId);
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(null);
    }
  };

  const onDisconnect = async (deviceId: string) => {
    setBusy(deviceId);
    setError(null);
    try {
      await api.disconnect(deviceId);
    } catch (e) {
      setError(e instanceof ApiError ? String(e.cause) : String(e));
    } finally {
      setBusy(null);
    }
  };

  return (
    <div className="flex min-h-0 flex-col rounded-xl border border-slate-800/70 bg-slate-900/50">
      <div className="flex items-center justify-between border-b border-slate-800/70 px-4 py-2.5">
        <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-300">
          Nearby devices
        </h2>
        <span className="text-xs text-slate-500">{sorted.length}</span>
      </div>
      <div className="min-h-0 flex-1 overflow-y-auto">
        {sorted.length === 0 ? (
          <div className="flex h-full flex-col items-center justify-center gap-2 p-6 text-center text-sm text-slate-400">
            <span className="text-slate-500">No peers visible yet.</span>
            <span className="text-xs text-slate-500">
              Open FlowShare on another device on the same network.
            </span>
          </div>
        ) : (
          <ul className="divide-y divide-slate-800/60">
            {sorted.map((d) => {
              const connected = !!sessions[d.device_id];
              const isBusy = busy === d.device_id;
              return (
                <li
                  key={d.device_id}
                  className="flex items-center justify-between gap-3 px-4 py-3 hover:bg-slate-800/30"
                >
                  <div className="min-w-0">
                    <div className="flex items-center gap-2">
                      <span
                        className={`inline-block h-2 w-2 rounded-full ${
                          connected ? 'bg-emerald-400' : 'bg-slate-500'
                        }`}
                      />
                      <span className="truncate text-sm font-medium text-slate-100">
                        {d.device_name}
                      </span>
                    </div>
                    <div className="mt-0.5 truncate font-mono text-[11px] text-slate-500">
                      {d.platform} · {d.address}
                    </div>
                  </div>
                  <div className="flex items-center gap-2">
                    {connected ? (
                      <button
                        className="rounded-md border border-slate-700 bg-slate-800/60 px-2.5 py-1 text-xs text-slate-200 transition hover:bg-slate-800 disabled:opacity-50"
                        onClick={() => onDisconnect(d.device_id)}
                        disabled={isBusy}
                      >
                        Disconnect
                      </button>
                    ) : (
                      <button
                        className="rounded-md bg-accent-500/90 px-2.5 py-1 text-xs font-medium text-slate-900 shadow-sm transition hover:bg-accent-400 disabled:opacity-50"
                        onClick={() => onConnect(d.device_id)}
                        disabled={isBusy}
                      >
                        {isBusy ? 'Connecting…' : 'Connect'}
                      </button>
                    )}
                  </div>
                </li>
              );
            })}
          </ul>
        )}
      </div>
      {error && (
        <div className="border-t border-rose-500/30 bg-rose-950/40 px-3 py-2 text-xs text-rose-200">
          {error}
        </div>
      )}
    </div>
  );
}
