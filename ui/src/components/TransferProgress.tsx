import { useMemo } from 'react';

import { api } from '../lib/api';
import { useStore, type ActiveTransfer } from '../store/transferStore';

function formatBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  const units = ['KB', 'MB', 'GB', 'TB'];
  let v = n / 1024;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v.toFixed(v >= 100 ? 0 : v >= 10 ? 1 : 2)} ${units[i]}`;
}

function statusColor(status: ActiveTransfer['status']) {
  switch (status) {
    case 'active':
      return 'text-accent-300';
    case 'paused':
      return 'text-amber-300';
    case 'completed':
      return 'text-emerald-300';
    case 'failed':
      return 'text-rose-300';
    default:
      return 'text-slate-400';
  }
}

export function TransferProgress() {
  const transfers = useStore((s) => s.transfers);
  const pendingOffers = useStore((s) => s.pendingOffers);
  const removePending = useStore((s) => s.removePendingOffer);
  const sessions = useStore((s) => s.sessions);

  const sorted = useMemo(
    () =>
      Object.values(transfers).sort((a, b) => b.startedAt - a.startedAt),
    [transfers],
  );

  const offers = useMemo(() => Object.values(pendingOffers), [pendingOffers]);

  return (
    <div className="flex min-h-0 flex-1 flex-col rounded-xl border border-slate-800/70 bg-slate-900/50">
      <div className="border-b border-slate-800/70 px-4 py-2.5">
        <h2 className="text-sm font-semibold uppercase tracking-wider text-slate-300">
          Transfers
        </h2>
      </div>
      <div className="min-h-0 flex-1 overflow-y-auto">
        {/* Pending inbound offers */}
        {offers.length > 0 && (
          <div className="border-b border-slate-800/60">
            {offers.map((o) => {
              const fileLike = o.kind.kind === 'file';
              const size =
                'size' in o.kind ? formatBytes(Number(o.kind.size)) : 'unknown size';
              const name = o.kind.kind === 'file' ? o.kind.name : `${o.kind.kind} payload`;
              const isConnected = !!sessions[o.from_device_id];
              return (
                <div
                  key={o.transfer_id}
                  className="flex items-start justify-between gap-3 border-b border-slate-800/40 bg-amber-500/5 px-4 py-3 last:border-b-0 animate-fade-in"
                >
                  <div className="min-w-0">
                    <div className="text-xs font-semibold uppercase tracking-wider text-amber-300">
                      Incoming offer
                    </div>
                    <div className="mt-1 truncate text-sm text-slate-100">{name}</div>
                    <div className="mt-0.5 font-mono text-[11px] text-slate-500">
                      from {o.from_device_name} · {size} · {fileLike ? 'file' : o.kind.kind}
                    </div>
                  </div>
                  <div className="flex shrink-0 items-center gap-2">
                    <button
                      className="rounded-md bg-emerald-500/90 px-2.5 py-1 text-xs font-medium text-slate-900 hover:bg-emerald-400 disabled:opacity-50"
                      disabled={!isConnected}
                      onClick={async () => {
                        try {
                          await api.acceptTransfer(o.transfer_id);
                        } catch (e) {
                          console.error(e);
                        } finally {
                          removePending(o.transfer_id);
                        }
                      }}
                    >
                      Accept
                    </button>
                    <button
                      className="rounded-md border border-slate-700 bg-slate-800/60 px-2.5 py-1 text-xs text-slate-200 hover:bg-slate-800"
                      onClick={async () => {
                        try {
                          await api.rejectTransfer(o.transfer_id, 'declined');
                        } catch (e) {
                          console.error(e);
                        } finally {
                          removePending(o.transfer_id);
                        }
                      }}
                    >
                      Reject
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        )}

        {sorted.length === 0 && offers.length === 0 ? (
          <div className="flex h-full items-center justify-center p-6 text-sm text-slate-500">
            No transfers yet.
          </div>
        ) : (
          <ul className="divide-y divide-slate-800/60">
            {sorted.map((t) => {
              const pct = t.bytesTotal > 0 ? Math.min(100, (t.bytesDone / t.bytesTotal) * 100) : 0;
              return (
                <li key={t.transferId} className="px-4 py-3 animate-fade-in">
                  <div className="flex items-center justify-between gap-3">
                    <div className="min-w-0">
                      <div className="flex items-center gap-2 text-sm">
                        <span className="font-medium text-slate-100">
                          {t.direction === 'send' ? '↗ Sending' : '↙ Receiving'}
                        </span>
                        <span className={`text-xs ${statusColor(t.status)}`}>
                          {t.status}
                        </span>
                      </div>
                      <div className="mt-0.5 font-mono text-[11px] text-slate-500">
                        {t.transferId.slice(0, 8)}… · peer {t.deviceId.slice(0, 8)}…
                        {t.savePath ? ` · ${t.savePath}` : ''}
                      </div>
                    </div>
                    <div className="shrink-0 text-right">
                      <div className="font-mono text-xs text-slate-300">
                        {formatBytes(t.bytesDone)} / {formatBytes(t.bytesTotal)}
                      </div>
                      <div className="text-[11px] text-slate-500">{pct.toFixed(1)}%</div>
                    </div>
                  </div>
                  <div className="mt-2 h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
                    <div
                      className={`h-full transition-all duration-200 ${
                        t.status === 'failed'
                          ? 'bg-rose-500'
                          : t.status === 'completed'
                            ? 'bg-emerald-500'
                            : 'bg-accent-500'
                      }`}
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                  {t.status === 'active' && t.direction === 'send' && (
                    <div className="mt-2 flex justify-end gap-2">
                      <button
                        className="rounded-md border border-slate-700 bg-slate-800/60 px-2 py-0.5 text-[11px] text-slate-200 hover:bg-slate-800"
                        onClick={() => api.pauseTransfer(t.deviceId, t.transferId)}
                      >
                        Pause
                      </button>
                      <button
                        className="rounded-md border border-rose-700 bg-rose-900/30 px-2 py-0.5 text-[11px] text-rose-200 hover:bg-rose-900/50"
                        onClick={() =>
                          api.cancelTransfer(t.deviceId, t.transferId, 'cancelled')
                        }
                      >
                        Cancel
                      </button>
                    </div>
                  )}
                  {t.status === 'paused' && (
                    <div className="mt-2 flex justify-end">
                      <button
                        className="rounded-md bg-accent-500/90 px-2 py-0.5 text-[11px] text-slate-900 hover:bg-accent-400"
                        onClick={() => api.resumeTransfer(t.deviceId, t.transferId)}
                      >
                        Resume
                      </button>
                    </div>
                  )}
                  {t.error && (
                    <div className="mt-1.5 text-[11px] text-rose-300">{t.error}</div>
                  )}
                </li>
              );
            })}
          </ul>
        )}
      </div>
    </div>
  );
}
