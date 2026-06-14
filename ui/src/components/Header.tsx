import { useStore } from '../store/transferStore';

export function Header() {
  const self = useStore((s) => s.self);
  const sessionCount = useStore((s) => Object.keys(s.sessions).length);
  const openSettings = useStore((s) => s.setSettingsOpen);

  return (
    <header className="border-b border-slate-800/80 bg-slate-900/70 px-5 py-3">
      <div className="flex items-center justify-between gap-4">
        <div className="flex items-center gap-3">
          <div className="grid h-9 w-9 place-items-center rounded-lg bg-accent-500/15 ring-1 ring-accent-400/40">
            <span className="text-lg font-bold text-accent-300">F</span>
          </div>
          <div>
            <h1 className="text-base font-semibold tracking-tight">FlowShare</h1>
            <p className="text-xs text-slate-400">
              Local-network P2P · no clouds, no telemetry
            </p>
          </div>
        </div>
        <div className="flex items-center gap-4 text-sm">
          {self && (
            <div className="text-right leading-tight">
              <div className="font-medium text-slate-100">{self.device_name}</div>
              <div className="font-mono text-[11px] text-slate-500">
                {self.device_id.slice(0, 8)}… · {self.platform}
                {self.listen_port ? ` · :${self.listen_port}` : ''}
              </div>
            </div>
          )}
          <div className="flex items-center gap-2 rounded-md border border-slate-700/60 bg-slate-900/60 px-3 py-1.5">
            <span
              className={`inline-block h-2 w-2 rounded-full ${
                sessionCount > 0 ? 'bg-emerald-400 shadow-emerald-400/40' : 'bg-slate-500'
              } shadow`}
            />
            <span className="text-xs text-slate-300">
              {sessionCount} active {sessionCount === 1 ? 'session' : 'sessions'}
            </span>
          </div>
          <button
            className="rounded-md border border-slate-700/60 bg-slate-900/60 px-2.5 py-1.5 text-xs text-slate-300 transition hover:bg-slate-800/80"
            onClick={() => openSettings(true)}
            title="Settings (⌘,)"
            aria-label="open settings"
          >
            Settings
          </button>
        </div>
      </div>
    </header>
  );
}
