import { useEffect } from 'react';

import { useStore, type Toast } from '../store/transferStore';

const COLORS: Record<Toast['level'], string> = {
  info: 'border-accent-400/40 bg-accent-500/10 text-accent-200',
  success: 'border-emerald-400/40 bg-emerald-500/10 text-emerald-200',
  warning: 'border-amber-400/40 bg-amber-500/10 text-amber-200',
  error: 'border-rose-400/40 bg-rose-500/10 text-rose-200',
};

export function Toasts() {
  const toasts = useStore((s) => s.toasts);
  const dismiss = useStore((s) => s.dismissToast);

  useEffect(() => {
    const timers = toasts
      .filter((t) => t.ttl)
      .map((t) =>
        window.setTimeout(() => dismiss(t.id), Math.max(0, (t.ttl ?? 0) - (Date.now() - t.createdAt))),
      );
    return () => {
      timers.forEach((t) => window.clearTimeout(t));
    };
  }, [toasts, dismiss]);

  if (toasts.length === 0) return null;

  return (
    <div className="pointer-events-none fixed bottom-4 right-4 z-40 flex w-80 flex-col gap-2">
      {toasts.map((t) => (
        <div
          key={t.id}
          className={`pointer-events-auto rounded-xl border px-3 py-2.5 text-sm shadow-2xl backdrop-blur animate-fade-in ${COLORS[t.level]}`}
        >
          <div className="flex items-start justify-between gap-3">
            <div className="min-w-0">
              <div className="font-medium">{t.title}</div>
              {t.body && (
                <div className="mt-0.5 text-xs opacity-80">{t.body}</div>
              )}
            </div>
            <button
              className="text-xs opacity-60 hover:opacity-100"
              onClick={() => dismiss(t.id)}
              aria-label="dismiss"
            >
              ✕
            </button>
          </div>
        </div>
      ))}
    </div>
  );
}
