import { useStore } from '../store/transferStore';

export function FingerprintModal() {
  const fingerprint = useStore((s) => s.fingerprintToShow);
  const close = useStore((s) => s.setFingerprintToShow);

  if (!fingerprint) return null;

  return (
    <div
      className="fixed inset-0 z-50 grid place-items-center bg-slate-950/80 backdrop-blur-sm"
      onClick={() => close(null)}
    >
      <div
        className="relative w-full max-w-md rounded-2xl border border-accent-400/30 bg-slate-900/95 p-6 shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="text-xs font-semibold uppercase tracking-wider text-accent-300">
          Verify channel
        </div>
        <h3 className="mt-1 text-lg font-semibold text-slate-50">
          You are now connected to <span className="text-accent-200">{fingerprint.deviceName}</span>
        </h3>

        <p className="mt-2 text-sm text-slate-300">
          Read the fingerprint below out loud to your peer (or compare on screen). If both
          devices show the <em>same</em> three pairs, the channel is authentic and end-to-end
          encrypted.
        </p>

        <div className="mt-5 rounded-xl bg-slate-950 p-5 text-center font-mono text-3xl tracking-[0.2em] text-accent-200">
          {fingerprint.fingerprint}
        </div>

        <div className="mt-4 text-[11px] text-slate-500">
          Derived from <code>SHA-256(session_key)[0..3]</code>. Mismatched fingerprints mean
          someone is between you and the peer — disconnect immediately.
        </div>

        <div className="mt-5 flex justify-end gap-2">
          <button
            className="rounded-md border border-slate-700 bg-slate-800/60 px-3 py-1.5 text-sm text-slate-200 hover:bg-slate-800"
            onClick={() => close(null)}
          >
            Close
          </button>
          <button
            className="rounded-md bg-accent-500/90 px-3 py-1.5 text-sm font-medium text-slate-900 hover:bg-accent-400"
            onClick={() => close(null)}
          >
            Looks right
          </button>
        </div>
      </div>
    </div>
  );
}
