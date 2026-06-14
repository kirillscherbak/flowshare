import { useEffect, useState } from 'react';

import { Header } from './components/Header';
import { DeviceList } from './components/DeviceList';
import { TransferProgress } from './components/TransferProgress';
import { FingerprintModal } from './components/FingerprintModal';
import { SendActions } from './components/SendActions';
import { Inbox } from './components/Inbox';
import { SettingsModal } from './components/SettingsModal';
import { Toasts } from './components/Toasts';
import { api, events } from './lib/api';
import { useStore } from './store/transferStore';

function App() {
  const setSelf = useStore((s) => s.setSelf);
  const setDevices = useStore((s) => s.setDevices);
  const setSessions = useStore((s) => s.setSessions);
  const setPendingOffers = useStore((s) => s.setPendingOffers);
  const putDevice = useStore((s) => s.putDevice);
  const removeDevice = useStore((s) => s.removeDevice);
  const putSession = useStore((s) => s.putSession);
  const removeSession = useStore((s) => s.removeSession);
  const putPendingOffer = useStore((s) => s.putPendingOffer);
  const removePendingOffer = useStore((s) => s.removePendingOffer);
  const applyProgress = useStore((s) => s.applyProgress);
  const finishTransfer = useStore((s) => s.finishTransfer);
  const setFingerprintToShow = useStore((s) => s.setFingerprintToShow);
  const appendText = useStore((s) => s.appendText);
  const appendClipboard = useStore((s) => s.appendClipboard);
  const pushToast = useStore((s) => s.pushToast);
  const setSettingsOpen = useStore((s) => s.setSettingsOpen);
  const setFingerprint = useStore((s) => s.setFingerprintToShow);

  const [bootError, setBootError] = useState<string | null>(null);

  useEffect(() => {
    const unsubscribers: Array<Promise<() => void>> = [];

    const boot = async () => {
      try {
        const self = await api.getSelfInfo();
        setSelf(self);
        setDevices(await api.listDevices());
        setSessions(await api.listSessions());
        setPendingOffers(await api.listPendingOffers());
      } catch (e) {
        setBootError(String(e));
        return;
      }

      unsubscribers.push(events.onDeviceFound((d) => {
        putDevice(d);
        pushToast({
          level: 'info',
          title: `Discovered ${d.device_name}`,
          body: `${d.platform} · ${d.address}`,
          ttl: 2500,
        });
      }));
      unsubscribers.push(events.onDeviceLost(removeDevice));
      unsubscribers.push(
        events.onSessionReady((e) => {
          putSession({ peer: e.peer, fingerprint: e.fingerprint });
          setFingerprintToShow({
            deviceId: e.device_id,
            fingerprint: e.fingerprint,
            deviceName: e.peer.device_name,
          });
        }),
      );
      unsubscribers.push(
        events.onSessionDisconnected((e) => {
          removeSession(e.device_id);
          pushToast({
            level: 'warning',
            title: 'Session ended',
            body: e.reason,
            ttl: 3000,
          });
        }),
      );
      unsubscribers.push(
        events.onTransferOffered((o) => {
          putPendingOffer(o);
          const sizeBlurb = 'size' in o.kind ? `${o.kind.size} bytes` : '';
          pushToast({
            level: 'info',
            title: `Incoming ${o.kind.kind} from ${o.from_device_name}`,
            body: sizeBlurb,
            ttl: 4500,
          });
        }),
      );
      unsubscribers.push(events.onTransferProgress(applyProgress));
      unsubscribers.push(events.onTransferCompleted((e) => {
        finishTransfer(e);
        removePendingOffer(e.transfer_id);
        pushToast({
          level: e.ok ? 'success' : 'error',
          title: e.ok
            ? `Transfer ${e.direction === 'send' ? 'sent' : 'received'}`
            : `Transfer failed`,
          body: e.error ?? e.save_path ?? undefined,
          ttl: 4500,
        });
      }));
      unsubscribers.push(
        events.onTransferRejected((e) => {
          removePendingOffer(e.transfer_id);
          finishTransfer({
            transfer_id: e.transfer_id,
            device_id: e.device_id,
            direction: 'send',
            ok: false,
            error: e.reason,
            save_path: null,
          });
          pushToast({
            level: 'warning',
            title: 'Transfer rejected',
            body: e.reason,
            ttl: 3000,
          });
        }),
      );
      unsubscribers.push(events.onTextReceived(appendText));
      unsubscribers.push(events.onClipboardReceived(appendClipboard));
    };

    void boot();
    return () => {
      Promise.allSettled(unsubscribers).then((rs) =>
        rs.forEach((r) => {
          if (r.status === 'fulfilled') r.value();
        }),
      );
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Global keyboard shortcuts.
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      const isMeta = e.metaKey || e.ctrlKey;
      if (isMeta && e.key === ',') {
        e.preventDefault();
        setSettingsOpen(true);
        return;
      }
      if (e.key === 'Escape') {
        setSettingsOpen(false);
        setFingerprint(null);
      }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [setSettingsOpen, setFingerprint]);

  return (
    <div className="flex h-full flex-col">
      <Header />
      {bootError && (
        <div className="mx-4 mt-4 rounded-lg border border-rose-500/40 bg-rose-950/40 p-3 text-sm text-rose-200">
          Failed to initialise FlowShare: <code>{bootError}</code>
        </div>
      )}
      <main className="grid flex-1 grid-cols-1 gap-4 overflow-hidden p-4 lg:grid-cols-[20rem_1fr]">
        <section className="flex min-h-0 flex-col gap-4 overflow-hidden">
          <DeviceList />
          <SendActions />
        </section>
        <section className="flex min-h-0 flex-col gap-4 overflow-hidden">
          <TransferProgress />
          <Inbox />
        </section>
      </main>
      <FingerprintModal />
      <SettingsModal />
      <Toasts />
    </div>
  );
}

export default App;
