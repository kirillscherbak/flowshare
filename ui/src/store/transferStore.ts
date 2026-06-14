// Single Zustand store covering all live state shared between the UI tree
// and the Tauri-event listeners installed at app boot.

import { create } from 'zustand';

import type {
  ClipboardReceivedEvent,
  DiscoveredDevice,
  PendingOffer,
  SelfInfo,
  SessionInfo,
  TextReceivedEvent,
  TransferCompletedEvent,
  TransferProgressEvent,
} from '../lib/types';

export type TransferDirection = 'send' | 'recv';

export interface ActiveTransfer {
  transferId: string;
  deviceId: string;
  direction: TransferDirection;
  bytesDone: number;
  bytesTotal: number;
  status: 'pending' | 'active' | 'paused' | 'completed' | 'failed';
  error?: string;
  savePath?: string;
  startedAt: number;
  updatedAt: number;
}

export interface InboxMessage {
  id: string;
  fromDeviceId: string;
  fromDeviceName?: string;
  type: 'text' | 'clipboard';
  body: string;
  mimeType: string;
  receivedAt: number;
}

interface AppStore {
  // identity
  self: SelfInfo | null;
  setSelf: (s: SelfInfo | null) => void;

  // peers
  devices: Record<string, DiscoveredDevice>;
  putDevice: (d: DiscoveredDevice) => void;
  removeDevice: (deviceId: string) => void;
  setDevices: (list: DiscoveredDevice[]) => void;

  // sessions
  sessions: Record<string, SessionInfo>;
  putSession: (s: SessionInfo) => void;
  removeSession: (deviceId: string) => void;
  setSessions: (list: SessionInfo[]) => void;

  // pending inbound offers
  pendingOffers: Record<string, PendingOffer>;
  putPendingOffer: (o: PendingOffer) => void;
  removePendingOffer: (transferId: string) => void;
  setPendingOffers: (list: PendingOffer[]) => void;

  // active transfers (keyed by transfer_id)
  transfers: Record<string, ActiveTransfer>;
  startTransfer: (t: Pick<ActiveTransfer, 'transferId' | 'deviceId' | 'direction' | 'bytesTotal'>) => void;
  applyProgress: (e: TransferProgressEvent) => void;
  finishTransfer: (e: TransferCompletedEvent) => void;
  pauseTransfer: (transferId: string) => void;
  resumeTransfer: (transferId: string) => void;

  // inbox (text + clipboard)
  inbox: InboxMessage[];
  appendText: (e: TextReceivedEvent) => void;
  appendClipboard: (e: ClipboardReceivedEvent) => void;

  // ephemeral UI state
  fingerprintToShow: { deviceId: string; fingerprint: string; deviceName: string } | null;
  setFingerprintToShow: (v: AppStore['fingerprintToShow']) => void;

  settingsOpen: boolean;
  setSettingsOpen: (v: boolean) => void;

  toasts: Toast[];
  pushToast: (t: Omit<Toast, 'id' | 'createdAt'>) => void;
  dismissToast: (id: string) => void;
}

export interface Toast {
  id: string;
  level: 'info' | 'success' | 'error' | 'warning';
  title: string;
  body?: string;
  createdAt: number;
  /** Auto-dismiss timeout in ms; falsy = sticky. */
  ttl?: number;
}

export const useStore = create<AppStore>()((set, _get) => ({
  self: null,
  setSelf: (s) => set({ self: s }),

  devices: {},
  putDevice: (d) => set((st) => ({ devices: { ...st.devices, [d.device_id]: d } })),
  removeDevice: (deviceId) =>
    set((st) => {
      const next = { ...st.devices };
      delete next[deviceId];
      return { devices: next };
    }),
  setDevices: (list) =>
    set(() => ({ devices: Object.fromEntries(list.map((d) => [d.device_id, d])) })),

  sessions: {},
  putSession: (s) => set((st) => ({ sessions: { ...st.sessions, [s.peer.device_id]: s } })),
  removeSession: (deviceId) =>
    set((st) => {
      const next = { ...st.sessions };
      delete next[deviceId];
      return { sessions: next };
    }),
  setSessions: (list) =>
    set(() => ({ sessions: Object.fromEntries(list.map((s) => [s.peer.device_id, s])) })),

  pendingOffers: {},
  putPendingOffer: (o) =>
    set((st) => ({ pendingOffers: { ...st.pendingOffers, [o.transfer_id]: o } })),
  removePendingOffer: (transferId) =>
    set((st) => {
      const next = { ...st.pendingOffers };
      delete next[transferId];
      return { pendingOffers: next };
    }),
  setPendingOffers: (list) =>
    set(() => ({ pendingOffers: Object.fromEntries(list.map((o) => [o.transfer_id, o])) })),

  transfers: {},
  startTransfer: (t) => {
    const now = Date.now();
    set((st) => ({
      transfers: {
        ...st.transfers,
        [t.transferId]: {
          transferId: t.transferId,
          deviceId: t.deviceId,
          direction: t.direction,
          bytesDone: 0,
          bytesTotal: t.bytesTotal,
          status: 'active',
          startedAt: now,
          updatedAt: now,
        },
      },
    }));
  },
  applyProgress: (e) =>
    set((st) => {
      const existing = st.transfers[e.transfer_id];
      const base: ActiveTransfer = existing ?? {
        transferId: e.transfer_id,
        deviceId: e.device_id,
        direction: e.direction,
        bytesDone: 0,
        bytesTotal: e.bytes_total,
        status: 'active',
        startedAt: Date.now(),
        updatedAt: Date.now(),
      };
      return {
        transfers: {
          ...st.transfers,
          [e.transfer_id]: {
            ...base,
            bytesDone: e.bytes_done,
            bytesTotal: e.bytes_total || base.bytesTotal,
            status: 'active',
            updatedAt: Date.now(),
          },
        },
      };
    }),
  finishTransfer: (e) =>
    set((st) => {
      const existing = st.transfers[e.transfer_id];
      const base: ActiveTransfer = existing ?? {
        transferId: e.transfer_id,
        deviceId: e.device_id,
        direction: e.direction,
        bytesDone: 0,
        bytesTotal: 0,
        status: 'active',
        startedAt: Date.now(),
        updatedAt: Date.now(),
      };
      return {
        transfers: {
          ...st.transfers,
          [e.transfer_id]: {
            ...base,
            status: e.ok ? 'completed' : 'failed',
            error: e.error ?? undefined,
            savePath: e.save_path ?? undefined,
            updatedAt: Date.now(),
          },
        },
      };
    }),
  pauseTransfer: (transferId) =>
    set((st) => {
      const existing = st.transfers[transferId];
      if (!existing) return st;
      return {
        transfers: { ...st.transfers, [transferId]: { ...existing, status: 'paused' } },
      };
    }),
  resumeTransfer: (transferId) =>
    set((st) => {
      const existing = st.transfers[transferId];
      if (!existing) return st;
      return {
        transfers: { ...st.transfers, [transferId]: { ...existing, status: 'active' } },
      };
    }),

  inbox: [],
  appendText: (e) =>
    set((st) => {
      const msg: InboxMessage = {
        id: `${e.from_device_id}:${Date.now()}`,
        fromDeviceId: e.from_device_id,
        type: 'text',
        body: e.content,
        mimeType: e.mime_type,
        receivedAt: Date.now(),
      };
      return { inbox: [msg, ...st.inbox].slice(0, 200) };
    }),
  appendClipboard: (e) =>
    set((st) => {
      const msg: InboxMessage = {
        id: `${e.from_device_id}:${Date.now()}`,
        fromDeviceId: e.from_device_id,
        type: 'clipboard',
        body: e.data_base64,
        mimeType: e.mime_type,
        receivedAt: Date.now(),
      };
      return { inbox: [msg, ...st.inbox].slice(0, 200) };
    }),

  fingerprintToShow: null,
  setFingerprintToShow: (v) => set({ fingerprintToShow: v }),

  settingsOpen: false,
  setSettingsOpen: (v) => set({ settingsOpen: v }),

  toasts: [],
  pushToast: (t) =>
    set((st) => ({
      toasts: [
        ...st.toasts,
        {
          id: `${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
          createdAt: Date.now(),
          ...t,
        },
      ].slice(-6),
    })),
  dismissToast: (id) =>
    set((st) => ({ toasts: st.toasts.filter((t) => t.id !== id) })),
}));
