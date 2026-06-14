// Thin Zod-validated wrappers around `@tauri-apps/api/core::invoke`.
//
// Every command:
//  1. forwards typed args to the Rust handler;
//  2. parses the result through a Zod schema (or `z.void()`);
//  3. throws a TaurApi `ApiError` with a friendly message on failure.

import { invoke } from '@tauri-apps/api/core';
import { listen, type Event, type UnlistenFn } from '@tauri-apps/api/event';
import { z, type ZodTypeAny } from 'zod';

import {
  ClipboardReceivedEvent,
  DiscoveredDevice,
  PendingOffer,
  SelfInfo,
  SessionDisconnectedEvent,
  SessionInfo,
  SessionReadyEvent,
  TextReceivedEvent,
  TransferAcceptedEvent,
  TransferCompletedEvent,
  TransferProgressEvent,
  TransferRejectedEvent,
} from './types';

export class ApiError extends Error {
  constructor(
    public readonly command: string,
    public readonly cause: unknown,
  ) {
    super(`tauri command "${command}" failed: ${String(cause)}`);
    this.name = 'ApiError';
  }
}

async function call<T>(command: string, args: Record<string, unknown> | undefined, schema: ZodTypeAny): Promise<T> {
  let raw: unknown;
  try {
    raw = await invoke(command, args);
  } catch (e) {
    throw new ApiError(command, e);
  }
  const parsed = schema.safeParse(raw);
  if (!parsed.success) {
    throw new ApiError(command, parsed.error.message);
  }
  return parsed.data as T;
}

// ---------------------------------------------------------------------------
//  Commands
// ---------------------------------------------------------------------------

export const api = {
  getSelfInfo: () => call<SelfInfo>('get_self_info', undefined, SelfInfo),
  listDevices: () => call<DiscoveredDevice[]>('list_devices', undefined, z.array(DiscoveredDevice)),
  listSessions: () => call<SessionInfo[]>('list_sessions', undefined, z.array(SessionInfo)),
  listPendingOffers: () =>
    call<PendingOffer[]>('list_pending_offers', undefined, z.array(PendingOffer)),

  startDiscovery: () => call<number>('start_discovery', undefined, z.number().int()),
  stopDiscovery: () => call<void>('stop_discovery', undefined, z.void()),

  updateSettings: (patch: { deviceName?: string; downloadsDir?: string }) =>
    call<SelfInfo>(
      'update_settings',
      { patch: { device_name: patch.deviceName, downloads_dir: patch.downloadsDir } },
      SelfInfo,
    ),

  connectTo: (deviceId: string) =>
    call<string>('connect_to', { deviceId }, z.string()),
  disconnect: (deviceId: string) =>
    call<void>('disconnect', { deviceId }, z.void()),

  sendText: (deviceId: string, content: string, mimeType?: string) =>
    call<void>('send_text', { deviceId, content, mimeType }, z.void()),
  sendClipboard: (deviceId: string, mimeType: string, dataBase64: string) =>
    call<void>('send_clipboard', { deviceId, mimeType, dataBase64 }, z.void()),
  sendFile: (deviceId: string, path: string) =>
    call<string>('send_file', { deviceId, path }, z.string()),

  acceptTransfer: (transferId: string, savePath?: string) =>
    call<string>('accept_transfer', { transferId, savePath }, z.string()),
  rejectTransfer: (transferId: string, reason?: string) =>
    call<void>('reject_transfer', { transferId, reason }, z.void()),

  pauseTransfer: (deviceId: string, transferId: string) =>
    call<void>('pause_transfer', { deviceId, transferId }, z.void()),
  resumeTransfer: (deviceId: string, transferId: string) =>
    call<void>('resume_transfer', { deviceId, transferId }, z.void()),
  cancelTransfer: (deviceId: string, transferId: string, reason?: string) =>
    call<void>('cancel_transfer', { deviceId, transferId, reason }, z.void()),
};

// ---------------------------------------------------------------------------
//  Event subscriptions (Zod-validated)
// ---------------------------------------------------------------------------

function subscribe<T>(
  name: string,
  schema: ZodTypeAny,
  handler: (payload: T) => void,
): Promise<UnlistenFn> {
  return listen(name, (e: Event<unknown>) => {
    const parsed = schema.safeParse(e.payload);
    if (!parsed.success) {
      console.warn(`flowshare: dropping malformed "${name}" event`, parsed.error);
      return;
    }
    handler(parsed.data as T);
  });
}

export const events = {
  onDeviceFound: (h: (d: import('./types').DiscoveredDevice) => void) =>
    subscribe('device-found', DiscoveredDevice, h),
  onDeviceLost: (h: (deviceId: string) => void) =>
    subscribe('device-lost', z.string(), h),

  onSessionReady: (h: (e: SessionReadyEvent) => void) =>
    subscribe('session-ready', SessionReadyEvent, h),
  onSessionDisconnected: (h: (e: SessionDisconnectedEvent) => void) =>
    subscribe('session-disconnected', SessionDisconnectedEvent, h),

  onTransferOffered: (h: (e: PendingOffer) => void) =>
    subscribe('transfer-offered', PendingOffer, h),
  onTransferAccepted: (h: (e: TransferAcceptedEvent) => void) =>
    subscribe('transfer-accepted', TransferAcceptedEvent, h),
  onTransferRejected: (h: (e: TransferRejectedEvent) => void) =>
    subscribe('transfer-rejected', TransferRejectedEvent, h),
  onTransferProgress: (h: (e: TransferProgressEvent) => void) =>
    subscribe('transfer-progress', TransferProgressEvent, h),
  onTransferCompleted: (h: (e: TransferCompletedEvent) => void) =>
    subscribe('transfer-completed', TransferCompletedEvent, h),

  onTextReceived: (h: (e: TextReceivedEvent) => void) =>
    subscribe('text-received', TextReceivedEvent, h),
  onClipboardReceived: (h: (e: ClipboardReceivedEvent) => void) =>
    subscribe('clipboard-received', ClipboardReceivedEvent, h),
};
