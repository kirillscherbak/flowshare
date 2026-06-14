// Zod-validated runtime types for the Tauri ↔ React bridge.
//
// Every payload that crosses the IPC boundary is parsed through one of these
// schemas. Doing the validation in TS keeps the React tree honest even if
// the Rust side changes shape between minor versions.

import { z } from 'zod';

// ---------------------------------------------------------------------------
//  Identity / discovery
// ---------------------------------------------------------------------------

export const SelfInfo = z.object({
  device_id: z.string().uuid().or(z.string().min(1)),
  device_name: z.string(),
  platform: z.string(),
  fingerprint: z.string().nullable(),
  listen_port: z.number().int().nullable(),
  downloads_dir: z.string(),
});
export type SelfInfo = z.infer<typeof SelfInfo>;

export const DiscoveredDevice = z.object({
  device_id: z.string(),
  device_name: z.string(),
  platform: z.string(),
  protocol_version: z.string(),
  capabilities: z.number().int(),
  address: z.string(), // "ip:port"
});
export type DiscoveredDevice = z.infer<typeof DiscoveredDevice>;

export const SessionPeer = z.object({
  device_id: z.string(),
  device_name: z.string(),
  platform: z.string(),
  address: z.string(),
});
export type SessionPeer = z.infer<typeof SessionPeer>;

export const SessionInfo = z.object({
  peer: SessionPeer,
  fingerprint: z.string(),
});
export type SessionInfo = z.infer<typeof SessionInfo>;

// ---------------------------------------------------------------------------
//  Pending offers
// ---------------------------------------------------------------------------

export const PendingOfferKind = z.discriminatedUnion('kind', [
  z.object({
    kind: z.literal('file'),
    name: z.string(),
    size: z.number().int().nonnegative(),
    chunk_size: z.number().int().nonnegative(),
    mime_type: z.string(),
  }),
  z.object({
    kind: z.literal('text'),
    size: z.number().int().nonnegative(),
    mime_type: z.string(),
  }),
  z.object({
    kind: z.literal('clipboard'),
    size: z.number().int().nonnegative(),
    mime_type: z.string(),
  }),
]);
export type PendingOfferKind = z.infer<typeof PendingOfferKind>;

export const PendingOffer = z.object({
  transfer_id: z.string(),
  from_device_id: z.string(),
  from_device_name: z.string(),
  kind: PendingOfferKind,
});
export type PendingOffer = z.infer<typeof PendingOffer>;

// ---------------------------------------------------------------------------
//  Tauri events
// ---------------------------------------------------------------------------

export const SessionReadyEvent = z.object({
  device_id: z.string(),
  fingerprint: z.string(),
  peer: SessionPeer,
});
export type SessionReadyEvent = z.infer<typeof SessionReadyEvent>;

export const SessionDisconnectedEvent = z.object({
  device_id: z.string(),
  reason: z.string(),
});
export type SessionDisconnectedEvent = z.infer<typeof SessionDisconnectedEvent>;

export const TransferProgressEvent = z.object({
  transfer_id: z.string(),
  device_id: z.string(),
  direction: z.enum(['send', 'recv']),
  bytes_done: z.number().int().nonnegative(),
  bytes_total: z.number().int().nonnegative(),
});
export type TransferProgressEvent = z.infer<typeof TransferProgressEvent>;

export const TransferCompletedEvent = z.object({
  transfer_id: z.string(),
  device_id: z.string(),
  direction: z.enum(['send', 'recv']),
  ok: z.boolean(),
  error: z.string().nullable(),
  save_path: z.string().nullable(),
});
export type TransferCompletedEvent = z.infer<typeof TransferCompletedEvent>;

export const TransferAcceptedEvent = z.object({
  transfer_id: z.string(),
  device_id: z.string(),
  resume_offset: z.number().int().nonnegative(),
});
export type TransferAcceptedEvent = z.infer<typeof TransferAcceptedEvent>;

export const TransferRejectedEvent = z.object({
  transfer_id: z.string(),
  device_id: z.string(),
  reason: z.string(),
});
export type TransferRejectedEvent = z.infer<typeof TransferRejectedEvent>;

export const TextReceivedEvent = z.object({
  from_device_id: z.string(),
  content: z.string(),
  mime_type: z.string(),
});
export type TextReceivedEvent = z.infer<typeof TextReceivedEvent>;

export const ClipboardReceivedEvent = z.object({
  from_device_id: z.string(),
  mime_type: z.string(),
  data_base64: z.string(),
});
export type ClipboardReceivedEvent = z.infer<typeof ClipboardReceivedEvent>;
