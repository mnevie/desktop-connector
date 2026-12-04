import type { AttachmentKind } from "@mnevie/ingestion-protocol";

export const MIN_BACKFILL_DAYS = 1;
export const MAX_BACKFILL_DAYS = 7;

export type GoogleMessagesTransportKind = "sms" | "rcs";

export type GoogleMessagesConversationType = "direct" | "group";

export type GoogleMessagesPairingState =
  | "idle"
  | "qr_ready"
  | "paired"
  | "requires_reconnect";

export type GoogleMessagesWorkerConnectionState =
  | "idle"
  | "pairing"
  | "connected"
  | "reconnecting"
  | "requires_reconnect"
  | "disconnected";

export type SyncWindowConfig =
  | {
      mode: "live";
      connectedAt: Date;
    }
  | {
      mode: "backfill";
      fromAt: Date;
      toAt: Date;
      reason?: "initial_catchup" | "migration_backfill" | "reconnect_resync";
    };

export interface SyncSettingsState {
  mode: "live" | "backfill";
  backfillDays: number;
  localCapturePaused: boolean;
}

export interface GoogleMessagesSessionRecord {
  pairKey: string;
  sessionToken: string;
  deviceId: string;
  mobileId: string;
  pairedAtIso: string;
  accountPhoneE164?: string | null;
  accountDisplayName?: string | null;
  ecdhPrivateKeyPem?: string | null;
  ecdhPublicKeyPem?: string | null;
  serverPublicKeyBase64?: string | null;
}

export interface GoogleMessagesSyncCursor {
  lastSyncAtMs: number;
  syncWindow: "live" | "backfill";
  backfillDays?: number;
  lastConversationCursor?: string | null;
  lastMessageCursor?: string | null;
}

export interface GoogleMessagesParticipant {
  id: string;
  phoneE164?: string | null;
  displayName?: string | null;
  isSelf?: boolean;
}

export interface GoogleMessagesAttachmentDescriptor {
  mediaId: string;
  mediaUrl?: string | null;
  encryptionKeyBase64?: string | null;
  encryptionHmacBase64?: string | null;
  mimeType?: string | null;
  fileName?: string | null;
  sizeBytes?: number;
  kind?: AttachmentKind;
}

export interface GoogleMessagesReaction {
  targetMessageId: string;
  threadId?: string | null;
  conversationType?: GoogleMessagesConversationType;
  actorId: string;
  actorPhoneE164?: string | null;
  actorDisplayName?: string | null;
  isSelf?: boolean;
  emoji: string;
  action?: "add" | "remove";
  reactedAtMs: number;
}

export interface GoogleMessagesConversation {
  threadId: string;
  title?: string | null;
  isGroup: boolean;
  isRcs?: boolean;
  protocol?: "sms" | "mms" | "rcs";
  rcsCapabilities?: boolean;
  participants?: GoogleMessagesParticipant[];
  lastMessageAtMs?: number;
}

export interface GoogleMessagesMessage {
  messageId: string;
  threadId: string;
  conversationType?: GoogleMessagesConversationType;
  senderId?: string | null;
  senderPhoneE164?: string | null;
  senderDisplayName?: string | null;
  isFromSelf: boolean;
  text?: string | null;
  subject?: string | null;
  timestampMs: number;
  protocol?: "sms" | "mms" | "rcs";
  isRcs?: boolean;
  rcsCapabilities?: boolean;
  replyToMessageId?: string | null;
  attachments?: GoogleMessagesAttachmentDescriptor[];
  reactions?: GoogleMessagesReaction[];
  editedAtMs?: number;
  deletedAtMs?: number;
  deletedForEveryone?: boolean;
}

export interface GoogleMessagesMessageEdit {
  messageId: string;
  threadId: string;
  conversationType?: GoogleMessagesConversationType;
  text?: string | null;
  editedAtMs: number;
  protocol?: "sms" | "mms" | "rcs";
  isRcs?: boolean;
  rcsCapabilities?: boolean;
  attachments?: GoogleMessagesAttachmentDescriptor[];
}

export interface GoogleMessagesMessageDelete {
  messageId: string;
  threadId: string;
  conversationType?: GoogleMessagesConversationType;
  deletedAtMs: number;
  protocol?: "sms" | "mms" | "rcs";
  isRcs?: boolean;
  rcsCapabilities?: boolean;
  deletionScope?: "for_everyone" | "for_self" | "retracted";
}

export interface WorkerTransport {
  postMessage(message: unknown): void;
  onMessage(listener: (message: unknown) => void): () => void;
  onExit(listener: (code: number) => void): () => void;
  kill(): boolean;
}

export interface ParentPortLike {
  postMessage(message: unknown): void;
  on(event: "message", listener: (ev: { data: unknown }) => void): unknown;
  off?(event: "message", listener: (ev: { data: unknown }) => void): unknown;
}

export interface GoogleMessagesIncomingConfig {
  autoStartWorker?: boolean;
  autoConnect?: boolean;
  syncMode?: "live" | "backfill";
  backfillDays?: number;
  syncWindow?: SyncWindowConfig;
  mediaDownloadTimeoutMs?: number;
  maxAttachmentBytes?: number;
  workerShutdownTimeoutMs?: number;
  endpointBaseUrl?: string;
  transportMode?: "web-window" | "utility-process";
  createWorkerTransport?: () => WorkerTransport;
  onQr?: (qr: string) => void;
  now?: () => number;
}
