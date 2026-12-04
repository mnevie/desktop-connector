import type { SyncWindowConfig } from "./mapper/wa-to-ingest.js";
import type { WorkerTransport } from "./worker/ipc-protocol.js";

export interface RiskDisclosureState {
  accepted: boolean;
  version: string;
  acceptedAtIso: string | null;
}

export interface SyncSettingsState {
  mode: "live" | "backfill";
  backfillDays: number;
  localCapturePaused: boolean;
}

export type WhatsAppPairingState =
  | "idle"
  | "qr_ready"
  | "code_ready"
  | "paired"
  | "requires_reconnect";

export interface WhatsAppIncomingConfig {
  autoStartWorker?: boolean;
  syncMode?: "live" | "backfill";
  backfillDays?: number;
  syncWindow?: SyncWindowConfig;
  mediaDownloadTimeoutMs?: number;
  maxAttachmentBytes?: number;
  workerShutdownTimeoutMs?: number;
  createWorkerTransport?: () => WorkerTransport;
  onQr?: (qr: string) => void;
  now?: () => number;
}
