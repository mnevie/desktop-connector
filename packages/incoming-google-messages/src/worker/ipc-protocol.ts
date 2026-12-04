import type {
  GoogleMessagesAttachmentDescriptor,
  GoogleMessagesConversation,
  GoogleMessagesMessage,
  GoogleMessagesMessageDelete,
  GoogleMessagesMessageEdit,
  GoogleMessagesReaction,
  GoogleMessagesSessionRecord,
  GoogleMessagesSyncCursor,
  GoogleMessagesWorkerConnectionState,
} from "../types.js";

export type MainToWorkerMessage =
  | {
      type: "init";
      requestId: string;
      config?: {
        endpointBaseUrl?: string;
        maxAttachmentBytes?: number;
      };
    }
  | {
      type: "start_pairing";
      requestId: string;
    }
  | {
      type: "connect_session";
      requestId: string;
      session: GoogleMessagesSessionRecord;
      syncCursor?: GoogleMessagesSyncCursor | null;
      syncWindow?: "live" | "backfill";
      backfillDays?: number;
    }
  | {
      type: "disconnect_unlink";
      requestId: string;
      revoke: boolean;
    }
  | {
      type: "fetch_history";
      requestId: string;
      sinceMs?: number;
      cursor?: string | null;
    }
  | {
      type: "download_media";
      requestId: string;
      mediaDescriptor: GoogleMessagesAttachmentDescriptor;
      maxBytes: number;
      timeoutMs?: number;
    }
  | {
      type: "ping";
      requestId: string;
    }
  | {
      type: "show_window";
      requestId: string;
    }
  | {
      type: "stop";
      requestId: string;
      revoke?: boolean;
    };

export type WorkerToMainMessage =
  | {
      type: "ready";
      pid?: number;
    }
  | {
      type: "pong";
      requestId: string;
    }
  | {
      type: "rpc_result";
      requestId: string;
      ok: true;
      data?: unknown;
    }
  | {
      type: "rpc_error";
      requestId: string;
      errorCode: string;
      message: string;
    }
  | {
      type: "state_changed";
      state: GoogleMessagesWorkerConnectionState;
      session?: GoogleMessagesSessionRecord;
      syncCursor?: GoogleMessagesSyncCursor;
      errorCode?: string;
      retryAttempt?: number;
      retryDelayMs?: number;
    }
  | {
      type: "qr_updated";
      qrPayload: string;
      expiresAtIso?: string;
    }
  | {
      type: "events_received";
      conversations?: GoogleMessagesConversation[];
      messages?: GoogleMessagesMessage[];
      edits?: GoogleMessagesMessageEdit[];
      deletions?: GoogleMessagesMessageDelete[];
      reactions?: GoogleMessagesReaction[];
      fromHistorySync?: boolean;
      nextCursor?: string | null;
    }
  | {
      type: "error";
      errorCode: string;
      message?: string;
    };

export function isMainToWorkerMessage(value: unknown): value is MainToWorkerMessage {
  return (
    typeof value === "object" &&
    value !== null &&
    "type" in value &&
    typeof (value as { type?: unknown }).type === "string"
  );
}

export function isWorkerToMainMessage(value: unknown): value is WorkerToMainMessage {
  return (
    typeof value === "object" &&
    value !== null &&
    "type" in value &&
    typeof (value as { type?: unknown }).type === "string"
  );
}
