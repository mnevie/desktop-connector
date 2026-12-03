import {
  INGESTION_API_BASE_URL,
  INGESTION_SCHEMA_VERSION,
  IngestEventsBatchRequestSchema,
  type IngestEventsBatchRequest,
} from "@mnevie/ingestion-protocol";
import { IngestionClient, type IngestionClientConfig } from "@mnevie/ingestion-client";

export const APP_NAME = "mnevie-texting-connector" as const;

export function createTextingIngestionClient(
  config: IngestionClientConfig,
): IngestionClient {
  return new IngestionClient({
    ...config,
    baseUrl: config.baseUrl ?? INGESTION_API_BASE_URL,
  });
}

export function validateTextingBatch(payload: unknown): IngestEventsBatchRequest {
  return IngestEventsBatchRequestSchema.parse(payload);
}

export { INGESTION_SCHEMA_VERSION };
export * from "./contacts/contacts-adapter.js";
export * from "./decoder/typedstream.js";
export * from "./mapper/texting-to-ingest.js";
export * from "./media/texting-attachment-uploader.js";
export * from "./reader/chat-db-reader.js";
export * from "./reader/schema-guard.js";
export * from "./runtime/texting-connector-service.js";
export * from "./store/texting-prefs.js";
export * from "./store/texting-spool-store.js";
export * from "./types.js";
