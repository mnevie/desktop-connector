import { z } from "zod";

const CONNECTOR_ID_REGEX = /^[a-z0-9][a-z0-9-]*$/;

export const ConnectorPluginEntryConfigSchema = z.object({
  id: z
    .string()
    .trim()
    .min(1, "Connector id must not be empty")
    .regex(CONNECTOR_ID_REGEX, "Connector id must be lowercase alphanumeric/hyphenated"),
  package: z.string().trim().min(1, "Connector package name must not be empty"),
  enabled: z.boolean().default(true),
  config: z.record(z.unknown()).default({}),
});

export type ConnectorPluginEntryConfig = z.infer<typeof ConnectorPluginEntryConfigSchema>;

export const RouteConfigEntrySchema = z.object({
  incomingId: z.string().trim().min(1, "Route incomingId must not be empty"),
  outgoingId: z.string().trim().min(1, "Route outgoingId must not be empty"),
  enabled: z.boolean().default(true),
});

export type RouteConfigEntry = z.infer<typeof RouteConfigEntrySchema>;

export const ConnectorAppConfigSchema = z
  .object({
    incoming: z.array(ConnectorPluginEntryConfigSchema).default([]),
    outgoing: z.array(ConnectorPluginEntryConfigSchema).default([]),
    routes: z.array(RouteConfigEntrySchema).default([]),
  })
  .superRefine((cfg, ctx) => {
    const incomingIds = new Set<string>();
    for (const [index, entry] of cfg.incoming.entries()) {
      if (incomingIds.has(entry.id)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: `Duplicate incoming connector id "${entry.id}"`,
          path: ["incoming", index, "id"],
        });
      }
      incomingIds.add(entry.id);
    }

    const outgoingIds = new Set<string>();
    for (const [index, entry] of cfg.outgoing.entries()) {
      if (outgoingIds.has(entry.id)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: `Duplicate outgoing connector id "${entry.id}"`,
          path: ["outgoing", index, "id"],
        });
      }
      outgoingIds.add(entry.id);
    }

    const routeKeys = new Set<string>();
    for (const [index, route] of cfg.routes.entries()) {
      const key = `${route.incomingId}=>${route.outgoingId}`;
      if (routeKeys.has(key)) {
        ctx.addIssue({
          code: z.ZodIssueCode.custom,
          message: `Duplicate route "${route.incomingId} -> ${route.outgoingId}"`,
          path: ["routes", index],
        });
      }
      routeKeys.add(key);
    }
  });

export type ConnectorAppConfig = z.infer<typeof ConnectorAppConfigSchema>;

export const ConnectorPluginEntryOverrideSchema = z.object({
  id: z.string().trim().min(1).regex(CONNECTOR_ID_REGEX),
  package: z.string().trim().min(1).optional(),
  enabled: z.boolean().optional(),
  config: z.record(z.unknown()).optional(),
});

export type ConnectorPluginEntryOverride = z.infer<
  typeof ConnectorPluginEntryOverrideSchema
>;

export const ConnectorAppConfigOverrideSchema = z.object({
  incoming: z.array(ConnectorPluginEntryOverrideSchema).optional(),
  outgoing: z.array(ConnectorPluginEntryOverrideSchema).optional(),
  routes: z.array(RouteConfigEntrySchema).optional(),
});

export type ConnectorAppConfigOverride = z.infer<
  typeof ConnectorAppConfigOverrideSchema
>;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function deepMergeRecords(
  base: Record<string, unknown>,
  override: Record<string, unknown>,
): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(base)) {
    result[key] = cloneValue(value);
  }
  for (const [key, overrideValue] of Object.entries(override)) {
    if (overrideValue === undefined) {
      continue;
    }
    const baseValue = result[key];
    if (isPlainRecord(baseValue) && isPlainRecord(overrideValue)) {
      result[key] = deepMergeRecords(baseValue, overrideValue);
    } else {
      result[key] = cloneValue(overrideValue);
    }
  }
  return result;
}

function cloneValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => cloneValue(item));
  }
  if (isPlainRecord(value)) {
    const out: Record<string, unknown> = {};
    for (const [key, val] of Object.entries(value)) {
      out[key] = cloneValue(val);
    }
    return out;
  }
  return value;
}

export function parseConnectorAppConfig(raw: unknown): ConnectorAppConfig {
  return ConnectorAppConfigSchema.parse(raw);
}

function mergePluginEntries(
  baseEntries: readonly ConnectorPluginEntryConfig[],
  overrideEntries: readonly ConnectorPluginEntryOverride[] | undefined,
): ConnectorPluginEntryConfig[] {
  const merged = baseEntries.map((entry) => ({
    id: entry.id,
    package: entry.package,
    enabled: entry.enabled,
    config: deepMergeRecords(entry.config, {}),
  }));

  if (!overrideEntries || overrideEntries.length === 0) {
    return merged;
  }

  const byId = new Map<string, ConnectorPluginEntryConfig>(
    merged.map((entry) => [entry.id, entry]),
  );

  for (const override of overrideEntries) {
    const existing = byId.get(override.id);
    if (existing) {
      if (override.package !== undefined) {
        existing.package = override.package;
      }
      if (override.enabled !== undefined) {
        existing.enabled = override.enabled;
      }
      if (override.config !== undefined) {
        existing.config = deepMergeRecords(existing.config, override.config);
      }
    } else if (override.package !== undefined) {
      const added: ConnectorPluginEntryConfig = {
        id: override.id,
        package: override.package,
        enabled: override.enabled ?? true,
        config: override.config ? deepMergeRecords(override.config, {}) : {},
      };
      merged.push(added);
      byId.set(added.id, added);
    }
  }

  return merged;
}

function mergeRoutes(
  baseRoutes: readonly RouteConfigEntry[],
  overrideRoutes: readonly RouteConfigEntry[] | undefined,
): RouteConfigEntry[] {
  const merged = baseRoutes.map((route) => ({ ...route }));
  if (!overrideRoutes || overrideRoutes.length === 0) {
    return merged;
  }

  const byKey = new Map<string, RouteConfigEntry>(
    merged.map((route) => [`${route.incomingId}=>${route.outgoingId}`, route]),
  );

  for (const override of overrideRoutes) {
    const key = `${override.incomingId}=>${override.outgoingId}`;
    const existing = byKey.get(key);
    if (existing) {
      existing.enabled = override.enabled;
    } else {
      const added = { ...override };
      merged.push(added);
      byKey.set(key, added);
    }
  }

  return merged;
}

export function mergeConnectorConfigs(
  baseConfig: ConnectorAppConfig,
  userOverrides?: unknown,
): ConnectorAppConfig {
  const normalizedBase = parseConnectorAppConfig(baseConfig);
  if (userOverrides === null || userOverrides === undefined) {
    return normalizedBase;
  }

  const parsedOverrides = ConnectorAppConfigOverrideSchema.parse(userOverrides);
  const combined: ConnectorAppConfig = {
    incoming: mergePluginEntries(normalizedBase.incoming, parsedOverrides.incoming),
    outgoing: mergePluginEntries(normalizedBase.outgoing, parsedOverrides.outgoing),
    routes: mergeRoutes(normalizedBase.routes, parsedOverrides.routes),
  };

  return parseConnectorAppConfig(combined);
}

export function isSecretConfigSchemaProperty(prop: unknown): boolean {
  if (!isPlainRecord(prop)) {
    return false;
  }
  return (
    prop["type"] === "password" ||
    prop["format"] === "password" ||
    prop["secret"] === true ||
    prop["x-secret"] === true
  );
}

export function stripSecretConfigFields(
  configSchema: Record<string, unknown>,
  config: Record<string, unknown>,
): Record<string, unknown> {
  const properties = isPlainRecord(configSchema["properties"])
    ? configSchema["properties"]
    : undefined;
  const out: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(config)) {
    if (properties && isSecretConfigSchemaProperty(properties[key])) {
      continue;
    }
    out[key] = cloneValue(value);
  }
  return out;
}

export type DestinationConfigValidationResult =
  | {
      ok: true;
      nonSecretConfig: Record<string, unknown>;
      secretFields: Record<string, string>;
      effectiveConfig: Record<string, unknown>;
    }
  | {
      ok: false;
      errorCode: string;
      errorMessage: string;
    };

export function validateAndSplitDestinationConfig(
  configSchema: Record<string, unknown>,
  inputConfig: Record<string, unknown>,
  baseConfig: Record<string, unknown> = {},
): DestinationConfigValidationResult {
  if (!isPlainRecord(inputConfig)) {
    return {
      ok: false,
      errorCode: "invalid_destination_config",
      errorMessage: "Destination configuration must be a plain object.",
    };
  }

  const properties = isPlainRecord(configSchema["properties"])
    ? configSchema["properties"]
    : undefined;
  const requiredSet = new Set<string>();
  if (Array.isArray(configSchema["required"])) {
    for (const reqKey of configSchema["required"]) {
      if (typeof reqKey === "string" && reqKey.trim()) {
        requiredSet.add(reqKey);
      }
    }
  }
  if (properties) {
    for (const [key, rawProp] of Object.entries(properties)) {
      if (isPlainRecord(rawProp) && rawProp["required"] === true) {
        requiredSet.add(key);
      }
    }
  }

  const safeBase = stripSecretConfigFields(configSchema, baseConfig);
  const mergedInput = deepMergeRecords(safeBase, inputConfig);

  if (properties && configSchema["additionalProperties"] === false) {
    for (const key of Object.keys(inputConfig)) {
      if (!Object.prototype.hasOwnProperty.call(properties, key)) {
        return {
          ok: false,
          errorCode: "invalid_destination_config",
          errorMessage: `Unknown configuration field "${key}".`,
        };
      }
    }
  }

  const nonSecretConfig: Record<string, unknown> = {};
  const secretFields: Record<string, string> = {};
  const effectiveConfig: Record<string, unknown> = {};

  if (properties) {
    for (const [key, rawProp] of Object.entries(properties)) {
      const prop = isPlainRecord(rawProp) ? rawProp : {};
      const label =
        typeof prop["title"] === "string" && prop["title"].trim()
          ? prop["title"].trim()
          : key;
      const isSecret = isSecretConfigSchemaProperty(prop);
      const isRequired = requiredSet.has(key);

      let value = mergedInput[key];
      if (value === undefined && prop["default"] !== undefined) {
        value = cloneValue(prop["default"]);
      }

      if (value === undefined || value === null) {
        if (isRequired) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Missing required field "${label}".`,
          };
        }
        continue;
      }

      const rawType = typeof prop["type"] === "string" ? prop["type"] : undefined;

      if (isSecret) {
        if (typeof value !== "string") {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be a string.`,
          };
        }
        if (value.length === 0) {
          if (isRequired) {
            return {
              ok: false,
              errorCode: "invalid_destination_config",
              errorMessage: `Missing required field "${label}".`,
            };
          }
          continue;
        }
        if (typeof prop["minLength"] === "number" && value.length < prop["minLength"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at least ${prop["minLength"]} characters.`,
          };
        }
        if (typeof prop["maxLength"] === "number" && value.length > prop["maxLength"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at most ${prop["maxLength"]} characters.`,
          };
        }
        secretFields[key] = value;
        effectiveConfig[key] = value;
        continue;
      }

      if (rawType === "string") {
        if (typeof value !== "string") {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be a string.`,
          };
        }
        if (value.trim().length === 0) {
          if (isRequired) {
            return {
              ok: false,
              errorCode: "invalid_destination_config",
              errorMessage: `Missing required field "${label}".`,
            };
          }
          if (Object.prototype.hasOwnProperty.call(inputConfig, key)) {
            continue;
          }
        }
        if (Array.isArray(prop["enum"]) && !prop["enum"].includes(value)) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be one of: ${prop["enum"].join(", ")}.`,
          };
        }
        if (typeof prop["minLength"] === "number" && value.length < prop["minLength"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at least ${prop["minLength"]} characters.`,
          };
        }
        if (typeof prop["maxLength"] === "number" && value.length > prop["maxLength"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at most ${prop["maxLength"]} characters.`,
          };
        }
        if (typeof prop["pattern"] === "string") {
          const regex = new RegExp(prop["pattern"]);
          if (!regex.test(value)) {
            return {
              ok: false,
              errorCode: "invalid_destination_config",
              errorMessage: `Field "${label}" does not match expected format.`,
            };
          }
        }
        nonSecretConfig[key] = value;
        effectiveConfig[key] = value;
        continue;
      }

      if (rawType === "number" || rawType === "integer") {
        if (typeof value !== "number" || !Number.isFinite(value)) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be a valid number.`,
          };
        }
        if (rawType === "integer" && !Number.isInteger(value)) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be an integer.`,
          };
        }
        if (typeof prop["minimum"] === "number" && value < prop["minimum"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at least ${prop["minimum"]}.`,
          };
        }
        if (typeof prop["maximum"] === "number" && value > prop["maximum"]) {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be at most ${prop["maximum"]}.`,
          };
        }
        nonSecretConfig[key] = value;
        effectiveConfig[key] = value;
        continue;
      }

      if (rawType === "boolean") {
        if (typeof value !== "boolean") {
          return {
            ok: false,
            errorCode: "invalid_destination_config",
            errorMessage: `Field "${label}" must be a boolean.`,
          };
        }
        nonSecretConfig[key] = value;
        effectiveConfig[key] = value;
        continue;
      }

      nonSecretConfig[key] = cloneValue(value);
      effectiveConfig[key] = cloneValue(value);
    }
  }

  for (const [key, value] of Object.entries(mergedInput)) {
    if (properties && Object.prototype.hasOwnProperty.call(properties, key)) {
      continue;
    }
    if (value !== undefined) {
      nonSecretConfig[key] = cloneValue(value);
      effectiveConfig[key] = cloneValue(value);
    }
  }

  return {
    ok: true,
    nonSecretConfig,
    secretFields,
    effectiveConfig,
  };
}
