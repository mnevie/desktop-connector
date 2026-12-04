import type { RouteConfigEntry } from "./config.js";
import type {
  ConnectorPluginLogger,
  IncomingConnectorInstance,
  NormalizedIncomingEvent,
  OutgoingConnectorInstance,
} from "./contracts.js";
import type { RouteStatusView } from "./ui-types.js";

export const DEFAULT_ROUTE_MAX_QUEUE_SIZE = 1000;

export interface ConnectorRouterOptions {
  maxQueueSize?: number;
  logger?: ConnectorPluginLogger;
  now?: () => Date;
}

interface RouteState {
  incomingId: string;
  outgoingId: string;
  enabled: boolean;
  queue: NormalizedIncomingEvent[][];
  queuedEvents: number;
  droppedEvents: number;
  deliveredEvents: number;
  failedDeliveries: number;
  lastError: string | null;
  lastDeliveredAtIso: string | null;
  draining: boolean;
  drainPromise: Promise<void> | null;
}

function makeRouteKey(incomingId: string, outgoingId: string): string {
  return `${incomingId}=>${outgoingId}`;
}

function sanitizeErrorMessage(err: unknown): string {
  const raw = err instanceof Error ? err.message : String(err);
  const trimmed = raw.trim();
  if (!trimmed) {
    return "route_delivery_failed";
  }
  return trimmed.length > 240 ? `${trimmed.slice(0, 240)}...` : trimmed;
}

export class ConnectorRouter {
  private readonly maxQueueSize: number;
  private readonly logger?: ConnectorPluginLogger;
  private readonly now: () => Date;

  private readonly incomingSubscriptions = new Map<string, () => void>();
  private readonly outgoingInstances = new Map<string, OutgoingConnectorInstance>();
  private readonly routes = new Map<string, RouteState>();

  private accepting = true;
  private hardStopped = false;

  constructor(options: ConnectorRouterOptions = {}) {
    const maxQueueSize = options.maxQueueSize ?? DEFAULT_ROUTE_MAX_QUEUE_SIZE;
    if (!Number.isInteger(maxQueueSize) || maxQueueSize < 1) {
      throw new RangeError(
        `ConnectorRouter maxQueueSize must be a positive integer, got ${maxQueueSize}`,
      );
    }
    this.maxQueueSize = maxQueueSize;
    this.logger = options.logger;
    this.now = options.now ?? (() => new Date());
  }

  registerIncoming(incomingId: string, instance: IncomingConnectorInstance): void {
    const existingUnsub = this.incomingSubscriptions.get(incomingId);
    if (existingUnsub) {
      existingUnsub();
      this.incomingSubscriptions.delete(incomingId);
    }

    if (!this.accepting) {
      return;
    }

    const unsubscribe = instance.onEvents((events) => {
      this.dispatch(incomingId, events);
    });
    this.incomingSubscriptions.set(incomingId, unsubscribe);
  }

  unregisterIncoming(incomingId: string): void {
    const unsub = this.incomingSubscriptions.get(incomingId);
    if (unsub) {
      unsub();
      this.incomingSubscriptions.delete(incomingId);
    }
  }

  registerOutgoing(outgoingId: string, instance: OutgoingConnectorInstance): void {
    this.outgoingInstances.set(outgoingId, instance);
    for (const route of this.routes.values()) {
      if (route.outgoingId === outgoingId && route.enabled && route.queue.length > 0) {
        this.scheduleDrain(route);
      }
    }
  }

  unregisterOutgoing(outgoingId: string): void {
    this.outgoingInstances.delete(outgoingId);
  }

  configureRoutes(routes: readonly RouteConfigEntry[]): void {
    for (const entry of routes) {
      this.setRouteEnabled(entry.incomingId, entry.outgoingId, entry.enabled);
    }
  }

  setRouteEnabled(incomingId: string, outgoingId: string, enabled: boolean): void {
    const key = makeRouteKey(incomingId, outgoingId);
    const existing = this.routes.get(key);
    if (existing) {
      existing.enabled = enabled;
      if (!enabled && existing.queuedEvents > 0) {
        existing.queue.length = 0;
        existing.queuedEvents = 0;
      } else if (enabled && existing.queue.length > 0) {
        this.scheduleDrain(existing);
      }
      return;
    }

    this.routes.set(key, {
      incomingId,
      outgoingId,
      enabled,
      queue: [],
      queuedEvents: 0,
      droppedEvents: 0,
      deliveredEvents: 0,
      failedDeliveries: 0,
      lastError: null,
      lastDeliveredAtIso: null,
      draining: false,
      drainPromise: null,
    });
  }

  getRouteStatus(incomingId: string, outgoingId: string): RouteStatusView | null {
    const route = this.routes.get(makeRouteKey(incomingId, outgoingId));
    if (!route) {
      return null;
    }
    return this.toRouteStatusView(route);
  }

  getRoutes(): readonly RouteStatusView[] {
    return Array.from(this.routes.values(), (route) => this.toRouteStatusView(route));
  }

  dispatch(incomingId: string, events: readonly NormalizedIncomingEvent[]): void {
    if (!this.accepting || this.hardStopped || events.length === 0) {
      return;
    }

    for (const route of this.routes.values()) {
      if (route.incomingId !== incomingId || !route.enabled) {
        continue;
      }
      if (!this.outgoingInstances.has(route.outgoingId)) {
        continue;
      }

      this.enqueueForRoute(route, events);
      this.scheduleDrain(route);
    }
  }

  async flushAndStop(timeoutMs = 5000): Promise<void> {
    this.accepting = false;

    for (const unsub of this.incomingSubscriptions.values()) {
      try {
        unsub();
      } catch (err) {
        this.logger?.warn("route_unsubscribe_failed", {
          error: sanitizeErrorMessage(err),
        });
      }
    }
    this.incomingSubscriptions.clear();

    const activeDrains: Promise<void>[] = [];
    for (const route of this.routes.values()) {
      if (route.enabled && route.queue.length > 0 && this.outgoingInstances.has(route.outgoingId)) {
        this.scheduleDrain(route);
      }
      if (route.drainPromise) {
        activeDrains.push(route.drainPromise);
      }
    }

    if (activeDrains.length === 0) {
      this.hardStopped = true;
      return;
    }

    const boundedTimeoutMs = Math.max(0, timeoutMs);
    let timer: ReturnType<typeof setTimeout> | undefined;
    let timedOut = false;

    try {
      await Promise.race([
        Promise.all(activeDrains).then(() => undefined),
        new Promise<void>((resolve) => {
          timer = setTimeout(() => {
            timedOut = true;
            resolve();
          }, boundedTimeoutMs);
        }),
      ]);
    } finally {
      if (timer !== undefined) {
        clearTimeout(timer);
      }
    }

    this.hardStopped = true;
    if (timedOut) {
      for (const route of this.routes.values()) {
        if (route.queuedEvents > 0) {
          const dropped = route.queuedEvents;
          route.droppedEvents += dropped;
          route.queue.length = 0;
          route.queuedEvents = 0;
          this.logger?.warn("route_flush_timeout_dropped", {
            incomingId: route.incomingId,
            outgoingId: route.outgoingId,
            droppedEvents: dropped,
            timeoutMs: boundedTimeoutMs,
          });
        }
      }
    }
  }

  private enqueueForRoute(
    route: RouteState,
    incomingEvents: readonly NormalizedIncomingEvent[],
  ): void {
    let batchToEnqueue = incomingEvents.slice();
    let droppedCount = 0;

    if (batchToEnqueue.length > this.maxQueueSize) {
      const overflowFromIncoming = batchToEnqueue.length - this.maxQueueSize;
      droppedCount += overflowFromIncoming + route.queuedEvents;
      route.queue.length = 0;
      route.queuedEvents = 0;
      batchToEnqueue = batchToEnqueue.slice(overflowFromIncoming);
    } else {
      while (
        route.queuedEvents + batchToEnqueue.length > this.maxQueueSize &&
        route.queue.length > 0
      ) {
        const excess = route.queuedEvents + batchToEnqueue.length - this.maxQueueSize;
        const head = route.queue[0];
        if (!head) {
          break;
        }
        if (head.length <= excess) {
          route.queue.shift();
          route.queuedEvents -= head.length;
          droppedCount += head.length;
        } else {
          head.splice(0, excess);
          route.queuedEvents -= excess;
          droppedCount += excess;
        }
      }
    }

    if (droppedCount > 0) {
      route.droppedEvents += droppedCount;
      this.logger?.warn("route_queue_overflow", {
        incomingId: route.incomingId,
        outgoingId: route.outgoingId,
        droppedEvents: droppedCount,
        maxQueueSize: this.maxQueueSize,
      });
    }

    if (batchToEnqueue.length > 0) {
      route.queue.push(batchToEnqueue);
      route.queuedEvents += batchToEnqueue.length;
    }
  }

  private scheduleDrain(route: RouteState): void {
    if (this.hardStopped || route.draining || !route.enabled || route.queue.length === 0) {
      return;
    }

    const outgoing = this.outgoingInstances.get(route.outgoingId);
    if (!outgoing) {
      return;
    }

    route.draining = true;
    const drain = (async () => {
      try {
        await Promise.resolve();
        while (!this.hardStopped && route.enabled && route.queue.length > 0) {
          const targetOutgoing = this.outgoingInstances.get(route.outgoingId);
          if (!targetOutgoing) {
            break;
          }

          const batch = route.queue.shift();
          if (!batch || batch.length === 0) {
            continue;
          }
          route.queuedEvents = Math.max(0, route.queuedEvents - batch.length);

          try {
            await targetOutgoing.ingest(route.incomingId, batch);
            route.deliveredEvents += batch.length;
            route.lastDeliveredAtIso = this.now().toISOString();
            route.lastError = null;
          } catch (err) {
            route.failedDeliveries += 1;
            route.lastError = sanitizeErrorMessage(err);
            this.logger?.warn("route_delivery_failed", {
              incomingId: route.incomingId,
              outgoingId: route.outgoingId,
              batchSize: batch.length,
              error: route.lastError,
            });
          }
        }
      } finally {
        route.draining = false;
        route.drainPromise = null;
      }
    })();

    route.drainPromise = drain;
  }

  private toRouteStatusView(route: RouteState): RouteStatusView {
    return {
      incomingId: route.incomingId,
      outgoingId: route.outgoingId,
      enabled: route.enabled,
      queuedEvents: route.queuedEvents,
      droppedEvents: route.droppedEvents,
      deliveredEvents: route.deliveredEvents,
      failedDeliveries: route.failedDeliveries,
      lastError: route.lastError,
      lastDeliveredAtIso: route.lastDeliveredAtIso,
    };
  }
}
