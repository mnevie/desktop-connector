import { describe, expect, it } from "vitest";
import {
  ConnectorRouter,
  type ConnectorActionResult,
  type ConnectorSnapshot,
  type IncomingConnectorInstance,
  type NormalizedIncomingEvent,
  type OutgoingConnectorInstance,
} from "../src/index.js";
import { createSyntheticNormalizedIncomingEvent } from "../src/testing/index.js";

const EMPTY_SNAPSHOT: ConnectorSnapshot = {
  status: "connected",
  statusLabel: "Connected",
  uiView: {
    overviewCard: { metrics: [] },
    sections: [],
  },
};

function makeMockIncoming(): {
  instance: IncomingConnectorInstance;
  emit(events: readonly NormalizedIncomingEvent[]): void;
  getListenerCount(): number;
} {
  const listeners = new Set<
    (events: readonly NormalizedIncomingEvent[]) => void | Promise<void>
  >();
  return {
    instance: {
      async start() {},
      async stop() {},
      getSnapshot() {
        return EMPTY_SNAPSHOT;
      },
      onStateChanged() {
        return () => {};
      },
      onEvents(listener) {
        listeners.add(listener);
        return () => {
          listeners.delete(listener);
        };
      },
      async invokeAction(): Promise<ConnectorActionResult> {
        return { ok: false, errorCode: "unsupported" };
      },
    },
    emit(events) {
      for (const listener of listeners) {
        void listener(events);
      }
    },
    getListenerCount() {
      return listeners.size;
    },
  };
}

function makeMockOutgoing(
  handler: (sourceId: string, events: readonly NormalizedIncomingEvent[]) => Promise<void>,
): OutgoingConnectorInstance {
  return {
    async start() {},
    async stop() {},
    ingest: handler,
    getSnapshot() {
      return EMPTY_SNAPSHOT;
    },
    onStateChanged() {
      return () => {};
    },
    async invokeAction(): Promise<ConnectorActionResult> {
      return { ok: false, errorCode: "unsupported" };
    },
  };
}

async function flushMicrotasks(): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, 25));
}

describe("ConnectorRouter", () => {
  it("routes enabled incoming->outgoing pairs and isolates sibling routes on error", async () => {
    const warnings: Array<{ code: string; meta?: unknown }> = [];
    const router = new ConnectorRouter({
      logger: {
        info() {},
        warn(code, meta) {
          warnings.push({ code, meta });
        },
        error() {},
      },
    });

    const incoming = makeMockIncoming();
    const deliveredToA: string[] = [];

    const outgoingA = makeMockOutgoing(async (_sourceId, events) => {
      for (const ev of events) {
        deliveredToA.push(ev.event.sourceEventId);
      }
    });
    const outgoingB = makeMockOutgoing(async () => {
      throw new Error("destination B temporary failure");
    });

    router.registerIncoming("whatsapp", incoming.instance);
    router.registerOutgoing("dest-a", outgoingA);
    router.registerOutgoing("dest-b", outgoingB);
    router.configureRoutes([
      { incomingId: "whatsapp", outgoingId: "dest-a", enabled: true },
      { incomingId: "whatsapp", outgoingId: "dest-b", enabled: true },
    ]);

    incoming.emit([
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "ev-1" }),
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "ev-2" }),
    ]);

    await flushMicrotasks();

    expect(deliveredToA).toEqual(["ev-1", "ev-2"]);

    const routes = router.getRoutes();
    const routeA = routes.find((r) => r.outgoingId === "dest-a");
    const routeB = routes.find((r) => r.outgoingId === "dest-b");

    expect(routeA?.deliveredEvents).toBe(2);
    expect(routeA?.failedDeliveries).toBe(0);
    expect(routeA?.lastError).toBeNull();
    expect(routeA?.lastDeliveredAtIso).toBeTruthy();

    expect(routeB?.deliveredEvents).toBe(0);
    expect(routeB?.failedDeliveries).toBe(1);
    expect(routeB?.lastError).toContain("destination B temporary failure");
    expect(warnings.some((w) => w.code === "route_delivery_failed")).toBe(true);

    await router.flushAndStop(500);
    expect(incoming.getListenerCount()).toBe(0);
  });

  it("supports setRouteEnabled to disable and re-enable routes dynamically", async () => {
    const router = new ConnectorRouter();
    const incoming = makeMockIncoming();
    const delivered: string[] = [];

    router.registerIncoming("whatsapp", incoming.instance);
    router.registerOutgoing(
      "mnevie",
      makeMockOutgoing(async (_sourceId, events) => {
        for (const ev of events) delivered.push(ev.event.sourceEventId);
      }),
    );
    router.setRouteEnabled("whatsapp", "mnevie", false);

    incoming.emit([
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "ignored-1" }),
    ]);
    await flushMicrotasks();
    expect(delivered).toEqual([]);

    router.setRouteEnabled("whatsapp", "mnevie", true);
    incoming.emit([
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "delivered-2" }),
    ]);
    await router.flushAndStop(500);
    expect(delivered).toEqual(["delivered-2"]);
  });

  it("enforces bounded per-route FIFO queue and drops oldest events on overflow without blocking sibling routes", async () => {
    const warnings: Array<{ code: string; meta?: unknown }> = [];
    const router = new ConnectorRouter({
      maxQueueSize: 3,
      logger: {
        info() {},
        warn(code, meta) {
          warnings.push({ code, meta });
        },
        error() {},
      },
    });

    const incoming = makeMockIncoming();
    let releaseSlow!: () => void;
    const slowGate = new Promise<void>((resolve) => {
      releaseSlow = resolve;
    });

    const slowDelivered: string[] = [];
    const fastDelivered: string[] = [];

    router.registerIncoming("sms", incoming.instance);
    router.registerOutgoing(
      "slow",
      makeMockOutgoing(async (_sourceId, events) => {
        await slowGate;
        for (const ev of events) slowDelivered.push(ev.event.sourceEventId);
      }),
    );
    router.registerOutgoing(
      "fast",
      makeMockOutgoing(async (_sourceId, events) => {
        for (const ev of events) fastDelivered.push(ev.event.sourceEventId);
      }),
    );

    router.configureRoutes([
      { incomingId: "sms", outgoingId: "slow", enabled: true },
      { incomingId: "sms", outgoingId: "fast", enabled: true },
    ]);

    // First event enters slow's in-flight ingest() and blocks on slowGate
    incoming.emit([createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e1" })]);
    await Promise.resolve();

    // Fast route delivers immediately while slow route is blocked
    await flushMicrotasks();
    expect(fastDelivered).toEqual(["e1"]);

    // Enqueue 5 more events while slow is still blocked -> slow queue cap 3 drops e2 and e3,
    // while fast drains each event immediately without overflowing
    for (const id of ["e2", "e3", "e4", "e5", "e6"]) {
      incoming.emit([createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: id })]);
      await flushMicrotasks();
    }

    const slowStatusBeforeRelease = router.getRouteStatus("sms", "slow");
    expect(slowStatusBeforeRelease?.queuedEvents).toBe(3);
    expect(slowStatusBeforeRelease?.droppedEvents).toBe(2);
    expect(warnings.some((w) => w.code === "route_queue_overflow")).toBe(true);

    releaseSlow();
    await router.flushAndStop(1000);

    expect(slowDelivered).toEqual(["e1", "e4", "e5", "e6"]);
    expect(fastDelivered).toEqual(["e1", "e2", "e3", "e4", "e5", "e6"]);
  });

  it("flushAndStop resolves within timeoutMs even if a destination hangs", async () => {
    const router = new ConnectorRouter();
    const incoming = makeMockIncoming();

    router.registerIncoming("whatsapp", incoming.instance);
    router.registerOutgoing(
      "hanging",
      makeMockOutgoing(() => new Promise<void>(() => {})),
    );
    router.setRouteEnabled("whatsapp", "hanging", true);

    incoming.emit([createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "h1" })]);
    incoming.emit([createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "h2" })]);

    const start = Date.now();
    await router.flushAndStop(60);
    const elapsed = Date.now() - start;

    expect(elapsed).toBeLessThan(1000);
    expect(incoming.getListenerCount()).toBe(0);
  });

  it("rejects non-positive or non-integer maxQueueSize", () => {
    expect(() => new ConnectorRouter({ maxQueueSize: 0 })).toThrow(RangeError);
    expect(() => new ConnectorRouter({ maxQueueSize: -3 })).toThrow(RangeError);
    expect(() => new ConnectorRouter({ maxQueueSize: 1.5 })).toThrow(RangeError);
    expect(() => new ConnectorRouter({ maxQueueSize: Number.NaN })).toThrow(RangeError);
  });

  it("isolates synchronous throws and async rejections in ingest() and clears lastError on recovery", async () => {
    const warnings: Array<{ code: string; meta?: unknown }> = [];
    const router = new ConnectorRouter({
      logger: {
        info() {},
        warn(code, meta) {
          warnings.push({ code, meta });
        },
        error() {},
      },
    });

    const delivered: string[] = [];
    let attempt = 0;

    router.registerOutgoing(
      "flaky",
      makeMockOutgoing((_sourceId, events) => {
        attempt += 1;
        if (attempt === 1) {
          throw new Error("synchronous ingest failure");
        }
        if (attempt === 2) {
          return Promise.reject(new Error("async ingest rejection"));
        }
        for (const ev of events) {
          delivered.push(ev.event.sourceEventId);
        }
        return Promise.resolve();
      }),
    );
    router.setRouteEnabled("whatsapp", "flaky", true);

    router.dispatch("whatsapp", [
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "sync-fail" }),
    ]);
    router.dispatch("whatsapp", [
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "async-fail" }),
    ]);
    router.dispatch("whatsapp", [
      createSyntheticNormalizedIncomingEvent("whatsapp", { sourceEventId: "ok-after-recovery" }),
    ]);

    await router.flushAndStop(500);

    const status = router.getRouteStatus("whatsapp", "flaky");
    expect(status?.failedDeliveries).toBe(2);
    expect(status?.deliveredEvents).toBe(1);
    expect(status?.lastError).toBeNull();
    expect(delivered).toEqual(["ok-after-recovery"]);
    expect(warnings.filter((w) => w.code === "route_delivery_failed")).toHaveLength(2);
  });

  it("drops oldest queued and excess incoming events when a single batch exceeds maxQueueSize", async () => {
    const router = new ConnectorRouter({ maxQueueSize: 3 });
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const delivered: string[] = [];

    router.registerOutgoing(
      "dest",
      makeMockOutgoing(async (_sourceId, events) => {
        await gate;
        for (const ev of events) {
          delivered.push(ev.event.sourceEventId);
        }
      }),
    );
    router.setRouteEnabled("sms", "dest", true);

    // Put e1 in flight
    router.dispatch("sms", [createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e1" })]);
    await Promise.resolve();

    // Queue e2, e3
    router.dispatch("sms", [
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e2" }),
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e3" }),
    ]);

    // Single batch of 5 (> maxQueueSize=3) drops e2, e3, e4, e5 and keeps e6, e7, e8
    router.dispatch("sms", [
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e4" }),
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e5" }),
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e6" }),
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e7" }),
      createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "e8" }),
    ]);

    const statusBeforeRelease = router.getRouteStatus("sms", "dest");
    expect(statusBeforeRelease?.queuedEvents).toBe(3);
    expect(statusBeforeRelease?.droppedEvents).toBe(4);

    releaseGate();
    await router.flushAndStop(500);
    expect(delivered).toEqual(["e1", "e6", "e7", "e8"]);
  });

  it("accounts dropped queuedEvents and logs route_flush_timeout_dropped when flushAndStop times out", async () => {
    const warnings: Array<{ code: string; meta?: unknown }> = [];
    const router = new ConnectorRouter({
      maxQueueSize: 10,
      logger: {
        info() {},
        warn(code, meta) {
          warnings.push({ code, meta });
        },
        error() {},
      },
    });
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });

    router.registerOutgoing(
      "stalled",
      makeMockOutgoing(async () => {
        await gate;
      }),
    );
    router.setRouteEnabled("sms", "stalled", true);

    router.dispatch("sms", [createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "h1" })]);
    await Promise.resolve();
    router.dispatch("sms", [createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "h2" })]);
    router.dispatch("sms", [createSyntheticNormalizedIncomingEvent("sms", { sourceEventId: "h3" })]);

    await router.flushAndStop(30);

    const status = router.getRouteStatus("sms", "stalled");
    expect(status?.queuedEvents).toBe(0);
    expect(status?.droppedEvents).toBe(2);
    expect(warnings.some((w) => w.code === "route_flush_timeout_dropped")).toBe(true);

    releaseGate();
  });
});
