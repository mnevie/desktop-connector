import { describe, expect, it } from "vitest";
import {
  ConnectorRouter,
  type ConnectorActionResult,
  type ConnectorSnapshot,
  type IncomingConnectorInstance,
  type NormalizedIncomingEvent,
  type OutgoingConnectorInstance,
  type RouteStatusView,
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

  it("disables (in1, out2) independently while (in1, out1) and (in2, out2) continue delivering", async () => {
    const router = new ConnectorRouter();
    const in1 = makeMockIncoming();
    const in2 = makeMockIncoming();
    const out1Log: string[] = [];
    const out2Log: string[] = [];

    router.registerIncoming("in1", in1.instance);
    router.registerIncoming("in2", in2.instance);
    router.registerOutgoing(
      "out1",
      makeMockOutgoing(async (sourceId, events) => {
        for (const ev of events) out1Log.push(`${sourceId}:${ev.event.sourceEventId}`);
      }),
    );
    router.registerOutgoing(
      "out2",
      makeMockOutgoing(async (sourceId, events) => {
        for (const ev of events) out2Log.push(`${sourceId}:${ev.event.sourceEventId}`);
      }),
    );

    router.configureRoutes([
      { incomingId: "in1", outgoingId: "out1", enabled: true },
      { incomingId: "in1", outgoingId: "out2", enabled: true },
      { incomingId: "in2", outgoingId: "out2", enabled: true },
    ]);
    router.ensureRouteMatrix(["in1", "in2"], ["out1", "out2"]);

    // Unconfigured (in2, out1) defaults to disabled
    expect(router.getRouteStatus("in2", "out1")?.enabled).toBe(false);

    // Disable only (in1, out2)
    router.setRouteEnabled("in1", "out2", false);

    in1.emit([createSyntheticNormalizedIncomingEvent("in1", { sourceEventId: "m1" })]);
    in2.emit([createSyntheticNormalizedIncomingEvent("in2", { sourceEventId: "m2" })]);

    await router.flushAndStop(500);

    expect(out1Log).toEqual(["in1:m1"]);
    expect(out2Log).toEqual(["in2:m2"]);
    expect(router.getRouteStatus("in1", "out1")?.deliveredEvents).toBe(1);
    expect(router.getRouteStatus("in1", "out2")?.deliveredEvents).toBe(0);
    expect(router.getRouteStatus("in2", "out2")?.deliveredEvents).toBe(1);
    expect(router.getRouteStatus("in2", "out1")?.deliveredEvents).toBe(0);
  });

  it("supports per-route maxQueueSize and isolates slow/failing out2 from fast out1", async () => {
    const router = new ConnectorRouter({
      maxQueueSize: 10,
      routeMaxQueueSizes: {
        "in1=>out2": 2,
      },
    });
    const in1 = makeMockIncoming();
    const out1Delivered: string[] = [];
    const out2Delivered: string[] = [];

    let releaseOut2!: () => void;
    const out2Gate = new Promise<void>((resolve) => {
      releaseOut2 = resolve;
    });
    let failFirstOut2 = true;

    router.registerIncoming("in1", in1.instance);
    router.registerOutgoing(
      "out1",
      makeMockOutgoing(async (_sourceId, events) => {
        for (const ev of events) out1Delivered.push(ev.event.sourceEventId);
      }),
    );
    router.registerOutgoing(
      "out2",
      makeMockOutgoing(async (_sourceId, events) => {
        await out2Gate;
        if (failFirstOut2) {
          failFirstOut2 = false;
          throw new Error("out2_transient_error");
        }
        for (const ev of events) out2Delivered.push(ev.event.sourceEventId);
      }),
    );

    router.configureRoutes([
      { incomingId: "in1", outgoingId: "out1", enabled: true },
      { incomingId: "in1", outgoingId: "out2", enabled: true },
    ]);

    // First batch enters out2 in-flight and blocks on out2Gate, while out1 delivers immediately
    in1.emit([createSyntheticNormalizedIncomingEvent("in1", { sourceEventId: "e1" })]);
    await flushMicrotasks();
    expect(out1Delivered).toEqual(["e1"]);

    // Send 4 more events while out2 is blocked: out2 cap is 2 so e2 & e3 drop, keeping e4 & e5
    for (const id of ["e2", "e3", "e4", "e5"]) {
      in1.emit([createSyntheticNormalizedIncomingEvent("in1", { sourceEventId: id })]);
      await flushMicrotasks();
    }

    expect(out1Delivered).toEqual(["e1", "e2", "e3", "e4", "e5"]);
    expect(router.getRouteStatus("in1", "out1")).toMatchObject({
      queuedEvents: 0,
      droppedEvents: 0,
      deliveredEvents: 5,
      failedDeliveries: 0,
      lastError: null,
    });
    expect(router.getRouteStatus("in1", "out2")).toMatchObject({
      queuedEvents: 2,
      droppedEvents: 2,
      deliveredEvents: 0,
      failedDeliveries: 0,
    });

    // Shrink cap dynamically via setRouteMaxQueueSize on another route
    router.setRouteEnabled("in2", "out2", true, { maxQueueSize: 5 });
    router.setRouteMaxQueueSize("in2", "out2", 3);
    expect(() => router.setRouteMaxQueueSize("in2", "out2", 0)).toThrow(RangeError);

    // Release out2: first batch fails, remaining queued e4, e5 succeed
    releaseOut2();
    await flushMicrotasks();
    await router.flushAndStop(500);

    expect(out2Delivered).toEqual(["e4", "e5"]);
    expect(router.getRouteStatus("in1", "out2")).toMatchObject({
      queuedEvents: 0,
      droppedEvents: 2,
      deliveredEvents: 2,
      failedDeliveries: 1,
      lastError: null,
    });
  });

  it("emits coalesced onRouteChanged updates on toggle, queue growth, delivery, and error", async () => {
    const warnings: string[] = [];
    const router = new ConnectorRouter({
      maxQueueSize: 2,
      logger: {
        info() {},
        warn(code) {
          warnings.push(code);
        },
        error() {},
      },
    });

    const emissions: Array<RouteStatusView[]> = [];
    const unsub = router.onRouteChanged((routes) => {
      emissions.push(routes.map((r) => ({ ...r })));
    });
    // Throwing listener must be isolated
    const unsubBad = router.onRouteChanged(() => {
      throw new Error("listener_boom");
    });

    let shouldFail = false;
    let releaseGate!: () => void;
    let gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });

    router.registerOutgoing(
      "sink",
      makeMockOutgoing(async () => {
        await gate;
        if (shouldFail) {
          throw new Error("sink_error");
        }
      }),
    );

    // Synchronous configureRoutes + ensureRouteMatrix coalesce into 1 emission
    router.configureRoutes([{ incomingId: "src", outgoingId: "sink", enabled: true }]);
    router.ensureRouteMatrix(["src", "src2"], ["sink"]);
    await Promise.resolve();
    expect(emissions).toHaveLength(1);
    expect(emissions[0]).toHaveLength(2);
    expect(warnings).toContain("route_listener_failed");
    unsubBad();

    // Enqueue triggers queuedEvents > 0 emission, then release triggers deliveredEvents > 0
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "a1" })]);
    await Promise.resolve();
    expect(emissions.some((snap) => snap.some((r) => r.queuedEvents === 1))).toBe(true);

    releaseGate();
    await flushMicrotasks();
    expect(emissions.some((snap) => snap.some((r) => r.deliveredEvents === 1 && r.queuedEvents === 0))).toBe(
      true,
    );

    // Error triggers failedDeliveries + lastError emission
    shouldFail = true;
    gate = Promise.resolve();
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "a2" })]);
    await flushMicrotasks();
    expect(
      emissions.some((snap) =>
        snap.some((r) => r.failedDeliveries === 1 && r.lastError === "sink_error"),
      ),
    ).toBe(true);

    // Toggle disabled triggers enabled: false emission
    const countBeforeToggle = emissions.length;
    router.setRouteEnabled("src", "sink", false);
    await Promise.resolve();
    expect(emissions.length).toBeGreaterThan(countBeforeToggle);
    expect(emissions.at(-1)?.find((r) => r.incomingId === "src")?.enabled).toBe(false);

    // Unsubscribe stops further notifications
    const countAfterUnsub = emissions.length;
    unsub();
    router.setRouteEnabled("src", "sink", true);
    await Promise.resolve();
    expect(emissions).toHaveLength(countAfterUnsub);

    await router.flushAndStop(500);
  });

  it("clears buffered events and stops delivery cleanly when disabling a route mid-queue or same-tick", async () => {
    const router = new ConnectorRouter();
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
      releaseGate = resolve;
    });
    const delivered: string[] = [];

    router.registerOutgoing(
      "sink",
      makeMockOutgoing(async (_sourceId, events) => {
        await gate;
        for (const ev of events) {
          delivered.push(ev.event.sourceEventId);
        }
      }),
    );
    router.setRouteEnabled("src", "sink", true);

    // Put e1 in flight, then buffer e2, e3, e4
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "e1" })]);
    await Promise.resolve();
    router.dispatch("src", [
      createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "e2" }),
      createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "e3" }),
    ]);
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "e4" })]);
    expect(router.getRouteStatus("src", "sink")?.queuedEvents).toBe(3);

    // Disable route while buffered: queue clears cleanly without inflating droppedEvents
    router.setRouteEnabled("src", "sink", false);
    expect(router.getRouteStatus("src", "sink")).toMatchObject({
      enabled: false,
      queuedEvents: 0,
      droppedEvents: 0,
    });

    // Post-disable dispatch is ignored
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "ignored" })]);
    expect(router.getRouteStatus("src", "sink")?.queuedEvents).toBe(0);

    // Re-enable while e1 is still in flight and dispatch e5: only e1 and e5 deliver
    router.setRouteEnabled("src", "sink", true);
    router.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "e5" })]);

    releaseGate();
    await router.flushAndStop(500);
    expect(delivered).toEqual(["e1", "e5"]);

    // Same-tick dispatch + disable before drain microtask cancels delivery
    const router2 = new ConnectorRouter();
    const delivered2: string[] = [];
    router2.registerOutgoing(
      "sink",
      makeMockOutgoing(async (_sourceId, events) => {
        for (const ev of events) {
          delivered2.push(ev.event.sourceEventId);
        }
      }),
    );
    router2.setRouteEnabled("src", "sink", true);
    router2.dispatch("src", [createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "same-tick" })]);
    router2.setRouteEnabled("src", "sink", false);
    await flushMicrotasks();
    await router2.flushAndStop(500);
    expect(delivered2).toEqual([]);
    expect(router2.getRouteStatus("src", "sink")?.queuedEvents).toBe(0);
  });

  it("delivers immediately to fast sink A while slow sink B blocks for 5s", async () => {
    const router = new ConnectorRouter();
    const fastDelivered: string[] = [];
    let slowStarted = false;
    let slowTimer: ReturnType<typeof setTimeout> | undefined;

    router.registerOutgoing(
      "fast-a",
      makeMockOutgoing(async (_sourceId, events) => {
        for (const ev of events) {
          fastDelivered.push(ev.event.sourceEventId);
        }
      }),
    );
    router.registerOutgoing(
      "slow-b",
      makeMockOutgoing(
        () =>
          new Promise<void>((resolve) => {
            slowStarted = true;
            slowTimer = setTimeout(resolve, 5_000);
          }),
      ),
    );
    router.configureRoutes([
      { incomingId: "src", outgoingId: "fast-a", enabled: true },
      { incomingId: "src", outgoingId: "slow-b", enabled: true },
    ]);

    try {
      const startMs = Date.now();
      router.dispatch("src", [
        createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "f1" }),
        createSyntheticNormalizedIncomingEvent("src", { sourceEventId: "f2" }),
      ]);

      while (fastDelivered.length < 2 && Date.now() - startMs < 1_000) {
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      const elapsedMs = Date.now() - startMs;

      expect(fastDelivered).toEqual(["f1", "f2"]);
      expect(slowStarted).toBe(true);
      expect(elapsedMs).toBeLessThan(200);
      await router.flushAndStop(25);
    } finally {
      if (slowTimer !== undefined) {
        clearTimeout(slowTimer);
      }
    }
  });

  it("skips a sibling onRouteChanged listener unsubscribed mid-notification", async () => {
    const router = new ConnectorRouter();
    const calls: string[] = [];
    let unsub2: () => void = () => {};

    const unsub1 = router.onRouteChanged(() => {
      calls.push("L1");
      unsub2();
    });
    unsub2 = router.onRouteChanged(() => {
      calls.push("L2");
    });

    router.setRouteEnabled("src", "sink", true);
    await Promise.resolve();

    expect(calls).toEqual(["L1"]);
    unsub1();
  });

  it("removes routes via removeRoute() and clears buffered events", async () => {
    const router = new ConnectorRouter();
    router.ensureRouteMatrix(["src-1"], ["out-1", "out-2"], true);
    expect(router.getRoutes()).toHaveLength(2);

    expect(router.removeRoute("src-1", "out-2")).toBe(true);
    expect(router.removeRoute("src-1", "out-2")).toBe(false);
    expect(router.getRoutes().map((r) => r.outgoingId)).toEqual(["out-1"]);
    expect(router.getRouteStatus("src-1", "out-2")).toBeNull();
  });
});
