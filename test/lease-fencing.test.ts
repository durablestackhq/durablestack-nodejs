import test from "node:test";
import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { InMemoryDurableJobStore } from "../src/in-memory-store.js";
import { DurableStackProcessor } from "../src/processor.js";
import { DurableJobRegistry } from "../src/registry.js";
import { normalizeOptions, resolveLeaseTiming } from "../src/options.js";
import { DurableStackLeaseLostError } from "../src/lease-keeper.js";
import type { DurableJobHandler, DurableStackLogger, DurableStackOptions, JobContext } from "../src/types.js";

type Captured = { level: "warn" | "error"; message: string };

function captureLogger(): { logger: DurableStackLogger; lines: Captured[] } {
  const lines: Captured[] = [];
  return {
    lines,
    logger: {
      warn: (message: string) => lines.push({ level: "warn", message }),
      error: (message: string) => lines.push({ level: "error", message })
    }
  };
}

function createProcessor(
  store: InMemoryDurableJobStore,
  handler: DurableJobHandler,
  options: DurableStackOptions
): DurableStackProcessor {
  const registry = new DurableJobRegistry();
  registry.register({ jobName: "job", jobType: "job", maxAttempts: 5, handler });
  return new DurableStackProcessor(store, registry, normalizeOptions({ workerName: "worker-a", ...options }), []);
}

function waitFor(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitUntil(predicate: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error("timed out waiting for condition");
    }
    await waitFor(10);
  }
}

function untilAborted(signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) {
      resolve();
      return;
    }
    signal.addEventListener("abort", () => resolve(), { once: true });
  });
}

test("job context exposes runId, attempt, leaseToken, fencingToken and the abort signal", async () => {
  const store = new InMemoryDurableJobStore();
  let seen: JobContext | undefined;
  let thirdArg: AbortSignal | undefined;
  const processor = createProcessor(store, async (_payload, context, signal) => {
    seen = context;
    thirdArg = signal;
  }, { leaseDurationSeconds: 30 });

  const runId = await store.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await processor.processOnce(new AbortController().signal);
  await processor.drainInFlightRuns(5);

  assert.ok(seen);
  assert.equal(seen.runId, runId);
  assert.equal(seen.attempt, 1);
  assert.equal(seen.maxAttempts, 5);
  assert.equal(typeof seen.leaseToken, "string");
  assert.ok(seen.leaseToken.length > 0);
  assert.equal(seen.fencingToken, 1);
  assert.equal(seen.signal, thirdArg);
  assert.equal((await store.getRun(runId))?.status, "succeeded");
});

test("renewal that keeps failing aborts the job at the local deadline, before the lease can expire", async () => {
  class FailingRenewalStore extends InMemoryDurableJobStore {
    public calls = 0;
    override async extendLease(): Promise<boolean> {
      this.calls += 1;
      throw new Error("simulated renewal failure: connection reset");
    }
  }

  const store = new FailingRenewalStore();
  const { logger, lines } = captureLogger();
  let abortedAfterMs = -1;
  let reason: unknown;
  let startedAt = 0;
  const processor = createProcessor(store, async (_payload, _context, signal) => {
    startedAt = performance.now();
    await untilAborted(signal);
    abortedAfterMs = performance.now() - startedAt;
    reason = signal.reason;
    throw new Error("stopped");
  }, { leaseDurationSeconds: 3, logger });

  const runId = await store.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await processor.processOnce(new AbortController().signal);
  await processor.drainInFlightRuns(10);

  // Defaults for a 3s lease: renew every 1s, margin 1s -> local deadline at ~2s.
  assert.ok(abortedAfterMs > 0, "handler must be aborted");
  assert.ok(abortedAfterMs < 3000, `abort (${Math.round(abortedAfterMs)}ms) must come before the 3s lease expiry`);
  assert.ok(abortedAfterMs >= 1500, `abort (${Math.round(abortedAfterMs)}ms) should be at the local deadline, not immediate`);
  assert.ok(store.calls >= 2, "failed renewals must be retried with backoff");
  assert.ok(reason instanceof DurableStackLeaseLostError);
  assert.equal(reason.reason, "deadline-exceeded");
  assert.ok(lines.some((l) => l.level === "warn" && l.message.includes("lease renewal failed")));
  assert.ok(lines.some((l) => l.level === "error" && l.message.includes("lease deadline passed")));
  assert.ok(lines.some((l) => l.level === "warn" && l.message.includes("discarding failure result")));
  // The failure write was discarded; the run stays leased until it expires and is reclaimed.
  assert.equal((await store.getRun(runId))?.status, "leased");
});

test("a stalled (hanging) renewal times out and the local deadline still aborts the job", async () => {
  class StallingRenewalStore extends InMemoryDurableJobStore {
    public calls = 0;
    override extendLease(): Promise<boolean> {
      this.calls += 1;
      return new Promise<boolean>(() => undefined); // never settles
    }
  }

  const store = new StallingRenewalStore();
  const { logger, lines } = captureLogger();
  let abortedAfterMs = -1;
  let reason: unknown;
  const processor = createProcessor(store, async (_payload, _context, signal) => {
    const startedAt = performance.now();
    await untilAborted(signal);
    abortedAfterMs = performance.now() - startedAt;
    reason = signal.reason;
    throw new Error("stopped");
  }, { leaseDurationSeconds: 3, logger });

  await store.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await processor.processOnce(new AbortController().signal);
  await processor.drainInFlightRuns(10);

  assert.ok(abortedAfterMs > 0 && abortedAfterMs < 3000, `abort at ${Math.round(abortedAfterMs)}ms must precede lease expiry`);
  assert.ok(reason instanceof DurableStackLeaseLostError);
  assert.equal(reason.reason, "deadline-exceeded");
  assert.ok(store.calls >= 2, "a timed-out renewal must be retried rather than awaited forever");
  assert.ok(lines.some((l) => l.level === "warn" && l.message.includes("timed out")));
  assert.ok(lines.some((l) => l.level === "error" && l.message.includes("lease deadline passed")));
});

test("renewal that finds the lease gone aborts the job immediately with reason lease-lost", async () => {
  class LeaseGoneStore extends InMemoryDurableJobStore {
    override async extendLease(): Promise<boolean> {
      return false;
    }
  }

  const store = new LeaseGoneStore();
  const { logger, lines } = captureLogger();
  let abortedAfterMs = -1;
  let reason: unknown;
  const processor = createProcessor(store, async (_payload, _context, signal) => {
    const startedAt = performance.now();
    await untilAborted(signal);
    abortedAfterMs = performance.now() - startedAt;
    reason = signal.reason;
  }, { leaseDurationSeconds: 3, logger });

  const runId = await store.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await processor.processOnce(new AbortController().signal);
  await processor.drainInFlightRuns(10);

  // First renewal is at ~1s; abort must follow it, not wait for the deadline (~2s).
  assert.ok(abortedAfterMs > 0 && abortedAfterMs < 1600, `abort at ${Math.round(abortedAfterMs)}ms`);
  assert.ok(reason instanceof DurableStackLeaseLostError);
  assert.equal(reason.reason, "lease-lost");
  assert.ok(lines.some((l) => l.level === "error" && l.message.includes("lease lost")));
  // Even though the handler returned normally, a lost lease forfeits the success write.
  assert.ok(lines.some((l) => l.level === "warn" && l.message.includes("discarding success result")));
  assert.equal((await store.getRun(runId))?.status, "leased");
});

test("incident replay: a reclaim while the old attempt still runs gets a new, higher token and the old attempt cannot write", async () => {
  // Worker 1's renewals stall (heavy DB load). Its lease expires and a second
  // process with the SAME worker name reclaims the run. The old attempt ignores
  // its abort signal and finishes later; its result must be rejected.
  class StallForFirstAttemptStore extends InMemoryDurableJobStore {
    public stallToken: string | undefined;
    override extendLease(runId: string, workerName: string, leaseDurationSeconds: number, leaseToken?: string): Promise<boolean> {
      if (leaseToken && leaseToken === this.stallToken) {
        return new Promise<boolean>(() => undefined);
      }
      return super.extendLease(runId, workerName, leaseDurationSeconds, leaseToken);
    }
  }

  const store = new StallForFirstAttemptStore();
  const contexts: JobContext[] = [];
  const sideEffects: Array<{ fencingToken: number; leaseToken: string }> = [];
  let releaseOld: (() => void) | undefined;
  const oldMayFinish = new Promise<void>((resolve) => { releaseOld = resolve; });

  const handler: DurableJobHandler = async (_payload, context) => {
    contexts.push(context);
    if (contexts.length === 1) {
      store.stallToken = context.leaseToken;
      await oldMayFinish; // deliberately ignores the abort signal
    }
    sideEffects.push({ fencingToken: context.fencingToken, leaseToken: context.leaseToken });
  };

  const log1 = captureLogger();
  const log2 = captureLogger();
  const worker1 = createProcessor(store, handler, { leaseDurationSeconds: 1, logger: log1.logger });
  const worker2 = createProcessor(store, handler, { leaseDurationSeconds: 30, logger: log2.logger });

  const runId = await store.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await worker1.processOnce(new AbortController().signal);
  await waitUntil(() => contexts.length === 1, 2000);

  await waitFor(1200); // lease (1s) expires in the store
  const claimed = await worker2.processOnce(new AbortController().signal);
  assert.equal(claimed, 1);
  await worker2.drainInFlightRuns(5);

  releaseOld!();
  await worker1.drainInFlightRuns(5);

  assert.equal(contexts.length, 2);
  const [oldCtx, newCtx] = contexts;
  assert.notEqual(newCtx!.leaseToken, oldCtx!.leaseToken, "reclaim must not reuse the lease token");
  assert.ok(newCtx!.fencingToken > oldCtx!.fencingToken, "reclaim must carry a higher fencing token");
  assert.equal(newCtx!.attempt, oldCtx!.attempt + 1);
  assert.equal(oldCtx!.signal.aborted, true, "old attempt must have been aborted by its local deadline");

  // The reclaiming side logs the takeover at warn.
  assert.ok(log2.lines.some((l) => l.level === "warn" && l.message.includes("reclaimed run with an expired lease")));
  // The old attempt's result was discarded, not recorded.
  assert.ok(log1.lines.some((l) => l.message.includes("discarding success result")));

  const final = await store.getRun(runId);
  assert.equal(final?.status, "succeeded");
  assert.equal(final?.fencingToken, newCtx!.fencingToken);

  // An app fencing its own writes by fencing token keeps only the newest attempt.
  const newest = Math.max(...sideEffects.map((x) => x.fencingToken));
  assert.equal(newest, newCtx!.fencingToken);
});

test("lease timing defaults scale with the lease duration", () => {
  const timing = resolveLeaseTiming({ leaseDurationSeconds: 30 });
  assert.equal(timing.leaseDurationSeconds, 30);
  assert.equal(timing.leaseRenewalIntervalSeconds, 10);
  assert.equal(timing.leaseRenewalTimeoutSeconds, 5);
  assert.equal(timing.leaseSafetyMarginSeconds, 10);

  const defaults = resolveLeaseTiming(undefined);
  assert.equal(defaults.leaseDurationSeconds, 30);

  const short = resolveLeaseTiming({ leaseDurationSeconds: 1 });
  assert.ok(short.leaseRenewalIntervalSeconds < short.leaseDurationSeconds / 2);
});

test("invalid lease timing is rejected at startup", () => {
  assert.throws(() => normalizeOptions({ leaseDurationSeconds: 0 }), /leaseDurationSeconds/);
  assert.throws(() => normalizeOptions({ leaseDurationSeconds: -5 }), /leaseDurationSeconds/);
  assert.throws(() => normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 20 }), /leaseRenewalIntervalSeconds/);
  assert.throws(
    () => normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 5, leaseRenewalTimeoutSeconds: 5 }),
    /leaseRenewalTimeoutSeconds/
  );
  assert.throws(
    () => normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 10, leaseSafetyMarginSeconds: 25 }),
    /leaseSafetyMarginSeconds/
  );
  assert.doesNotThrow(() => normalizeOptions({ leaseDurationSeconds: 60, leaseRenewalIntervalSeconds: 10, leaseRenewalTimeoutSeconds: 3 }));
});

test("safety margin must leave room for one slow renewal (interval + timeout + margin <= lease)", () => {
  // Morgan's example: lease 30, interval 10, timeout 5, margin 19 sums to 34 > 30.
  assert.throws(
    () => normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 10, leaseRenewalTimeoutSeconds: 5, leaseSafetyMarginSeconds: 19 }),
    /must not exceed 'leaseDurationSeconds' \(30\) minus 'leaseSafetyMarginSeconds' \(19\)/
  );
  // Just over the boundary is rejected; exactly on the boundary is accepted (same as .NET/Python).
  assert.throws(
    () => normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 10, leaseRenewalTimeoutSeconds: 5, leaseSafetyMarginSeconds: 15.001 }),
    /no room to retry/
  );
  const boundary = normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 10, leaseRenewalTimeoutSeconds: 5, leaseSafetyMarginSeconds: 15 });
  assert.equal(boundary.leaseSafetyMarginSeconds, 15);
  const ok = normalizeOptions({ leaseDurationSeconds: 30, leaseRenewalIntervalSeconds: 10, leaseRenewalTimeoutSeconds: 5, leaseSafetyMarginSeconds: 14 });
  assert.equal(ok.leaseSafetyMarginSeconds, 14);
  // Defaults satisfy the rule for a range of lease durations, including fractional ones.
  for (const leaseDurationSeconds of [1, 2, 3, 7, 30, 0.5, 45.5]) {
    assert.doesNotThrow(() => normalizeOptions({ leaseDurationSeconds }), `defaults for lease ${leaseDurationSeconds}`);
  }
});

test("completion write carries the claim's lease token and a wrong token is rejected", async () => {
  type Write = { op: "succeed" | "fail"; token: string | undefined };
  class RecordingStore extends InMemoryDurableJobStore {
    public claimedTokens: string[] = [];
    public writes: Write[] = [];
    /** Simulates a regression where the processor passes a different token. */
    public overrideToken: string | undefined;

    override async claimDueRuns(workerName: string, batchSize: number, leaseDurationSeconds: number) {
      const claimed = await super.claimDueRuns(workerName, batchSize, leaseDurationSeconds);
      for (const run of claimed) {
        this.claimedTokens.push(run.leaseToken!);
      }
      return claimed;
    }

    override async markSucceeded(runId: string, workerName: string, leaseToken?: string): Promise<boolean> {
      const token = this.overrideToken ?? leaseToken;
      this.writes.push({ op: "succeed", token });
      return super.markSucceeded(runId, workerName, token);
    }

    override async markFailed(
      runId: string,
      workerName: string,
      errorMessage: string,
      retry: boolean,
      retryAtUtc: string | undefined,
      leaseToken?: string
    ): Promise<boolean> {
      const token = this.overrideToken ?? leaseToken;
      this.writes.push({ op: "fail", token });
      return super.markFailed(runId, workerName, errorMessage, retry, retryAtUtc, token);
    }
  }

  const silent = { warn: () => undefined, error: () => undefined };

  // Success path.
  const ok = new RecordingStore();
  const okProcessor = createProcessor(ok, async () => undefined, { leaseDurationSeconds: 30, logger: silent });
  const okRunId = await ok.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await okProcessor.processOnce(new AbortController().signal);
  await okProcessor.drainInFlightRuns(5);
  assert.equal(ok.claimedTokens.length, 1);
  assert.deepEqual(ok.writes, [{ op: "succeed", token: ok.claimedTokens[0] }]);
  assert.equal((await ok.getRun(okRunId))?.status, "succeeded");

  // Failure path.
  const bad = new RecordingStore();
  const badProcessor = createProcessor(bad, async () => { throw new Error("boom"); }, { leaseDurationSeconds: 30, logger: silent });
  await bad.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await badProcessor.processOnce(new AbortController().signal);
  await badProcessor.drainInFlightRuns(5);
  assert.equal(bad.writes.length, 1);
  assert.equal(bad.writes[0]?.op, "fail");
  assert.equal(bad.writes[0]?.token, bad.claimedTokens[0]);

  // A completion that carries a different token is rejected, and the run is not
  // recorded as succeeded.
  const wrong = new RecordingStore();
  wrong.overrideToken = "not-the-claims-token";
  const wrongProcessor = createProcessor(wrong, async () => undefined, { leaseDurationSeconds: 30, logger: silent });
  const wrongRunId = await wrong.enqueue("job", "job", undefined, new Date().toISOString(), 5);
  await wrongProcessor.processOnce(new AbortController().signal);
  await wrongProcessor.drainInFlightRuns(5);
  assert.deepEqual(wrong.writes, [{ op: "succeed", token: "not-the-claims-token" }]);
  assert.equal((await wrong.getRun(wrongRunId))?.status, "leased");
});
