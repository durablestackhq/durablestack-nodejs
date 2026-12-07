import assert from "node:assert/strict";
import type { DurableJobStore } from "../src/types.js";

/**
 * Shared store contract for lease fencing: a reclaim of an expired lease — even by
 * the same worker name — must issue a new lease token and a strictly higher fencing
 * token, and every guarded write with the old token must be rejected.
 */
export async function assertReclaimIssuesNewFencingToken(store: DurableJobStore): Promise<void> {
  const runId = await store.enqueue("job-fence", "job-fence", undefined, new Date().toISOString(), 5);
  const first = await store.claimDueRuns("worker-a", 1, 1);
  assert.equal(first.length, 1);
  const firstToken = first[0]?.leaseToken;
  const firstFence = first[0]?.fencingToken;
  assert.ok(firstToken, "claim must issue a lease token");
  assert.equal(typeof firstFence, "number");
  assert.equal(first[0]?.reclaimedExpiredLease, false);

  await new Promise((resolve) => setTimeout(resolve, 1200));

  // Same worker name on purpose: that is exactly the case an owner-only guard misses.
  const second = await store.claimDueRuns("worker-a", 1, 30);
  assert.equal(second.length, 1);
  assert.equal(second[0]?.id, runId);
  assert.equal(second[0]?.attempt, 2);
  assert.equal(second[0]?.reclaimedExpiredLease, true);
  assert.equal(second[0]?.leaseOwnerBeforeClaim, "worker-a");
  const secondToken = second[0]?.leaseToken;
  const secondFence = second[0]?.fencingToken;
  assert.ok(secondToken);
  assert.notEqual(secondToken, firstToken, "a reclaim must never reuse the previous lease token");
  assert.ok((secondFence ?? 0) > (firstFence ?? 0), "fencing token must increase on every claim");

  assert.equal(await store.extendLease(runId, "worker-a", 30, firstToken), false, "stale token must not renew");
  assert.equal(await store.markFailed(runId, "worker-a", "stale", true, new Date().toISOString(), firstToken), false);
  assert.equal(await store.markSucceeded(runId, "worker-a", firstToken), false, "stale token must not complete");

  assert.equal(await store.extendLease(runId, "worker-a", 30, secondToken), true);
  assert.equal(await store.markSucceeded(runId, "worker-a", secondToken), true);
  const final = await store.getRun(runId);
  assert.equal(final?.status, "succeeded");
  assert.equal(final?.fencingToken, secondFence);
}
