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

/**
 * A claim is refused only once the run has already used all of its attempts. With
 * maxAttempts = 2 the run must be claimed for attempt 1 and attempt 2, and only the
 * third claim (attempt 2 already used) marks it failed before claim. Guards against
 * the MySQL left-to-right SET evaluation bug, where `attempt` was incremented before
 * the max_attempts checks and the final attempt was never run.
 */
export async function assertFinalAttemptIsClaimed(store: DurableJobStore): Promise<void> {
  const runId = await store.enqueue("job-final", "job-final", undefined, new Date().toISOString(), 2);

  const first = await store.claimDueRuns("worker-a", 1, 30);
  assert.equal(first.length, 1, "attempt 1 must be claimed");
  assert.equal(first[0]?.attempt, 1);
  assert.equal(
    await store.markFailed(runId, "worker-a", "transient", true, new Date(Date.now() - 1000).toISOString(), first[0]?.leaseToken),
    true
  );

  const second = await store.claimDueRuns("worker-a", 1, 30);
  assert.equal(second.length, 1, "the final allowed attempt (2 of 2) must be claimed, not failed before claim");
  assert.equal(second[0]?.id, runId);
  assert.equal(second[0]?.attempt, 2);
  assert.equal(second[0]?.status, "leased");
  assert.equal(
    await store.markFailed(runId, "worker-a", "transient", true, new Date(Date.now() - 1000).toISOString(), second[0]?.leaseToken),
    true
  );

  const third = await store.claimDueRuns("worker-a", 1, 30);
  assert.equal(third.length, 0, "a run that used all attempts must not be claimed again");
  const final = await store.getRun(runId);
  assert.equal(final?.status, "failed");
  // Providers differ on whether this refused claim is counted (the SQL stores record
  // attempt 3, the in-memory store leaves attempt 2); either way the run is terminal.
  assert.ok((final?.attempt ?? 0) >= 2);
}
