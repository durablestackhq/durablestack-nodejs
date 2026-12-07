# Changelog

## Unreleased

### Fixed

- **A reclaimed run could run twice with the same ownership.** Lease ownership was checked by worker name only, so when a lease expired while its attempt was still running and the run was reclaimed by a worker with the same name (the same process, or replicas sharing a configured `workerName`), both attempts passed every guard. Each claim now issues a fresh lease token and a strictly higher fencing token, and renewal, success, and failure writes are guarded by the token.
- **A stalled renewal never stopped the job.** Renewal calls had no timeout and failures were retried only at the next interval, with no local deadline. Renewals now run one at a time with a per-call timeout and jittered backoff, and the job's `AbortSignal` is aborted when a renewal finds the lease gone or when the local, monotonic-clock lease deadline passes without a confirmed renewal — before another worker can reclaim the run.

### Added

- `JobContext.leaseToken`, `JobContext.fencingToken`, `JobContext.maxAttempts`, and `JobContext.signal` (the same signal passed as the handler's third argument).
- `DurableStackLeaseLostError` as the abort reason on lease loss (`reason: "lease-lost" | "deadline-exceeded"`).
- `JobRunRecord.leaseToken`, `fencingToken`, `reclaimedExpiredLease`, `leaseOwnerBeforeClaim`.
- Options `leaseRenewalIntervalSeconds`, `leaseRenewalTimeoutSeconds`, `leaseSafetyMarginSeconds` (validated at startup), and `logger`.
- Warn/error logs for renewal failures and stalls, lease loss, local-deadline aborts, discarded results, and reclaims of expired leases.
- Schema version 2 for every provider: `lease_token` and `fencing_token` columns on the runs table, added idempotently by the existing migration step. Existing rows start at fencing token 0.

### Changed

- `DurableJobStore.markSucceeded`, `markFailed`, and `extendLease` take an optional trailing `leaseToken`. Custom store implementations should apply it as an extra guard and issue a new `leaseToken` and incremented `fencingToken` in `claimDueRuns`; the processor refuses to run a claimed run that has neither.
- Invalid lease timing (for example `leaseDurationSeconds: 0` or a renewal interval that leaves no room to retry) now throws at startup instead of silently falling back to defaults.
- With every renewal failing, a job is now aborted at its local deadline instead of running on unprotected.

### Upgrading

- Run the new version's migrations (they run automatically on provider startup) before routing work to it, and don't run old and new versions against the same tables at the same time: an older worker doesn't issue lease tokens.
- Handlers should honour `signal` and use `fencingToken` / idempotency keys for external side effects.
