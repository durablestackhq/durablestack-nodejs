# Changelog

## 2.0.0 - 2026-12-07

### Breaking changes

- Custom `DurableJobStore` implementations must issue a new `leaseToken` and an incremented `fencingToken` on every claim. The processor will not run a claimed run that is missing either value. `markSucceeded`, `markFailed` and `extendLease` take an optional trailing `leaseToken`; when it is supplied, the write is rejected if it does not match.
- Invalid lease timing (for example `leaseDurationSeconds: 0`, or a renewal interval that leaves no room to retry) now throws at startup instead of falling back to the defaults. `leaseRenewalIntervalSeconds` + `leaseRenewalTimeoutSeconds` + `leaseSafetyMarginSeconds` must not exceed `leaseDurationSeconds`, so a single slow renewal still has room to retry before the local deadline.
- If every lease renewal fails, the job is aborted at its local deadline instead of running on without a confirmed lease.
- `JobContext` now requires `leaseToken`, `fencingToken`, `maxAttempts` and `signal`. Code that constructed a context object by hand will not type-check until those fields are added.

### Upgrade

- Start the new version so its migrations run (they run automatically on provider startup) before routing work to it. Do not run 1.x and 2.x workers against the same tables at the same time: 1.x workers do not issue lease tokens.
- Honour the handler `AbortSignal`. Code that ignores `ctx.signal` can keep running and still write to its own external data after the lease is lost; DurableStack can only reject its own completion write. Check the signal and use `fencingToken` and `attempt` (and idempotency keys) so a late write from a previous attempt is rejected.

### Fixed

- **A reclaimed run could run twice with the same ownership.** Lease ownership was checked by worker name only, so when a lease expired while its attempt was still running and the run was reclaimed by a worker with the same name (the same process, or replicas sharing a configured `workerName`), both attempts passed every guard. Each claim now issues a fresh lease token and a strictly higher fencing token, and renewal, success, and failure writes are guarded by the token.
- **MySQL: the final allowed attempt was never run.** MySQL applies single-table `SET` assignments left to right, so in the claim update `attempt` was incremented before the `max_attempts` checks and each check saw the new attempt. A run with `max_attempts = N` was marked failed before claim on attempt N. The increment now comes last in the `SET` list, so the checks use the pre-claim attempt, as on PostgreSQL, SQL Server, SQLite and in-memory.
- **A stalled renewal never stopped the job.** Renewal calls had no timeout and failures were retried only at the next interval, with no local deadline. Renewals now run one at a time with a per-call timeout and jittered backoff, and the job's `AbortSignal` is aborted when a renewal finds the lease gone or when the local, monotonic-clock lease deadline passes without a confirmed renewal — before another worker can reclaim the run.

### Added

- `JobContext.leaseToken`, `JobContext.fencingToken`, `JobContext.maxAttempts`, and `JobContext.signal` (the same signal passed as the handler's third argument).
- `DurableStackLeaseLostError` as the abort reason on lease loss (`reason: "lease-lost" | "deadline-exceeded"`).
- `JobRunRecord.leaseToken`, `fencingToken`, `reclaimedExpiredLease`, `leaseOwnerBeforeClaim`.
- Options `leaseRenewalIntervalSeconds`, `leaseRenewalTimeoutSeconds`, `leaseSafetyMarginSeconds` (validated at startup), and `logger`.
- Warn/error logs for renewal failures and stalls, lease loss, local-deadline aborts, discarded results, and reclaims of expired leases.
- Schema version 2 for every provider: `lease_token` and `fencing_token` columns on the runs table, added idempotently by the existing migration step. Existing rows start at fencing token 0.
