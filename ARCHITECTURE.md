# DurableStack Node.js Architecture

## Goals

- Match DurableStack runtime semantics used by .NET for run lifecycle, leasing, retries, recurring jobs, and retention.
- Keep external contract compatibility for telemetry and runtime-control payloads.
- Start with an explicit-registration, in-memory-first foundation.

## Phase 0 Delivered Here

- Canonical status/event/command constants.
- Core runtime/store interfaces.
- Option model and normalization.
- External payload validators for telemetry and runtime-control contract shapes.

## Phase 1 Delivered Here

- In-memory store implementing run lifecycle, recurring schedule materialization, lease fencing, and retention pruning.
- Runtime processor loop that claims due runs, executes handlers, applies retry behavior, and emits events.
- Runtime host with `start`/`stop` and API surfaces for client/admin/query.

## Phase 2 Delivered Here

- PostgreSQL provider structure and contracts:
  - table naming resolver with prefix handling,
  - baseline migration for jobs/runs/migrations/runtime-command receipts,
  - Postgres `DurableJobStore` implementation covering run, recurring, retention, and runtime-command receipt APIs.
- Postgres-focused validation:
  - integration tests for migration + enqueue/claim/succeed flow,
  - contract tests for lease fencing, lease reclaim, recurring slot race single-winner behavior, and runtime-command lease contention.
- CI coverage:
  - dedicated Postgres-enabled CI job executes Postgres tests with a service container.

## Phase 3 Delivered Here

- Hosted observability/runtime-control foundation:
  - ingestion event sink queue + sync service,
  - runtime-control sync service and command processor,
  - runtime lifecycle auto-wiring for hosted sync services.
- Transport hardening semantics:
  - bounded retries for transient HTTP failures,
  - no-retry behavior for unauthorized responses.
- Coverage:
  - observability/runtime-control tests for payload shape, command flow, retry behavior, and receipt lifecycle progression.

## Phase 4 Delivered Here

- Opt-in autodiscovery for job registration:
  - runtime options for include/exclude globs, fail mode, module cap, base dir, and export name,
  - deterministic module discovery and strict export validation,
  - startup integration before recurring initialization and worker loop start.
- Safety and behavior:
  - duplicate-name fail-fast behavior,
  - strict fail-on-error and best-effort continue-on-error loading modes,
  - recurring autodiscovery behavior covered by runtime tests.

## Phase 5 Delivered Here

- Provider parity implementation across SQL backends:
  - MySQL options/table naming/migrator/runtime/store implementation,
  - SQL Server options/table naming/migrator/runtime/store implementation,
  - SQLite options/table naming/migrator/runtime/store implementation.
- Provider validation coverage:
  - env-gated contract/scaffold/integration tests across providers,
  - recurring race and runtime-command lease contention checks,
  - migration safety/idempotence checks.
- CI coverage:
  - dedicated provider jobs for Postgres, MySQL, SQL Server, and SQLite with failure artifact/log diagnostics.

## Design Notes

- Job registration is explicit (`registerJob`) for initial implementation.
- Recurring schedules use IANA time zones and 5-field or 6-field cron expressions.
- Every claim issues a new lease token and a higher per-run fencing token; renewal and completion writes are guarded by the token, so a stale attempt (even one with the same worker name) cannot overwrite state. A running attempt is aborted on lease loss or when its local, monotonic-clock lease deadline passes without a confirmed renewal.
- Retention only prunes terminal runs (`succeeded`, `failed`).
- Database schemas are runtime-specific by design. Jobs are defined in application code, so a run enqueued by one runtime can never be executed by another — the Node.js and .NET runtimes therefore each own their own schema and there is deliberately no cross-runtime table compatibility. Both runtimes may share a database *instance*, but each must have its own tables (use `databaseTablePrefix` to separate them). Because `create table if not exists` migrations pass silently over tables created by something else, every migrator runs schema verification probes after migrating and fails startup with an explicit error if the tables at the configured prefix do not match this runtime's schema (see `src/schema-verification.ts`).

## Deferred From Initial Build

- Framework adapters and convenience bundle package.
