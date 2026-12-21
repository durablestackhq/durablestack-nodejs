# DurableStack (Node.js)

**Scheduled and background jobs for Node.js that behave the same on one process or many, using the database you already have.**

DurableStack stores jobs and recurring schedules in PostgreSQL, MySQL, SQL Server, or SQLite. Workers claim due runs under a lease, and every claim carries a lease token and a fencing token, so a stalled or reclaimed attempt cannot complete a run that another worker has taken over. See [lease fencing](https://docs.durablestack.com/docs/v2/core-concepts/lease-fencing). No Redis or broker required.

[![npm](https://img.shields.io/npm/v/durablestack)](https://www.npmjs.com/package/durablestack)
[![npm downloads](https://img.shields.io/npm/dm/durablestack)](https://www.npmjs.com/package/durablestack)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[Website](https://durablestack.com) · [Documentation](https://docs.durablestack.com/docs/v2/nodejs) · [Quick start](https://docs.durablestack.com/docs/v2/start-here/quick-start) · [Compare with BullMQ, pg-boss, Agenda and Bree](https://durablestack.com/alternatives)

## Why DurableStack?

- **Database-native execution** — Use PostgreSQL, MySQL, SQL Server, or SQLite as the coordination layer.
- **Distributed-safe by default** — Lease-based claiming with per-claim fencing tokens, renewals with a local deadline, and safe reclaim on failure.
- **Production observability** — OpenTelemetry-style event sinks plus optional hosted observability integration.
- **Cross-runtime direction** — Node.js runtime aligned to the same external contract semantics as the .NET runtime.

## Quick Start

```bash
npm install durablestack
```

Point DurableStack at your database. The provider factory creates the store, applies migrations, and returns a runtime:

```ts
import { createDurableStackPostgres } from "durablestack";

const { runtime, closeStore } = await createDurableStackPostgres(
  { connectionString: process.env.DATABASE_URL! },
  { workerName: "node-worker-1", pollIntervalSeconds: 1 }
);

runtime.registerJob("send-email", async (payload) => {
  console.log("Running send-email", payload);
});

runtime.registerRecurring("nightly-report", "0 2 * * *", "America/New_York", async () => {
  console.log("Running nightly report");
});

await runtime.start();

const runId = await runtime.enqueue("send-email", { userId: 123 });
console.log({ runId });

// On shutdown: stop() drains in-flight jobs before returning.
process.on("SIGTERM", async () => {
  await runtime.stop();
  await closeStore();
});
```

Every provider follows the same shape — swap the factory and its connection options:

```ts
import {
  createDurableStackPostgres,
  createDurableStackMySql,
  createDurableStackSqlServer,
  createDurableStackSqlite
} from "durablestack";

await createDurableStackMySql({ connectionString: process.env.MYSQL_URL! });
await createDurableStackSqlServer({ connectionString: process.env.MSSQL_URL! });
await createDurableStackSqlite({ databasePath: "./data/jobs.db" });
```

For tests and local experiments, `createDurableStack()` returns an in-memory runtime with no database and no migrations. It is not durable across restarts — use a database provider for anything real.

```ts
import { createDurableStack } from "durablestack";

const runtime = createDurableStack({ workerName: "test-worker" });
```

## When DurableStack is not the right choice

- Redis is already standard in your stack and you need BullMQ's priorities, rate limiting, flows, or very high throughput.
- You write Node.js on PostgreSQL only and want pg-boss's depth: priorities, dead letter queues, transactional sends, job dependencies.
- MongoDB is your primary datastore and Agenda already covers your scheduling needs.
- A single process with light scheduling needs is enough, and Bree's simplicity is the better fit.

The [comparison pages](https://durablestack.com/alternatives) cover these tradeoffs in detail, including when to stay put.

## Requirements

- **Node.js 20 or later** for the PostgreSQL, MySQL, SQL Server, and in-memory providers.
- **Node.js 22.5 or later** for the SQLite provider, which is built on the built-in `node:sqlite` module. Node still marks `node:sqlite` as experimental and prints a warning on load; it may change in future Node releases. The module is imported lazily, so other providers are unaffected on older runtimes.

## Key Features

- Durable one-off, delayed, and recurring (cron) jobs with timezone support.
- Retry policies, terminal failure handling, and distributed worker coordination.
- Multi-provider support (PostgreSQL, MySQL, SQL Server, SQLite, InMemory).
- Runtime command control receipt lifecycle for schedule operations.
- Hosted observability/eventing integration plus custom sink support.
- Job autodiscovery (opt-in) with strict or best-effort startup modes.

## Leases, Fencing Tokens, and Lease Loss

Every worker competes for due runs on each poll; a claimed run is held under a time-limited lease that the worker renews while the job runs. If a worker stops renewing (crash, pause, a stalled database call), the lease expires and any worker may reclaim the run as the next attempt.

**Each claim is fenced.** Every claim — including a reclaim of an expired lease — issues a brand-new `leaseToken` and a strictly higher `fencingToken` for the run. Renewal, success, and failure writes are guarded by the token, so an earlier attempt that is still running can never renew, complete, or fail the run once it has been reclaimed. Both values are on the job context:

```ts
runtime.registerJob("migrate-tickets", async (payload, ctx, signal) => {
  // ctx.runId, ctx.attempt, ctx.leaseToken, ctx.fencingToken, ctx.signal (=== signal)
  for (const batch of batches(payload)) {
    signal.throwIfAborted(); // stop promptly when the lease is lost
    await createTicketsIdempotently(batch, {
      // e.g. an idempotency key per item, plus "only write if my fencing token is the newest"
      idempotencyKey: `${ctx.runId}:${batch.id}`,
      fencingToken: ctx.fencingToken
    });
  }
});
```

Use `fencingToken` (and `attempt`) to fence your own side effects: store the highest token you have seen for a run (or resource) and reject writes carrying a lower one. Combine it with idempotency keys for external APIs that can't check tokens.

**Job code that ignores the cancellation signal can keep running after the lease is lost.** `AbortSignal` is cooperative: DurableStack aborts `ctx.signal` (the same object passed as the handler's third argument) as soon as it can no longer prove it holds the lease, but it cannot stop a handler that never checks the signal. DurableStack's own completion write is then rejected by the lease token, but the job can still write to its own external data (APIs, databases, files) and cause duplicates. Honour the signal (`signal.throwIfAborted()`, or check `signal.aborted` / `ctx.signal`) at every point where work can be abandoned, and make every external write idempotent using `fencingToken` and `attempt`.

**Lease loss stops the attempt.** The job's `AbortSignal` is aborted, with a `DurableStackLeaseLostError` as `signal.reason`, when:

- a renewal finds the lease gone (`reason: "lease-lost"`), or
- the worker hasn't confirmed a renewal before its own local deadline — last confirmed renewal + `leaseDurationSeconds` − `leaseSafetyMarginSeconds`, measured on a monotonic clock (`reason: "deadline-exceeded"`). This fires before any other worker can reclaim the run, and it does not depend on the renewal call returning: each renewal has its own timeout.

Renewals are sequential, time out after `leaseRenewalTimeoutSeconds`, and are retried with jittered exponential backoff inside the lease window. A result produced after the lease is lost is discarded and logged.

| Option | Default | Notes |
| --- | --- | --- |
| `leaseDurationSeconds` | `30` | Whole seconds, minimum 1. |
| `leaseRenewalIntervalSeconds` | lease / 3 | Must be < lease / 2. |
| `leaseRenewalTimeoutSeconds` | interval / 2 | Must be < interval. |
| `leaseSafetyMarginSeconds` | max(interval, lease / 4) | Must be ≥ timeout. Interval + timeout + margin must be ≤ lease, so one slow renewal still has room to retry before the local deadline. |
| `logger` | `console` | `{ warn, error, info?, debug? }`. |

Invalid combinations throw at startup. Renewal failures and stalls are logged at `warn`; lease loss and local-deadline aborts at `error`; a reclaim of an expired lease is logged at `warn` by the worker that takes it over (attempt N−1 → N). Pass your application's logger so these reach your logs.

## Sharing a Database with the .NET Runtime

DurableStack for Node.js and DurableStack for .NET can share the same database **instance**, but not the same tables. Jobs are defined in your application code, so a run enqueued by one runtime can never be executed by the other — each runtime therefore owns its own schema, and the schemas are intentionally not interchangeable.

If you run both runtimes against one database, give each its own tables with `databaseTablePrefix` (for example `node_` and `dotnet_`). The Node.js runtime verifies its schema at startup: if the tables at the configured prefix exist but were created by something else (such as the .NET runtime), startup fails with a clear error instead of failing later mid-operation.

## Runtime Command Control

When hosted eventing/runtime-control credentials are configured, runtimes can sync and process runtime-control commands.

- Run schedule now
- Pause/resume schedule
- Update cron and time zone

## Hosted Eventing Security

When `eventing.tenantId`/`eventing.clientSecret` are configured, DurableStack posts telemetry and syncs runtime-control commands to `eventing.ingestionApiBaseUrl`. Two defaults protect that traffic:

- **Error messages and stack traces are redacted by default.** Job failure events omit `errorMessage`/`errorDetail` unless `eventing.includeErrorDetail` is set to `true`, since exception text routinely contains connection strings, file paths, SQL fragments, or business data. The exception type name (e.g. `Error`, `TypeError`) is always included. This only affects events published to sinks — the run's own error message is still recorded in your database via `getRun`/`getRunsByStatus`, unredacted, since it never leaves your infrastructure. When enabled, detail is truncated to `eventing.maxErrorDetailLength` (default 4096 characters).
- **`ingestionApiBaseUrl` must use HTTPS.** Both the ingestion and runtime-control requests carry your tenant credentials as headers, so a plain `http://` base URL is rejected at startup unless it points at a loopback address (`localhost`, `127.0.0.0/8`, or `::1`) for local development against a test endpoint.

## Getting Started

- [Documentation](https://docs.durablestack.com/docs/v2/nodejs)
- [Hosted dashboard](https://app.durablestack.com) (optional)
- Architecture notes: `ARCHITECTURE.md`
- Contract definitions: `CONTRACTS.md`
- Contributing guide: `CONTRIBUTING.md`
- Security policy: `SECURITY.md`

## Status

DurableStack for Node.js is stable at 2.0.x and published on [npm](https://www.npmjs.com/package/durablestack).

---

**License**: MIT
**Contributing**: See `CONTRIBUTING.md`
