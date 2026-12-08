import type {
  DurableStackAutodiscoveryOptions,
  DurableStackEventingOptions,
  DurableStackOptions,
  NormalizedDurableStackOptions
} from "./types.js";
import { ensureNonNegative, ensurePositive, normalizePrefix } from "./utils.js";

const DEFAULT_AUTODISCOVERY: Required<Omit<DurableStackAutodiscoveryOptions, "baseDir">> = {
  enabled: false,
  includeGlobs: [],
  excludeGlobs: ["**/node_modules/**", "**/dist/**", "**/*.d.ts"],
  failOnError: true,
  maxModules: 500,
  exportName: "durableStackJobs"
};

const DEFAULT_EVENTING: Required<DurableStackEventingOptions> = {
  tenantId: "",
  clientSecret: "",
  serviceName: "",
  ingestionApiBaseUrl: "https://api.durablestack.com",
  ingestionPath: "/v1/events/batch",
  ingestionMaxBatchSize: 100,
  ingestionMaxRequestBodyBytes: 1_000_000,
  ingestionMaxRetryAttempts: 5,
  ingestionFlushIntervalSeconds: 5,
  ingestionSyncJitterEnabled: true,
  ingestionSyncJitterRatio: 0.2,
  includeErrorDetail: false,
  maxErrorDetailLength: 4096,
  runtimeControlEnabled: true,
  runtimeControlSyncPath: "/v1/runtime/control/sync",
  runtimeControlSyncIntervalSeconds: 5,
  runtimeControlSyncJitterEnabled: true,
  runtimeControlSyncJitterRatio: 0.2,
  runtimeControlMaxReceiptUpload: 200,
  runtimeControlCommandLeaseDurationSeconds: 30
};

export function createDefaultWorkerName(): string {
  const host = process.env.HOSTNAME ?? "node-worker";
  return `${host}-${process.pid}`;
}

// Tolerance so defaults computed as fractions (lease / 3 + lease / 6 + lease / 3) are
// not rejected by floating-point rounding.
const EPSILON_SECONDS = 1e-9;

export interface LeaseTimingOptions {
  leaseDurationSeconds: number;
  leaseRenewalIntervalSeconds: number;
  leaseRenewalTimeoutSeconds: number;
  leaseSafetyMarginSeconds: number;
}

function optionalFinite(name: string, value: number | undefined): number | undefined {
  if (value === undefined || value === null) {
    return undefined;
  }
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new Error(`DurableStack option '${name}' must be a positive, finite number of seconds (got ${String(value)}).`);
  }
  return value;
}

/**
 * Resolves the lease timing defaults and validates them. Throws on a configuration
 * that cannot keep a lease alive safely, rather than silently running a job that
 * could overlap with a reclaim.
 *
 * The store writes leases in whole seconds (minimum 1), so the effective lease
 * duration used for local deadlines is the same floored value.
 */
export function resolveLeaseTiming(input: DurableStackOptions | undefined): LeaseTimingOptions {
  const rawLease = optionalFinite("leaseDurationSeconds", input?.leaseDurationSeconds) ?? 30;
  const leaseDurationSeconds = Math.max(1, Math.floor(rawLease));
  const leaseRenewalIntervalSeconds = optionalFinite("leaseRenewalIntervalSeconds", input?.leaseRenewalIntervalSeconds)
    ?? leaseDurationSeconds / 3;
  const leaseRenewalTimeoutSeconds = optionalFinite("leaseRenewalTimeoutSeconds", input?.leaseRenewalTimeoutSeconds)
    ?? leaseRenewalIntervalSeconds / 2;
  const leaseSafetyMarginSeconds = optionalFinite("leaseSafetyMarginSeconds", input?.leaseSafetyMarginSeconds)
    ?? Math.max(leaseRenewalIntervalSeconds, leaseDurationSeconds / 4);

  if (leaseRenewalIntervalSeconds >= leaseDurationSeconds / 2) {
    throw new Error(
      `DurableStack option 'leaseRenewalIntervalSeconds' (${leaseRenewalIntervalSeconds}) must be less than half of `
      + `'leaseDurationSeconds' (${leaseDurationSeconds}) so a failed renewal can be retried before the lease expires.`
    );
  }
  if (leaseRenewalTimeoutSeconds >= leaseRenewalIntervalSeconds) {
    throw new Error(
      `DurableStack option 'leaseRenewalTimeoutSeconds' (${leaseRenewalTimeoutSeconds}) must be less than `
      + `'leaseRenewalIntervalSeconds' (${leaseRenewalIntervalSeconds}).`
    );
  }
  // Same rule as the .NET and Python runtimes: interval + timeout + margin <= lease,
  // so one slow but successful renewal that takes its full timeout cannot reach the
  // local deadline with no room to retry.
  if (leaseRenewalIntervalSeconds + leaseRenewalTimeoutSeconds + leaseSafetyMarginSeconds > leaseDurationSeconds + EPSILON_SECONDS) {
    throw new Error(
      `DurableStack options 'leaseRenewalIntervalSeconds' (${leaseRenewalIntervalSeconds}) plus `
      + `'leaseRenewalTimeoutSeconds' (${leaseRenewalTimeoutSeconds}) must not exceed 'leaseDurationSeconds' `
      + `(${leaseDurationSeconds}) minus 'leaseSafetyMarginSeconds' (${leaseSafetyMarginSeconds}); otherwise a single slow `
      + "renewal could outlive the local lease deadline with no room to retry."
    );
  }
  if (leaseSafetyMarginSeconds < leaseRenewalTimeoutSeconds) {
    throw new Error(
      `DurableStack option 'leaseSafetyMarginSeconds' (${leaseSafetyMarginSeconds}) must be at least `
      + `'leaseRenewalTimeoutSeconds' (${leaseRenewalTimeoutSeconds}).`
    );
  }

  return { leaseDurationSeconds, leaseRenewalIntervalSeconds, leaseRenewalTimeoutSeconds, leaseSafetyMarginSeconds };
}

export function normalizeOptions(input: DurableStackOptions | undefined): NormalizedDurableStackOptions {
  const eventing: Required<DurableStackEventingOptions> = {
    ...DEFAULT_EVENTING,
    ...(input?.eventing ?? {})
  };

  // Job files live in the consuming application, not in this package, so autodiscovery
  // must default to the process's working directory. (A previous version derived this
  // from `import.meta.url` and, once installed as a dependency, resolved one directory
  // too high — into `node_modules` itself — which `walkFiles` would then scan in full.)
  const defaultBaseDir = process.cwd();
  const autodiscoveryInput = input?.autodiscovery;
  const autodiscovery = {
    ...DEFAULT_AUTODISCOVERY,
    ...(autodiscoveryInput ?? {}),
    includeGlobs: (autodiscoveryInput?.includeGlobs ?? []).map((x) => x.trim()).filter((x) => x.length > 0),
    excludeGlobs: (autodiscoveryInput?.excludeGlobs ?? DEFAULT_AUTODISCOVERY.excludeGlobs).map((x) => x.trim()).filter((x) => x.length > 0),
    maxModules: Math.max(1, Math.floor(ensurePositive(autodiscoveryInput?.maxModules, DEFAULT_AUTODISCOVERY.maxModules))),
    exportName: (autodiscoveryInput?.exportName?.trim() || DEFAULT_AUTODISCOVERY.exportName),
    baseDir: (autodiscoveryInput?.baseDir?.trim() || defaultBaseDir)
  };

  return {
    workerName: (input?.workerName?.trim() || createDefaultWorkerName()),
    databaseTablePrefix: normalizePrefix(input?.databaseTablePrefix),
    pollIntervalSeconds: ensurePositive(input?.pollIntervalSeconds, 5),
    pollJitterEnabled: input?.pollJitterEnabled ?? true,
    pollJitterRatio: typeof input?.pollJitterRatio === "number" ? input.pollJitterRatio : 0.2,
    claimBatchSize: Math.max(1, Math.floor(ensurePositive(input?.claimBatchSize, 5))),
    maxConcurrentRuns: Math.max(1, Math.floor(ensurePositive(input?.maxConcurrentRuns, 5))),
    ...resolveLeaseTiming(input),
    logger: input?.logger ?? console,
    // Zero is a meaningful, legitimate value here ("don't wait for in-flight runs to
    // drain at all") and must not be coerced to the default; only a negative or
    // non-finite value falls back, matching the .NET runtime's ShutdownDrainTimeoutSeconds
    // setter.
    shutdownDrainTimeoutSeconds: ensureNonNegative(input?.shutdownDrainTimeoutSeconds, 10),
    retryDelaySeconds: ensurePositive(input?.retryDelaySeconds, 5),
    retryMaxDelaySeconds: ensurePositive(input?.retryMaxDelaySeconds, 3600),
    retryJitterEnabled: input?.retryJitterEnabled ?? false,
    retryJitterRatio: typeof input?.retryJitterRatio === "number" ? input.retryJitterRatio : 0.2,
    recurring: {
      catchUpPolicy: input?.recurring?.catchUpPolicy ?? "SkipMissed",
      registrationSync: {
        existingJobBehavior: input?.recurring?.registrationSync?.existingJobBehavior ?? "KeepDatabase",
        orphanedJobBehavior: input?.recurring?.registrationSync?.orphanedJobBehavior ?? "Disable"
      }
    },
    retention: {
      enabled: input?.retention?.enabled ?? true,
      runRetentionSeconds: input?.retention?.runRetentionSeconds,
      sweepIntervalSeconds: ensurePositive(input?.retention?.sweepIntervalSeconds, 300),
      deleteBatchSize: Math.max(1, Math.floor(ensurePositive(input?.retention?.deleteBatchSize, 1000)))
    },
    eventing,
    autodiscovery
  };
}

export function getEffectiveRunRetentionSeconds(options: NormalizedDurableStackOptions): number {
  const configured = options.retention.runRetentionSeconds;
  // A zero or negative value is treated as "unset" and falls back to the default,
  // matching the .NET runtime's DurableStackRetentionOptions.GetEffectiveRunRetention.
  // Passing it straight through would make the prune sweep's cutoff timestamp equal to
  // or later than "now", deleting every currently completed run on the next sweep.
  return typeof configured === "number" && configured > 0 ? configured : 86_400;
}
