import { performance } from "node:perf_hooks";
import type { DurableStackLogger } from "./types.js";

export type LeaseLossReason = "lease-lost" | "deadline-exceeded";

/**
 * Abort reason used when a running job loses (or can no longer prove it holds) its
 * lease. Handlers can check `signal.reason instanceof DurableStackLeaseLostError`.
 */
export class DurableStackLeaseLostError extends Error {
  public constructor(
    message: string,
    public readonly reason: LeaseLossReason,
    public readonly runId: string,
    public readonly attempt: number,
    public readonly fencingToken: number
  ) {
    super(message);
    this.name = "DurableStackLeaseLostError";
  }
}

export interface LeaseKeeperOptions {
  runId: string;
  jobName: string;
  attempt: number;
  fencingToken: number;
  workerName: string;
  /** Effective lease duration written by the store (whole seconds). */
  leaseDurationMs: number;
  renewalIntervalMs: number;
  renewalTimeoutMs: number;
  safetyMarginMs: number;
  /**
   * Monotonic timestamp (performance.now()) taken before the claim was issued. The
   * store set the lease expiry no earlier than this, so it is a safe lower bound.
   */
  confirmedAtMs: number;
  /** Renews the lease. Resolves true when renewed, false when the lease is gone. */
  renew: () => Promise<boolean>;
  logger: DurableStackLogger;
  /** Called once, when the lease is lost or the local deadline passes. */
  onLost: (error: DurableStackLeaseLostError) => void;
  /** Test hook for the monotonic clock. */
  now?: () => number;
}

const TIMEOUT = Symbol("timeout");

/**
 * Keeps one run's lease alive and stops the attempt as soon as ownership can no
 * longer be proven.
 *
 * - Renewals run one at a time (never overlapping), each with its own timeout.
 * - A failed or timed-out renewal is retried with jittered exponential backoff,
 *   capped well inside the lease window.
 * - A separate local deadline timer, based only on the monotonic clock and the
 *   last *confirmed* renewal, fires before the lease could expire in the store. It
 *   is independent of the renewal call, so a renewal that hangs cannot hold it off.
 */
export class LeaseKeeper {
  private readonly now: () => number;
  private confirmedAtMs: number;
  private deadlineHandle: ReturnType<typeof setTimeout> | undefined;
  private loopHandle: ReturnType<typeof setTimeout> | undefined;
  private stopped = false;
  private lostError: DurableStackLeaseLostError | undefined;
  private consecutiveFailures = 0;

  public constructor(private readonly options: LeaseKeeperOptions) {
    this.now = options.now ?? (() => performance.now());
    this.confirmedAtMs = options.confirmedAtMs;
  }

  public get lost(): DurableStackLeaseLostError | undefined {
    return this.lostError;
  }

  /** Monotonic time after which this worker no longer assumes it holds the lease. */
  public get localDeadlineMs(): number {
    return this.confirmedAtMs + this.options.leaseDurationMs - this.options.safetyMarginMs;
  }

  public start(): void {
    this.armDeadline();
    this.scheduleRenewal(this.options.renewalIntervalMs);
  }

  public stop(): void {
    this.stopped = true;
    if (this.deadlineHandle) {
      clearTimeout(this.deadlineHandle);
      this.deadlineHandle = undefined;
    }
    if (this.loopHandle) {
      clearTimeout(this.loopHandle);
      this.loopHandle = undefined;
    }
  }

  private describe(): string {
    const o = this.options;
    return `RunId=${o.runId} JobName=${o.jobName} Attempt=${o.attempt} FencingToken=${o.fencingToken} Worker=${o.workerName}`;
  }

  private armDeadline(): void {
    if (this.deadlineHandle) {
      clearTimeout(this.deadlineHandle);
    }
    const delay = Math.max(0, this.localDeadlineMs - this.now());
    this.deadlineHandle = setTimeout(() => this.onDeadline(), delay);
  }

  private onDeadline(): void {
    if (this.stopped || this.lostError) {
      return;
    }
    // Re-check against the clock in case a confirmation raced the timer.
    const remaining = this.localDeadlineMs - this.now();
    if (remaining > 0) {
      this.deadlineHandle = setTimeout(() => this.onDeadline(), remaining);
      return;
    }
    const sinceConfirmed = Math.round(this.now() - this.confirmedAtMs);
    this.markLost(new DurableStackLeaseLostError(
      `DurableStack lease deadline passed without a confirmed renewal (${sinceConfirmed}ms since last confirmation); `
      + `aborting the job before another worker can reclaim the run. ${this.describe()}`,
      "deadline-exceeded",
      this.options.runId,
      this.options.attempt,
      this.options.fencingToken
    ));
  }

  private markLost(error: DurableStackLeaseLostError): void {
    if (this.lostError) {
      return;
    }
    this.lostError = error;
    this.options.logger.error(error.message);
    this.stop();
    this.options.onLost(error);
  }

  private scheduleRenewal(delayMs: number): void {
    if (this.stopped) {
      return;
    }
    this.loopHandle = setTimeout(() => {
      void this.renewOnce();
    }, Math.max(0, delayMs));
  }

  private nextRetryDelayMs(): number {
    const base = Math.max(50, this.options.renewalIntervalMs / 4);
    const exp = base * Math.pow(2, Math.max(0, this.consecutiveFailures - 1));
    const capped = Math.min(exp, this.options.renewalIntervalMs);
    // Full jitter between 50% and 100% of the capped delay.
    return capped * (0.5 + Math.random() * 0.5);
  }

  private async renewOnce(): Promise<void> {
    if (this.stopped) {
      return;
    }
    const sentAt = this.now();
    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    let outcome: boolean | typeof TIMEOUT;
    try {
      const timeout = new Promise<typeof TIMEOUT>((resolve) => {
        timeoutHandle = setTimeout(() => resolve(TIMEOUT), this.options.renewalTimeoutMs);
      });
      // The renewal promise itself can't be cancelled; if it hangs we stop waiting
      // for it and its eventual result is ignored.
      const renewal = this.options.renew();
      renewal.catch(() => undefined);
      outcome = await Promise.race([renewal, timeout]);
    } catch (error) {
      if (timeoutHandle) {
        clearTimeout(timeoutHandle);
      }
      if (this.stopped) {
        return;
      }
      this.consecutiveFailures += 1;
      const retryIn = this.nextRetryDelayMs();
      const message = error instanceof Error ? error.message : String(error);
      this.options.logger.warn(
        `DurableStack lease renewal failed (failure ${this.consecutiveFailures}); retrying in ${Math.round(retryIn)}ms. `
        + `Local deadline in ${Math.round(this.localDeadlineMs - this.now())}ms. ${this.describe()}. ${message}`
      );
      this.scheduleRenewal(retryIn);
      return;
    }
    if (timeoutHandle) {
      clearTimeout(timeoutHandle);
    }
    if (this.stopped) {
      return;
    }

    if (outcome === TIMEOUT) {
      this.consecutiveFailures += 1;
      const retryIn = this.nextRetryDelayMs();
      this.options.logger.warn(
        `DurableStack lease renewal timed out after ${this.options.renewalTimeoutMs}ms (stalled; failure ${this.consecutiveFailures}); `
        + `retrying in ${Math.round(retryIn)}ms. Local deadline in ${Math.round(this.localDeadlineMs - this.now())}ms. ${this.describe()}`
      );
      this.scheduleRenewal(retryIn);
      return;
    }

    if (outcome === false) {
      this.markLost(new DurableStackLeaseLostError(
        `DurableStack lease lost: the store refused the renewal (another worker holds the lease, or the run was cancelled). `
        + `Aborting the job. ${this.describe()}`,
        "lease-lost",
        this.options.runId,
        this.options.attempt,
        this.options.fencingToken
      ));
      return;
    }

    if (this.consecutiveFailures > 0) {
      this.options.logger.warn(
        `DurableStack lease renewal recovered after ${this.consecutiveFailures} failed attempt(s). ${this.describe()}`
      );
    }
    this.consecutiveFailures = 0;
    // The store extended the lease relative to its own clock at some point after we
    // sent the request, so the send time is a safe lower bound for the new expiry.
    this.confirmedAtMs = Math.max(this.confirmedAtMs, sentAt);
    this.armDeadline();
    this.scheduleRenewal(this.options.renewalIntervalMs);
  }
}
