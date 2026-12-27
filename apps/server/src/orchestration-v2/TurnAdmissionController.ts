import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { getSqliteHealthSnapshot } from "@t3tools/shared/nodeSqliteClient";

const ADJUST_INTERVAL_MS = 10_000;

const positive = (value: string | undefined, fallback: number): number => {
  const parsed = Number(value);
  return value !== undefined && Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
};

// The desktop app forwards only a fixed list of environment names, so these defaults are what runs.
// With 12 turns / 6 delegated, a 16-core, 64 GB host queued up to 26 starts for up to 13 minutes at
// load 6-8 (2026-12-27). Host load and free memory holds still apply above these counts.
const DEFAULT_MAX_CONCURRENT_TURNS = 32;
const DEFAULT_MAX_ACTIVE_DELEGATED_RUNS = 16;
const DEFAULT_DELEGATED_MAX_WAIT_MS = 60_000;

const turnCapMaxWaitMs = (env: NodeJS.ProcessEnv) =>
  positive(env.T3_ADMISSION_MAX_WAIT_MS, DEFAULT_DELEGATED_MAX_WAIT_MS);

/**
 * Cap on delegated runs that execute at the same time. Set the max to 0 to turn it off.
 * Turns the user starts are never counted or held.
 */
export const delegatedRunCap = (env: NodeJS.ProcessEnv) => {
  if (env.T3_ADMISSION_CONTROL_ENABLED === "0") return undefined;
  const configured = env.T3_ADMISSION_MAX_ACTIVE_DELEGATED_RUNS;
  if (configured?.trim() === "0") return undefined;
  const max = Math.max(1, Math.floor(positive(configured, DEFAULT_MAX_ACTIVE_DELEGATED_RUNS)));
  return {
    max,
    // A parent can wait for its child, so a full cap must still let one start through.
    maxWaitMs: turnCapMaxWaitMs(env),
  };
};

const finite = (value: string | undefined, fallback: number): number => {
  const parsed = value?.trim() ? Number(value) : Number.NaN;
  return Number.isFinite(parsed) ? parsed : fallback;
};

export const outboxAdmissionConfig = (env: NodeJS.ProcessEnv) => {
  const maxConcurrentTurns = finite(env.T3_OUTBOX_MAX_CONCURRENT_TURNS, DEFAULT_MAX_CONCURRENT_TURNS);
  return {
    load1Threshold: finite(env.T3_OUTBOX_LOAD1_DEFER, 20),
    maxConcurrentTurns:
      maxConcurrentTurns > 0
        ? Math.min(Number.MAX_SAFE_INTEGER, Math.max(1, Math.floor(maxConcurrentTurns)))
        : 0,
    maxWaitMs: turnCapMaxWaitMs(env),
    // macOS free pages exclude reclaimable memory. Reserve this floor for very low free memory.
    minFreeMemMb: finite(env.T3_OUTBOX_MIN_FREE_MEM_MB, 32),
    retryMs: Math.min(
      60_000,
      Math.max(1, Math.floor(positive(env.T3_OUTBOX_LOAD1_RETRY_MS, 5_000))),
    ),
  };
};

// This builds a reusable stateful controller; it is not an Effect operation itself.
// oxlint-disable-next-line effecttsgo/effect-fn-opportunity -- the returned effect shares one token bucket
export const makeTurnAdmissionController = (env: NodeJS.ProcessEnv) => {
  if (env.T3_ADMISSION_CONTROL_ENABLED === "0") return Effect.void;

  const maxRate = positive(env.T3_ADMISSION_PACE_PER_SEC, 2);
  const minRate = Math.min(maxRate, positive(env.T3_ADMISSION_MIN_PACE_PER_SEC, 0.25));
  const burst = Math.max(1, Math.floor(positive(env.T3_ADMISSION_BURST, 4)));
  const maxDelay = Math.min(30_000, positive(env.T3_ADMISSION_MAX_DELAY_MS, 5_000));
  const enforce = env.T3_ADMISSION_CONTROL_MODE === "enforce";
  let rate = maxRate;
  let tokens = burst;
  let lastRefill: number | undefined;
  let lastAdjustment: number | undefined;

  return Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const decision = yield* Effect.sync(() => {
      const health = getSqliteHealthSnapshot();
      const walBytes = health?.walBytes ?? 0;
      const uncheckpointedFrames = health?.uncheckpointedFrames ?? 0;
      const writerUtilization = health?.writerUtilization ?? 0;
      const elapsed = Math.max(0, now - (lastRefill ?? now));
      tokens = Math.min(burst, tokens + (elapsed * rate) / 1_000);
      lastRefill = now;
      if (
        lastAdjustment === undefined ||
        now - lastAdjustment >= ADJUST_INTERVAL_MS ||
        now < lastAdjustment
      ) {
        if (uncheckpointedFrames >= 16_000 || writerUtilization >= 0.7)
          rate = Math.max(minRate, rate / 2);
        else if (uncheckpointedFrames < 4_000 && writerUtilization < 0.4)
          rate = Math.min(maxRate, rate + 0.25);
        lastAdjustment = now;
      }
      tokens -= 1;
      const pacingDelay = Math.max(0, (-tokens * 1_000) / rate);
      const emergency = uncheckpointedFrames >= 64_000;
      const delayMs = Math.min(maxDelay, emergency ? Math.max(pacingDelay, maxDelay) : pacingDelay);
      // Bounded waits necessarily relax pacing during sustained overload; bound debt as well.
      tokens = Math.max(tokens, -(maxDelay * rate) / 1_000);
      const reason = emergency
        ? "wal_emergency"
        : uncheckpointedFrames >= 16_000
          ? "wal_pressure"
          : writerUtilization >= 0.7
            ? "writer_utilization"
            : "burst_pacing";
      return {
        wouldDelayMs: delayMs,
        reason,
        walBytes,
        uncheckpointedFrames,
        writerUtilization,
        rate,
      };
    });
    if (decision.wouldDelayMs > 0) {
      yield* Effect.logInfo("Provider turn admission", {
        ...decision,
        mode: enforce ? "enforce" : "shadow",
      });
      if (enforce) yield* Effect.sleep(Duration.millis(decision.wouldDelayMs));
    }
  });
};
