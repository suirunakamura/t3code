import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { getSqliteHealthSnapshot } from "@t3tools/shared/nodeSqliteClient";

const MIB = 1024 * 1024;
const ADJUST_INTERVAL_MS = 10_000;

const positive = (value: string | undefined, fallback: number): number => {
  const parsed = Number(value);
  return value !== undefined && Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
};

// This builds a reusable stateful controller; it is not an Effect operation itself.
// oxlint-disable-next-line effecttsgo/effect-fn-opportunity -- the returned effect shares one token bucket
export const makeTurnAdmissionController = (env: NodeJS.ProcessEnv) => {
  if (env.T3_ADMISSION_CONTROL_ENABLED === "0") return Effect.void;

  const maxRate = positive(env.T3_ADMISSION_PACE_PER_SEC, 2);
  const minRate = Math.min(maxRate, positive(env.T3_ADMISSION_MIN_PACE_PER_SEC, 0.25));
  const burst = Math.max(1, Math.floor(positive(env.T3_ADMISSION_BURST, 4)));
  const maxDelay = positive(env.T3_ADMISSION_MAX_DELAY_MS, 5_000);
  let rate = maxRate;
  let tokens = burst;
  let lastRefill: number | undefined;
  let lastAdjustment: number | undefined;

  return Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const decision = yield* Effect.sync(() => {
      const health = getSqliteHealthSnapshot();
      const walBytes = health?.walBytes ?? 0;
      const writerUtilization = health?.writerUtilization ?? 0;
      const elapsed = Math.max(0, now - (lastRefill ?? now));
      tokens = Math.min(burst, tokens + (elapsed * rate) / 1_000);
      lastRefill = now;
      if (
        lastAdjustment === undefined ||
        now - lastAdjustment >= ADJUST_INTERVAL_MS ||
        now < lastAdjustment
      ) {
        if (walBytes >= 256 * MIB || writerUtilization >= 0.7) rate = Math.max(minRate, rate / 2);
        else if (walBytes < 128 * MIB && writerUtilization < 0.4)
          rate = Math.min(maxRate, rate + 0.25);
        lastAdjustment = now;
      }
      tokens -= 1;
      const pacingDelay = Math.max(0, (-tokens * 1_000) / rate);
      const emergency = walBytes >= 512 * MIB;
      const delayMs = Math.min(maxDelay, emergency ? Math.max(pacingDelay, maxDelay) : pacingDelay);
      // Bounded waits necessarily relax pacing during sustained overload; bound debt as well.
      tokens = Math.max(tokens, -(maxDelay * rate) / 1_000);
      const reason = emergency
        ? "wal_emergency"
        : walBytes >= 256 * MIB
          ? "wal_pressure"
          : writerUtilization >= 0.7
            ? "writer_utilization"
            : "burst_pacing";
      return { delayMs, reason, walBytes, writerUtilization, rate };
    });
    if (decision.delayMs > 0) {
      yield* Effect.logInfo("Provider turn admission delayed", decision);
      yield* Effect.sleep(Duration.millis(decision.delayMs));
    }
  });
};
