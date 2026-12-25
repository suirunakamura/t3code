import * as NodeSqlite from "node:sqlite";
// The health probe is synchronous and cached so admission does not need a database query.
// oxlint-disable-next-line effecttsgo/node-builtin-import -- file metadata is sampled outside Effect and at most once per second
import * as NodeFS from "node:fs";
import * as NodeUtil from "node:util";
import * as NodeWorkerThreads from "node:worker_threads";

import * as Cache from "effect/Cache";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import { identity } from "effect/Function";
import * as Layer from "effect/Layer";
import * as LogLevel from "effect/LogLevel";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as References from "effect/References";
import * as Schema from "effect/Schema";
import * as Scheduler from "effect/Scheduler";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Context from "effect/Context";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as Client from "effect/sql/SqlClient";
import type { Borrower, Connection } from "effect/sql/SqlConnection";
import { SqlError, classifySqliteError } from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";

import * as HostProcess from "./HostProcess.ts";

const ATTR_DB_SYSTEM_NAME = "db.system.name";

export interface SqliteClientConfig {
  readonly filename: string;
  readonly readonly?: boolean | undefined;
  readonly spanAttributes?: Record<string, unknown> | undefined;
  /** Ignored for in-memory databases, which cannot share a second connection. */
  readonly readerWorker?: boolean | undefined;
  readonly readerTuning?:
    | { readonly cacheSizeKb: number; readonly mmapSizeBytes: number }
    | undefined;
  /** Runs the writer and WAL checkpoints off the event loop. Ignored for in-memory databases. */
  readonly writerWorker?: boolean | undefined;
  /**
   * For a read-only archive file whose thread meta rows stay in the live database: attaches the live
   * file (read-only, as `live`), drops `INDEXED BY` hints (an archive may not carry the indexes), and
   * reads `orchestration_v2_projection_threads` as the archive's rows plus the live rows it lacks.
   */
  readonly archiveOverlay?: { readonly liveFilename: string } | undefined;
}

const attachLiveSql = (liveFilename: string) =>
  `ATTACH DATABASE '${liveFilename.replaceAll("'", "''")}' AS live;`;

const THREADS_TABLE = "orchestration_v2_projection_threads";
const THREADS_OVERLAY = `(SELECT * FROM main.${THREADS_TABLE} UNION ALL SELECT * FROM live.${THREADS_TABLE} WHERE thread_id NOT IN (SELECT thread_id FROM main.${THREADS_TABLE}))`;
const THREADS_LIVE_ONLY = `(SELECT * FROM live.${THREADS_TABLE})`;
const INDEXED_BY = /\bINDEXED\s+BY\s+[A-Za-z0-9_]+/gi;
const THREADS_REF = new RegExp(`(?<![A-Za-z0-9_.])${THREADS_TABLE}(?![A-Za-z0-9_])`, "g");

const overlayCompiler = (
  base: Statement.Compiler,
  state: { archiveHasThreads: boolean },
): Statement.Compiler => ({
  ...base,
  compile: (statement, withoutTransform) => {
    const [sql, params] = base.compile(statement, withoutTransform);
    return [
      sql
        .replace(INDEXED_BY, "")
        .replace(THREADS_REF, state.archiveHasThreads ? THREADS_OVERLAY : THREADS_LIVE_ONLY),
      params,
    ] as const;
  },
});

// SqlClient masks transaction acquisition, so readOnly carries the caller's interruption policy.
const ReadOnly = Context.Reference<typeof Effect.interruptible | undefined>(
  "@t3tools/shared/nodeSqliteClient/ReadOnly",
  { defaultValue: () => undefined },
);

/** Wrap the whole transaction; existing write transactions retain the writer, and writes on the reader fail as readonly. */
export const readOnly = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.uninterruptibleMask((restore) =>
    restore(Effect.provideService(effect, ReadOnly, restore)),
  );

interface Acquired {
  readonly connection: "writer" | "reader";
  readonly lockWaitMs: number;
  /** Who held every reader slot when this read had to queue. */
  readonly readerHolders?: ReadonlyArray<string> | undefined;
}

interface ConnectionOwner {
  readonly fiberId: number;
  readonly name: string;
  readonly traceId?: string;
  readonly spanId?: string;
}

const connectionOwner = (fiber: Fiber.Fiber<unknown, unknown>): ConnectionOwner => {
  const current = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
  if (current?._tag !== "Span") return { fiberId: fiber.id, name: "untraced" };
  let span: Tracer.Span = current;
  while (span.name === "sqlite" || span.name === "sql.transaction") {
    const parent: Tracer.AnySpan | undefined = Option.getOrUndefined(span.parent);
    if (parent?._tag !== "Span") break;
    span = parent;
  }
  return { fiberId: fiber.id, name: span.name, traceId: span.traceId, spanId: span.spanId };
};

const annotateAcquired = (
  fiber: Fiber.Fiber<unknown, unknown>,
  acquired: Acquired | undefined,
  ownerAtWaitStart?: ConnectionOwner,
) => {
  const span = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
  if (span?._tag !== "Span" || acquired === undefined) return;
  span.attribute("db.connection", acquired.connection);
  span.attribute("db.lock_wait_ms", acquired.lockWaitMs);
  if (acquired.readerHolders !== undefined) {
    span.attribute("db.reader_owners_at_start", acquired.readerHolders.join(","));
  }
  if (ownerAtWaitStart !== undefined) {
    span.attribute("db.lock_owner_at_start.fiber_id", ownerAtWaitStart.fiberId);
    span.attribute("db.lock_owner_at_start.name", ownerAtWaitStart.name);
    if (ownerAtWaitStart.traceId !== undefined) {
      span.attribute("db.lock_owner_at_start.trace_id", ownerAtWaitStart.traceId);
    }
    if (ownerAtWaitStart.spanId !== undefined) {
      span.attribute("db.lock_owner_at_start.span_id", ownerAtWaitStart.spanId);
    }
  }
};

const TransactionAcquire = Context.Reference<
  | {
      acquired?: Acquired;
      ownerAtWaitStart: ConnectionOwner | undefined;
      restore: typeof Effect.interruptible | undefined;
    }
  | undefined
>("@t3tools/shared/nodeSqliteClient/TransactionAcquire", { defaultValue: () => undefined });

export class UnsupportedNodeSqliteVersionError extends Schema.TaggedError<UnsupportedNodeSqliteVersionError>()(
  "UnsupportedNodeSqliteVersionError",
  {
    nodeVersion: Schema.String,
    requirement: Schema.String,
  },
) {
  override get message(): string {
    return `Node.js ${this.nodeVersion} is missing required node:sqlite APIs. Upgrade to ${this.requirement}.`;
  }
}

export class UnsupportedNodeSqliteOperationError extends Schema.TaggedError<UnsupportedNodeSqliteOperationError>()(
  "UnsupportedNodeSqliteOperationError",
  {},
) {
  override get message(): string {
    return "Node SQLite does not support executeStream.";
  }
}

const checkNodeSqliteCompat = Effect.fn("checkNodeSqliteCompat")(function () {
  const parts = process.versions.node.split(".").map(Number);
  const major = parts[0] ?? 0;
  const minor = parts[1] ?? 0;
  const supported = (major === 22 && minor >= 16) || (major === 23 && minor >= 11) || major >= 24;

  if (!supported) {
    return Effect.die(
      new UnsupportedNodeSqliteVersionError({
        nodeVersion: process.versions.node,
        requirement: "Node.js >=22.16, >=23.11, or >=24",
      }),
    );
  }
  return Effect.void;
});

// node:sqlite supplies errcode; classifySqliteError expects errno.
const classifyError = (cause: unknown, message: string, operation: string) => {
  if (
    Predicate.hasProperty(cause, "errcode") &&
    typeof cause.errcode === "number" &&
    !Predicate.hasProperty(cause, "errno")
  ) {
    Object.assign(cause, { errno: cause.errcode });
  }
  return classifySqliteError(cause, { message, operation });
};

// SQLite retains text/blob bindings until rebind or finalization; node:sqlite cannot clear them.
const LARGE_BINDING_SIZE = 64 * 1024;

const isBlob = (value: unknown): value is ArrayBufferView | ArrayBufferLike =>
  ArrayBuffer.isView(value) || NodeUtil.types.isAnyArrayBuffer(value);

const bindingSize = (value: unknown): number => {
  if (typeof value === "string") {
    return value.length;
  }
  return isBlob(value) ? value.byteLength : 0;
};

const hasLargeBinding = (params: ReadonlyArray<unknown>): boolean => {
  try {
    let size = 0;
    for (const param of params) {
      if (
        (typeof param === "object" || typeof param === "function") &&
        param !== null &&
        !isBlob(param)
      ) {
        // Named parameters may be callable objects; read data properties only to avoid invoking getters twice.
        for (const property of Object.values(Object.getOwnPropertyDescriptors(param))) {
          if (!property.enumerable) continue;
          if (!("value" in property)) return true;
          size += bindingSize(property.value);
        }
      } else {
        size += bindingSize(param);
      }
    }
    return size > LARGE_BINDING_SIZE;
  } catch {
    return true;
  }
};

// A reader refuses a database outside WAL mode with this code; retrying cannot change that.
const NOT_WAL = "ERR_SQLITE_NOT_WAL";

// incremental_vacuum yields one zero-column row per freed page. run() stops at the first.
// Only drain small batches: zero and overflowing counts can vacuum the entire free list.
const incrementalVacuum = /^\s*PRAGMA\s+incremental_vacuum\s*\(\s*[1-9]\d{0,3}\s*\)/i;
const transactionControl = /^\s*(BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\b/i;

// Inline worker source also runs in bundles and single-executable builds without module files.
const workerSource = `
const { parentPort, workerData } = require("node:worker_threads");
const { DatabaseSync } = require("node:sqlite");
const describe = (error) => ({
  message: String(error && error.message ? error.message : error),
  code: error && error.code,
  errcode: error && error.errcode,
  errstr: error && error.errstr,
});
let db;
try {
  // A read-only open cannot be undone by SQL, unlike PRAGMA query_only.
  const next = new DatabaseSync(workerData.filename, {
    readOnly: workerData.readOnly,
    allowExtension: workerData.allowExtension,
  });
  next.exec("PRAGMA busy_timeout = 15000;");
  if (workerData.attachLive) {
    next.exec("ATTACH DATABASE '" + workerData.attachLive.replaceAll("'", "''") + "' AS live;");
  }
  if (workerData.readerTuning) {
    next.exec("PRAGMA cache_size = " + (-workerData.readerTuning.cacheSizeKb));
    next.exec("PRAGMA mmap_size = " + workerData.readerTuning.mmapSizeBytes);
  }
  // Reads the header, so a file that is not a database fails here rather than on first use.
  const mode = String(next.prepare("PRAGMA journal_mode").get().journal_mode).toLowerCase();
  // Without WAL a reader's shared lock blocks the writer's commits, so refuse.
  if (workerData.requireWal && mode !== "wal") {
    throw Object.assign(new Error("database uses journal_mode " + mode + ", not wal"), { code: ${JSON.stringify(NOT_WAL)} });
  }
  db = next;
  parentPort.postMessage({ type: "ready" });
} catch (error) {
  parentPort.postMessage({ type: "unavailable", ...describe(error) });
}
const statements = new Map();
const prepare = (sql, cached) => {
  if (!cached) return { statement: db.prepare(sql) };
  const entry = statements.get(sql) ?? { statement: db.prepare(sql) };
  statements.delete(sql);
  if (statements.size >= workerData.prepareCacheSize) statements.delete(statements.keys().next().value);
  statements.set(sql, entry);
  return entry;
};
parentPort.on("message", (request) => {
  if (request.type === "close") {
    // Closing lets SQLite checkpoint and remove the WAL, which terminating would skip.
    try {
      if (db !== undefined) db.close();
    } catch {}
    parentPort.close();
    return;
  }
  const { id, values, raw, safeIntegers, received, savepoints, batch } = request;
  const receivedAt = performance.now();
  // Time blocked on the receiver is not SQLite time.
  let blockedMs = 0;
  const awaitReceipt = () => {
    const since = performance.now();
    Atomics.wait(received, 0, 0);
    blockedMs += performance.now() - since;
  };
  let sql = request.sql;
  let operation = "open";
  let iterator;
  let atomic = false;
  try {
    if (db === undefined) throw new Error("database connection is unavailable");
    operation = "execute";
    if (request.atomic) {
      db.exec("BEGIN IMMEDIATE");
      atomic = true;
    }
    for (const savepoint of savepoints) db.exec(savepoint);
    const canceled = () => workerData.readOnly && Atomics.load(received, 1);
    let rows = [];
    let bytes = 0;
    let pendingBatch = false;
    const counts = batch ? [] : undefined;
    for (const query of batch ?? [request]) {
      sql = query.sql;
      operation = "prepare";
      const entry = prepare(sql, query.cached);
      const { statement } = entry;
      operation = "execute";
      entry.hasRows ??= statement.columns().length > 0 || ${incrementalVacuum}.test(sql);
      if (!entry.hasRows) {
        // A discarded result is read as BigInt: see the same line in the in-process client.
        statement.setReadBigInts(!raw || safeIntegers);
        const result = statement.run(...query.params);
        if (raw) rows = result;
        counts?.push(0);
        continue;
      }
      // A sort or aggregate can scan the entire table before yielding its first row.
      if (canceled()) break;
      statement.setReadBigInts(safeIntegers);
      let count = 0;
      // Node 23.11 returns objects and has no array mode. Atomic batches use objects.
      if (values || statement.setReturnArrays) statement.setReturnArrays(values ?? false);
      iterator = statement.iterate(...query.params);
      for (const row of iterator) {
        let rowBytes = 0;
        for (const key in row) {
          const value = row[key];
          rowBytes += typeof value === "string" ? value.length * 2
            : ArrayBuffer.isView(value) ? value.byteLength : 8;
        }
        if (rows.length > 0 && (rows.length >= 16384 || bytes + rowBytes > 8 * 1024 * 1024)) {
          // Build the next batch during receipt, but allow only one unacknowledged message.
          if (pendingBatch) awaitReceipt();
          if (canceled()) break;
          Atomics.store(received, 0, 0);
          parentPort.postMessage({ id, rows, more: true });
          rows = [];
          bytes = 0;
          pendingBatch = true;
        }
        rows.push(row);
        count++;
        bytes += rowBytes;
      }
      counts?.push(count);
    }
    if (pendingBatch) awaitReceipt();
    if (atomic) {
      db.exec("COMMIT");
      atomic = false;
    }
    const ms = performance.now() - receivedAt - blockedMs;
    if (counts) parentPort.postMessage({ id, rows, counts, ms });
    else parentPort.postMessage({ id, rows: canceled() ? [] : rows, ms });
  } catch (error) {
    // A step that throws leaves its statement active; an active write blocks every later COMMIT.
    try {
      iterator?.return();
    } catch {}
    if (atomic && db.isTransaction !== false) {
      // Never lend a connection with a failed rollback to another writer.
      try {
        db.exec("ROLLBACK");
      } catch (rollback) {
        // Older node:sqlite versions lack isTransaction, and SQLite can roll back on its own.
        if (!/no transaction is active/i.test(rollback.message)) {
          try { db.close(); } catch {}
          db = undefined;
          parentPort.close();
        }
      }
    }
    // A failed iterator can report its previous SQLite error when the statement is reused.
    statements.delete(sql);
    parentPort.postMessage({
      id,
      error: { operation, ...describe(error) },
      ms: performance.now() - receivedAt - blockedMs,
    });
  }
});
`;

const workerClients = new WeakSet<Client.SqlClient>();
const AtomicWrite = Context.Reference<boolean>("@t3tools/shared/nodeSqliteClient/AtomicWrite", {
  defaultValue: () => false,
});

/** Hold one writer reservation across a failed batch and any ordered retries. */
export const withAtomicBatches = Effect.fn("SqliteClient.withAtomicBatches")(function* <A, E, R>(
  sql: Client.SqlClient,
  use: (batch: Client.SqlClient["batch"]) => Effect.Effect<A, E, R>,
) {
  if (
    !workerClients.has(sql) ||
    (yield* ReadOnly) ||
    Option.isSome(yield* Effect.serviceOption(sql.transactionService))
  ) {
    return yield* sql.withTransaction(
      Effect.suspend(() => use((statements) => sql.withTransaction(sql.batch(statements)))),
    );
  }
  // The worker owns BEGIN/COMMIT. Bind only the submitted batches to the
  // reservation so the caller cannot run other SQL outside their transactions.
  return yield* Effect.scoped(
    Effect.flatMap(sql.reserve, (connection) =>
      use((statements) =>
        sql
          .batch(statements)
          .pipe(
            Effect.provideService(sql.transactionService, [connection, 0]),
            Effect.provideService(AtomicWrite, true),
          ),
      ),
    ),
  );
});

interface WorkerStatement {
  readonly sql: string;
  readonly params: ReadonlyArray<unknown>;
  readonly cached: boolean;
}

type WorkerRequest =
  | (WorkerStatement & { readonly values: boolean; readonly raw: boolean })
  | { readonly batch: ReadonlyArray<WorkerStatement>; readonly atomic?: boolean };

interface WorkerFailure {
  readonly message: string;
  readonly code?: unknown;
  readonly errcode?: unknown;
  readonly errstr?: unknown;
}

type WorkerStartup =
  | { readonly type: "ready" }
  | ({ readonly type: "unavailable" } & WorkerFailure);

type WorkerReply =
  | {
      readonly id: number;
      readonly rows: ReadonlyArray<any>;
      readonly more?: boolean;
      readonly counts?: ReadonlyArray<number>;
      readonly ms?: number;
    }
  | {
      readonly id: number;
      readonly error: WorkerFailure & { readonly operation: "open" | "prepare" | "execute" };
      readonly ms?: number;
    };

const workerFailureMessages = {
  open: "Failed to open database",
  prepare: "Failed to prepare statement",
  execute: "Failed to execute statement",
} as const;

const failed = (cause: unknown, message: string, operation: string) =>
  new SqlError({ reason: classifyError(cause, message, operation) });

const failedWith = (
  { message, code, errcode, errstr }: WorkerFailure,
  operation: keyof typeof workerFailureMessages,
) =>
  failed(
    Object.assign(new Error(message), { code, errcode, errstr }),
    workerFailureMessages[operation],
    operation,
  );

// Read-transaction cleanup succeeds after worker exit because it can no longer change anything.
const endsReadTransaction = (sql: string) => /^\s*ROLLBACK\b|^\s*COMMIT\b/i.test(sql);

// WAL readers run concurrently; one worker serialized every read behind the slowest transaction.
const READER_POOL_SIZE = 8;
const READER_POOL_MAX_SIZE = 16;
const READER_STARTUP_TIMEOUT = Duration.seconds(10);
const READER_RETRY_DELAY = Duration.seconds(1);
const READER_RETRY_MAX_DELAY = Duration.minutes(1);

const readerPoolSize = (value: string | undefined) => {
  const n = value !== undefined && /^\d+$/.test(value) ? Number(value) : 0;
  return n >= 1 && n <= READER_POOL_MAX_SIZE ? n : READER_POOL_SIZE;
};

const STATS_WINDOW_DEFAULT_MS = 10_000;
const STATS_WINDOW_MIN_MS = 1_000;
const STATS_WINDOW_MAX_MS = 300_000;
const WRITER_HOLD_EXCEED_MS = 100;
const READER_HOLD_EXCEED_MS = 100;
const LOCK_WAIT_EXCEED_MS = 1_000;
const WINDOW_EXCEEDED_PER_KIND_MAX = 16;

const statsWindowMs = (value: string | undefined) => {
  if (value === undefined) return STATS_WINDOW_DEFAULT_MS;
  if (["0", "false", "off"].includes(value.toLowerCase())) return 0;
  const ms = /^\d+$/.test(value) ? Number(value) : 0;
  return ms >= STATS_WINDOW_MIN_MS && ms <= STATS_WINDOW_MAX_MS ? ms : STATS_WINDOW_DEFAULT_MS;
};

// Bind transactions to one worker; fail after its exit instead of resuming outside the transaction on a replacement.
const makeWorkerConnection = Effect.fnUntraced(function* (options: {
  readonly filename: string;
  readonly role: "reader" | "writer";
  readonly readOnly: boolean;
  readonly onReply?: () => void;
  readonly onWorkerExec?: (ms: number) => void;
  readonly readerTuning?: SqliteClientConfig["readerTuning"];
  readonly attachLive?: string | undefined;
}) {
  const label = options.role === "reader" ? "Database reader" : "Database writer";
  const readOnly = options.readOnly;
  let current:
    | {
        readonly worker: NodeWorkerThreads.Worker;
        readonly connection: Connection;
        readonly started: Promise<WorkerStartup>;
      }
    | undefined;
  let nextRequestId = 0;
  // Materialize nested savepoints with the next statement; empty jobs need no worker round trip.
  const pendingSavepoints: string[] = [];
  // A replacement writer would lose the pragmas callers set on it, such as foreign_keys.
  let writerStopped: string | undefined;

  const start = () => {
    const worker = new NodeWorkerThreads.Worker(workerSource, {
      eval: true,
      workerData: {
        filename: options.filename,
        readOnly,
        requireWal: options.role === "reader",
        allowExtension: false,
        prepareCacheSize: 200,
        readerTuning: options.readerTuning,
        attachLive: options.attachLive,
      },
    });
    let announce: (startup: WorkerStartup) => void = () => {};
    const started = new Promise<WorkerStartup>((resolve) => {
      announce = resolve;
    });
    let stoppedMessage: string | undefined;
    const pending = new Map<
      number,
      {
        readonly endsTransaction: boolean;
        readonly received: Int32Array;
        readonly rows: Array<unknown>;
        readonly resume: (reply: WorkerReply) => void;
      }
    >();
    const stop = (message: string) => {
      stoppedMessage = message;
      if (options.role === "writer") writerStopped = message;
      announce({ type: "unavailable", message });
      if (current?.worker === worker) current = undefined;
      for (const [id, request] of pending) {
        request.resume(
          request.endsTransaction
            ? { id, rows: [] }
            : { id, error: { operation: "execute", message } },
        );
      }
      pending.clear();
    };
    worker.on("message", (reply: WorkerReply | WorkerStartup) => {
      if ("type" in reply) {
        announce(reply);
        if (pending.size === 0) worker.unref();
        return;
      }
      const request = pending.get(reply.id);
      if (request === undefined) return;
      if ("rows" in reply && reply.more) {
        for (const row of reply.rows) request.rows.push(row);
        Atomics.store(request.received, 0, 1);
        Atomics.notify(request.received, 0);
        return;
      }
      pending.delete(reply.id);
      if (pending.size === 0) worker.unref();
      options.onReply?.();
      if ("rows" in reply && request.rows.length > 0) {
        for (const row of reply.rows) request.rows.push(row);
        request.resume({ ...reply, rows: request.rows });
      } else {
        request.resume(reply);
      }
    });
    worker.on("error", (cause) => stop(`${label} failed: ${cause.message}`));
    worker.on("exit", (code) => stop(`${label} exited with code ${code}`));

    const request = (input: WorkerRequest) =>
      Effect.withFiber<ReadonlyArray<any>, SqlError>((fiber) => {
        // A COMMIT that never reached a writer must fail; only its ROLLBACK is moot.
        const endsTransaction =
          "sql" in input &&
          (readOnly ? endsReadTransaction(input.sql) : /^\s*ROLLBACK\b/i.test(input.sql));
        if (stoppedMessage !== undefined) {
          return endsTransaction
            ? Effect.succeed([])
            : Effect.fail(failedWith({ message: stoppedMessage }, "execute"));
        }
        const safeIntegers = Boolean(Context.get(fiber.context, Client.SafeIntegers));
        // Transaction controls run without their own span as parent, so their time would
        // land on the caller's span.
        const span =
          "sql" in input && transactionControl.test(input.sql)
            ? undefined
            : Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
        const reply = Effect.callback<ReadonlyArray<any>, SqlError>((resume) => {
          const id = nextRequestId++;
          const postedAt = performance.now();
          // A late batch acknowledgment in slot 0 must not clear the cancellation flag in slot 1.
          const received = new Int32Array(new SharedArrayBuffer(2 * Int32Array.BYTES_PER_ELEMENT));
          pending.set(id, {
            endsTransaction,
            received,
            rows: [],
            resume: (reply) => {
              // exec is SQLite time on the worker; the rest of the round trip is queueing,
              // transfer and event loop delay.
              if (reply.ms !== undefined) {
                options.onWorkerExec?.(reply.ms);
              }
              // An interrupted statement can get its reply after its span has ended.
              if (span?._tag === "Span" && span.status._tag !== "Ended" && reply.ms !== undefined) {
                span.attribute("db.worker_exec_ms", reply.ms);
                span.attribute("db.worker_round_trip_ms", performance.now() - postedAt);
              }
              if ("error" in reply)
                return resume(Effect.fail(failedWith(reply.error, reply.error.operation)));
              if (!reply.counts) return resume(Effect.succeed(reply.rows));
              let offset = 0;
              return resume(
                Effect.succeed(
                  reply.counts.map((count) => {
                    const rows = reply.rows.slice(offset, offset + count);
                    offset += count;
                    return rows;
                  }),
                ),
              );
            },
          });
          if (pending.size === 1) worker.ref();
          const cached = "sql" in input && input.cached && !hasLargeBinding(input.params);
          const message = {
            id,
            safeIntegers,
            ...input,
            cached,
            received,
            savepoints: [...pendingSavepoints],
          };
          try {
            // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
            worker.postMessage(message);
          } catch (error) {
            pending.delete(id);
            if (pending.size === 0) worker.unref();
            throw error;
          }
          // An unsent savepoint must stay queued, or its rollback would target an older sibling's.
          pendingSavepoints.length = 0;
          if (options.role === "writer") return;
          return Effect.sync(() => {
            Atomics.store(received, 1, 1);
          });
        });
        // A posted write runs to the end, as it did on the event loop; the caller and its lock
        // must not move on while the worker is still applying it. Reads stay cancellable.
        return options.role === "writer" ? Effect.uninterruptible(reply) : reply;
      });

    const connection = identity<Connection>({
      execute(sql, params, rowTransform) {
        const effect = request({ sql, params, cached: true, values: false, raw: false });
        return rowTransform ? Effect.map(effect, rowTransform) : effect;
      },
      ...(options.role === "writer" && {
        // SqlClient.batch already owns a span for the group.
        executeBatch: Effect.fnUntraced(function* (statements) {
          if (yield* AtomicWrite) {
            const batch = statements.map(([sql, params]) => ({
              sql,
              params,
              cached: !hasLargeBinding(params),
            }));
            return yield* request({ batch, atomic: true });
          }
          let batch: WorkerStatement[] = [];
          const groups = [batch];
          let hasLarge = false;
          for (const [sql, params] of statements) {
            const large = hasLargeBinding(params);
            // Avoid cloning multiple large snapshots in one synchronous postMessage.
            if (large && hasLarge) {
              batch = [];
              groups.push(batch);
            }
            batch.push({ sql, params, cached: !large });
            hasLarge ||= large;
          }
          if (groups.length === 1) return yield* request({ batch });
          const results = yield* Effect.forEach(groups, (group) => request({ batch: group }));
          return results.flat();
        }),
      }),
      executeRaw(sql, params) {
        return request({ sql, params, cached: true, values: false, raw: true });
      },
      executeValues(sql, params) {
        return request({ sql, params, cached: true, values: true, raw: false });
      },
      executeValuesUnprepared(sql, params) {
        return request({ sql, params: params ?? [], cached: false, values: true, raw: false });
      },
      executeUnprepared(sql, params, rowTransform) {
        // Read snapshots need deferred BEGIN; readonly connections reject IMMEDIATE and EXCLUSIVE.
        const statement = readOnly && /^\s*BEGIN\b/i.test(sql) ? "BEGIN" : sql;
        const effect = Effect.suspend(() => {
          if (!readOnly && /^SAVEPOINT effect_sql_\d+$/.test(statement)) {
            pendingSavepoints.push(statement);
            return Effect.succeed([]);
          }
          const rollback = /^ROLLBACK TO SAVEPOINT (effect_sql_\d+)$/.exec(statement);
          if (rollback !== null) {
            const pending = pendingSavepoints.lastIndexOf(`SAVEPOINT ${rollback[1]}`);
            if (pending !== -1) {
              pendingSavepoints.splice(pending);
              return Effect.succeed([]);
            }
          }
          if (statement === "COMMIT" || statement === "ROLLBACK") pendingSavepoints.length = 0;
          return request({
            sql: statement,
            params: params ?? [],
            cached: false,
            values: false,
            raw: false,
          });
        });
        return rowTransform ? Effect.map(effect, rowTransform) : effect;
      },
      executeStream(_sql, _params) {
        return Stream.die(new UnsupportedNodeSqliteOperationError());
      },
    });
    current = { worker, connection, started };
    return current;
  };

  yield* Effect.addFinalizer(() =>
    Effect.promise(async () => {
      const open = current;
      if (open === undefined) return;
      if (options.role === "writer") {
        await new Promise<void>((resolve) => {
          open.worker.once("exit", () => resolve());
          open.worker.ref();
          // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
          open.worker.postMessage({ type: "close" });
        });
      }
      await open.worker.terminate();
    }),
  );

  const retire = (worker: NodeWorkerThreads.Worker) => {
    if (current?.worker === worker) current = undefined;
    void worker.terminate();
  };

  return Effect.suspend((): Effect.Effect<Connection, SqlError> => {
    if (current === undefined && writerStopped !== undefined) {
      return Effect.fail(failedWith({ message: writerStopped }, "execute"));
    }
    let entry: NonNullable<typeof current>;
    try {
      entry = current ?? start();
    } catch (cause) {
      return Effect.fail(failed(cause, workerFailureMessages.open, "open"));
    }
    const started = Effect.promise(() => entry.started);
    return Effect.flatMap(
      Effect.withFiber((fiber) => {
        const restore = Context.get(fiber.context, ReadOnly) ?? identity;
        // Readers fall back to the writer; the writer has no fallback, so a slow disk only delays it.
        return restore(
          options.role === "reader"
            ? Effect.timeoutOption(started, READER_STARTUP_TIMEOUT)
            : Effect.asSome(started),
        );
      }),
      (startup): Effect.Effect<Connection, SqlError> => {
        const outcome = Option.getOrUndefined(startup);
        if (outcome?.type === "ready") {
          // A late ready event must not hand out a worker retired by another acquire timeout.
          return current === entry
            ? Effect.succeed(entry.connection)
            : Effect.fail(failedWith({ message: `${label} stopped while starting` }, "open"));
        }
        retire(entry.worker);
        return Effect.fail(
          failedWith(
            outcome ?? {
              message: `${label} did not open the database within ${Duration.toMillis(READER_STARTUP_TIMEOUT)} ms`,
            },
            "open",
          ),
        );
      },
    );
  });
});

const startFailure = (error: SqlError) => {
  const cause = error.reason.cause;
  return {
    reason: cause instanceof Error ? cause.message : error.message,
    permanent: Predicate.hasProperty(cause, "code") && cause.code === NOT_WAL,
  };
};

// A reader that cannot start turns off the whole pool, so routing never picks a dead slot, until
// one background retry starts it again.
const makeReader = Effect.fnUntraced(function* (
  filename: string,
  pool: { unavailable: boolean },
  readerTuning: SqliteClientConfig["readerTuning"],
  attachLive?: string,
) {
  const acquire = yield* makeWorkerConnection({
    filename,
    role: "reader",
    readOnly: true,
    readerTuning,
    attachLive,
  });
  const scope = yield* Effect.scope;
  const context = yield* Effect.context<never>();

  const recover = (delay: Duration.Duration): Effect.Effect<void> =>
    Effect.sleep(delay).pipe(
      Effect.andThen(acquire),
      Effect.matchEffect({
        onSuccess: () =>
          Effect.suspend(() => {
            pool.unavailable = false;
            return Effect.logInfo(
              "SQLite reader worker available again; reads use the reader workers",
            );
          }),
        onFailure: (error) => {
          const { reason, permanent } = startFailure(error);
          return permanent
            ? Effect.logInfo(
                "SQLite reader worker retries stopped permanently; reads use the writer",
                { reason },
              )
            : recover(Duration.min(Duration.times(delay, 2), READER_RETRY_MAX_DELAY));
        },
      }),
    );

  return Effect.suspend((): Effect.Effect<Connection | undefined> =>
    pool.unavailable
      ? Effect.undefined
      : acquire.pipe(
          Effect.map((connection) => (pool.unavailable ? undefined : connection)),
          Effect.catch((error) => {
            if (pool.unavailable) return Effect.undefined;
            pool.unavailable = true;
            const { reason, permanent } = startFailure(error);
            // Pool state belongs to the client: never log or retry with the failed read's services.
            return Effect.logWarning("SQLite reader worker unavailable; reads use the writer", {
              reason,
            }).pipe(
              Effect.andThen(
                permanent ? Effect.void : Effect.forkIn(recover(READER_RETRY_DELAY), scope),
              ),
              Effect.updateContext((_: Context.Context<never>) => context),
              Effect.as(undefined),
            );
          }),
        ),
  );
});

// A checkpoint copies WAL pages into the database and syncs it. On the writer's thread every
// write would wait for that sync, so a second connection checkpoints beside the writes.
const CHECKPOINT_FRAMES = 4_000;
// Under synchronous=NORMAL, app crashes lose nothing (WAL stays in the OS page cache), while
// power loss or a kernel panic can roll back commits since the last completed checkpoint without
// corruption. This targets a 30 s sync attempt; a pinned reader can delay sync indefinitely.
const CHECKPOINT_MAX_AGE_MS = 30_000;
const CHECKPOINT_NOTIFY_MS = 50;
// A PASSIVE run that leaves CHECKPOINT_FRAMES or more behind retries after a short delay, which
// doubles up to the maximum while attempts make no progress, as under a pinned reader.
const CHECKPOINT_RETRY_MIN_MS = 1_000;
const CHECKPOINT_RETRY_MAX_MS = 5_000;
// SQLite's automatic threshold counts the entire WAL, including frames already copied.
// A reader can prevent reset across many successful PASSIVE passes. Once the threshold
// is crossed every commit would try another checkpoint while holding the writer permit.
const WAL_RESET_TARGET_FRAMES = 20_000;

// Opt-in overrides for diagnosing checkpoint stalls. Unset or invalid values keep the defaults.
const checkpointFullfsync = (value: string | undefined) =>
  !["0", "false", "off"].includes(value?.toLowerCase() ?? "");

const checkpointMaxAgeMs = (value: string | undefined) => {
  const ms = value !== undefined && /^\d+$/.test(value) ? Number(value) : 0;
  return ms >= 1_000 && ms <= 3_600_000 ? ms : CHECKPOINT_MAX_AGE_MS;
};

interface CheckpointSample {
  readonly type: "checkpoint";
  readonly startedAtMs: number;
  readonly durationNs: bigint;
  readonly force: boolean;
  readonly retry: boolean;
  readonly busy: number;
  readonly logBefore: number;
  readonly checkpointedBefore: number;
  readonly logAfter: number;
  readonly checkpointedAfter: number;
}

interface CheckpointChecked {
  readonly type: "checked";
  readonly log: number;
  readonly checkpointed: number;
}

// Calls the tracer directly: the span carries the worker's own start and end, so a busy event
// loop that delivers the message late does not move or stretch it. It has no db.system.name,
// which would subject short checkpoints to routine SQL span sampling.
const recordCheckpoint = Effect.fnUntraced(function* (
  sample: CheckpointSample,
  fullfsync: boolean,
) {
  if (!(yield* References.TracerEnabled)) return;
  const timingEnabled = yield* References.TracerTimingEnabled;
  const tracer = yield* Effect.tracer;
  const startTime = timingEnabled ? BigInt(sample.startedAtMs) * 1_000_000n : 0n;
  const span = tracer.span({
    name: "sqlite.wal_checkpoint",
    parent: Option.none(),
    annotations: Context.empty(),
    links: [],
    startTime,
    kind: "internal",
    root: true,
    sampled: !LogLevel.isGreaterThan(yield* Tracer.MinimumTraceLevel, "Info"),
  });
  if (timingEnabled) {
    span.attribute("db.checkpoint_ms", Number(sample.durationNs) / 1_000_000);
  }
  span.attribute("db.checkpoint_force", sample.force);
  span.attribute("db.checkpoint_retry", sample.retry);
  span.attribute("db.checkpoint_busy", sample.busy);
  span.attribute("db.wal_log_before", sample.logBefore);
  span.attribute("db.wal_checkpointed_before", sample.checkpointedBefore);
  span.attribute("db.wal_log_after", sample.logAfter);
  span.attribute("db.wal_checkpointed_after", sample.checkpointedAfter);
  span.attribute("db.checkpoint_fullfsync", fullfsync);
  span.end(timingEnabled ? startTime + sample.durationNs : 0n, Exit.void);
});

type WindowExceededKind = "writer_hold" | "reader_hold" | "writer_wait" | "reader_wait";

interface WindowExceededEntry {
  readonly kind: WindowExceededKind;
  readonly started_at_ms: number;
  readonly hold_ms?: number;
  readonly lock_wait_ms?: number;
  readonly owner_name: string;
  readonly owner_fiber_id: number;
  readonly owner_trace_id?: string;
  readonly blocker_name?: string;
  readonly blocker_fiber_id?: number;
  readonly blocker_trace_id?: string;
  readonly blocker_holders?: ReadonlyArray<string>;
}

interface WriterWindowSnapshot {
  readonly startMs: number;
  readonly endMs: number;
  readonly writerAcquireCount: number;
  readonly writerCount: number;
  readonly writerHoldSumMs: number;
  readonly writerHoldSumSqMs: number;
  readonly writerHoldMaxMs: number;
  readonly writerHoldOver100Ms: number;
  readonly writerLockWaitMaxMs: number;
  readonly writerLockWaitOver1000Ms: number;
  readonly readerCount: number;
  readonly readerHoldCount: number;
  readonly readerHoldMaxMs: number;
  readonly readerHoldOver100Ms: number;
  readonly readerLockWaitMaxMs: number;
  readonly readerLockWaitOver1000Ms: number;
  readonly writerWorkerExecSumMs: number;
  readonly writerWorkerExecMaxMs: number;
  readonly checkpointCount: number;
  readonly checkpointSumMs: number;
  readonly checkpointMaxMs: number;
  readonly checkpointBusyCount: number;
  readonly exceeded: ReadonlyArray<WindowExceededEntry>;
  readonly exceededTruncated: number;
  readonly exceededTruncatedByKind: Readonly<Record<WindowExceededKind, number>>;
}

const nowWallMs = () => {
  // oxlint-disable-next-line effecttsgo/global-date -- window span carries wall-clock epoch ms outside Effect clock
  return Date.now();
};

export interface SqliteHealthSnapshot {
  readonly walBytes: number;
  readonly uncheckpointedFrames: number;
  readonly writerUtilization: number;
  readonly maxLockWaitMs: number;
}

let healthSource: (() => SqliteHealthSnapshot) | undefined;

/** The live server writer, if one is open; archive and read-only clients do not replace it. */
export const getSqliteHealthSnapshot = (): SqliteHealthSnapshot | undefined => healthSource?.();

const makeWriterWindowAccumulator = (version: string) => {
  let startMs = nowWallMs();
  let writerAcquireCount = 0;
  let writerCount = 0;
  let writerHoldSumMs = 0;
  let writerHoldSumSqMs = 0;
  let writerHoldMaxMs = 0;
  let writerHoldOver100Ms = 0;
  let writerLockWaitMaxMs = 0;
  let writerLockWaitOver1000Ms = 0;
  let readerCount = 0;
  let readerHoldCount = 0;
  let readerHoldMaxMs = 0;
  let readerHoldOver100Ms = 0;
  let readerLockWaitMaxMs = 0;
  let readerLockWaitOver1000Ms = 0;
  let writerWorkerExecSumMs = 0;
  let writerWorkerExecMaxMs = 0;
  let checkpointCount = 0;
  let checkpointSumMs = 0;
  let checkpointMaxMs = 0;
  let checkpointBusyCount = 0;
  let exceededByKind: Record<WindowExceededKind, WindowExceededEntry[]> = {
    writer_hold: [],
    reader_hold: [],
    writer_wait: [],
    reader_wait: [],
  };
  let exceededTruncatedByKind: Record<WindowExceededKind, number> = {
    writer_hold: 0,
    reader_hold: 0,
    writer_wait: 0,
    reader_wait: 0,
  };
  let exceededTruncated = 0;

  const entryMetric = (entry: WindowExceededEntry) => entry.hold_ms ?? entry.lock_wait_ms ?? 0;

  // Keep the slowest WINDOW_EXCEEDED_PER_KIND_MAX entries per kind so tail stalls are never dropped.
  const pushExceeded = (entry: WindowExceededEntry) => {
    const bucket = exceededByKind[entry.kind];
    if (bucket.length < WINDOW_EXCEEDED_PER_KIND_MAX) {
      bucket.push(entry);
      return;
    }
    exceededTruncated += 1;
    exceededTruncatedByKind[entry.kind] += 1;
    let minIdx = 0;
    let minVal = entryMetric(bucket[0]!);
    for (let i = 1; i < bucket.length; i++) {
      const val = entryMetric(bucket[i]!);
      if (val < minVal) {
        minVal = val;
        minIdx = i;
      }
    }
    if (entryMetric(entry) > minVal) {
      bucket[minIdx] = entry;
    }
  };

  return {
    version,
    recordLockWait(
      connection: Acquired["connection"],
      lockWaitMs: number,
      startedAtMs: number,
      owner: ConnectionOwner,
      ownerAtWaitStart?: ConnectionOwner,
      readerHolders?: ReadonlyArray<string>,
    ) {
      if (connection === "writer") {
        writerAcquireCount += 1;
        if (lockWaitMs > writerLockWaitMaxMs) writerLockWaitMaxMs = lockWaitMs;
        if (lockWaitMs > LOCK_WAIT_EXCEED_MS) {
          writerLockWaitOver1000Ms += 1;
          pushExceeded({
            kind: "writer_wait",
            started_at_ms: startedAtMs,
            lock_wait_ms: lockWaitMs,
            owner_name: owner.name,
            owner_fiber_id: owner.fiberId,
            ...(owner.traceId !== undefined ? { owner_trace_id: owner.traceId } : {}),
            ...(ownerAtWaitStart !== undefined
              ? {
                  blocker_name: ownerAtWaitStart.name,
                  blocker_fiber_id: ownerAtWaitStart.fiberId,
                  ...(ownerAtWaitStart.traceId !== undefined
                    ? { blocker_trace_id: ownerAtWaitStart.traceId }
                    : {}),
                }
              : {}),
          });
        }
      } else {
        readerCount += 1;
        if (lockWaitMs > readerLockWaitMaxMs) readerLockWaitMaxMs = lockWaitMs;
        if (lockWaitMs > LOCK_WAIT_EXCEED_MS) {
          readerLockWaitOver1000Ms += 1;
          pushExceeded({
            kind: "reader_wait",
            started_at_ms: startedAtMs,
            lock_wait_ms: lockWaitMs,
            owner_name: owner.name,
            owner_fiber_id: owner.fiberId,
            ...(owner.traceId !== undefined ? { owner_trace_id: owner.traceId } : {}),
            ...(readerHolders !== undefined && readerHolders.length > 0
              ? { blocker_holders: readerHolders }
              : {}),
          });
        }
      }
    },
    recordWriterHold(holdMs: number, startedAtMs: number, owner: ConnectionOwner) {
      writerCount += 1;
      writerHoldSumMs += holdMs;
      writerHoldSumSqMs += holdMs * holdMs;
      if (holdMs > writerHoldMaxMs) writerHoldMaxMs = holdMs;
      if (holdMs > WRITER_HOLD_EXCEED_MS) {
        writerHoldOver100Ms += 1;
        pushExceeded({
          kind: "writer_hold",
          started_at_ms: startedAtMs,
          hold_ms: holdMs,
          owner_name: owner.name,
          owner_fiber_id: owner.fiberId,
          ...(owner.traceId !== undefined ? { owner_trace_id: owner.traceId } : {}),
        });
      }
    },
    recordReaderHold(holdMs: number, startedAtMs: number, owner: ConnectionOwner) {
      readerHoldCount += 1;
      if (holdMs > readerHoldMaxMs) readerHoldMaxMs = holdMs;
      if (holdMs > READER_HOLD_EXCEED_MS) {
        readerHoldOver100Ms += 1;
        pushExceeded({
          kind: "reader_hold",
          started_at_ms: startedAtMs,
          hold_ms: holdMs,
          owner_name: owner.name,
          owner_fiber_id: owner.fiberId,
          ...(owner.traceId !== undefined ? { owner_trace_id: owner.traceId } : {}),
        });
      }
    },
    recordWriterWorkerExec(ms: number) {
      writerWorkerExecSumMs += ms;
      if (ms > writerWorkerExecMaxMs) writerWorkerExecMaxMs = ms;
    },
    recordCheckpoint(sample: CheckpointSample) {
      const ms = Number(sample.durationNs) / 1_000_000;
      checkpointCount += 1;
      checkpointSumMs += ms;
      if (ms > checkpointMaxMs) checkpointMaxMs = ms;
      if (sample.busy > 0) checkpointBusyCount += 1;
    },
    takeSnapshot(): WriterWindowSnapshot | undefined {
      const endMs = nowWallMs();
      const exceeded = [
        ...exceededByKind.writer_hold,
        ...exceededByKind.reader_hold,
        ...exceededByKind.writer_wait,
        ...exceededByKind.reader_wait,
      ].sort((a, b) => entryMetric(b) - entryMetric(a));
      const hasData =
        writerAcquireCount > 0 ||
        writerCount > 0 ||
        writerLockWaitMaxMs > 0 ||
        readerCount > 0 ||
        readerHoldCount > 0 ||
        checkpointCount > 0 ||
        writerWorkerExecSumMs > 0 ||
        exceeded.length > 0;
      const snapshot: WriterWindowSnapshot = {
        startMs,
        endMs,
        writerAcquireCount,
        writerCount,
        writerHoldSumMs,
        writerHoldSumSqMs,
        writerHoldMaxMs,
        writerHoldOver100Ms,
        writerLockWaitMaxMs,
        writerLockWaitOver1000Ms,
        readerCount,
        readerHoldCount,
        readerHoldMaxMs,
        readerHoldOver100Ms,
        readerLockWaitMaxMs,
        readerLockWaitOver1000Ms,
        writerWorkerExecSumMs,
        writerWorkerExecMaxMs,
        checkpointCount,
        checkpointSumMs,
        checkpointMaxMs,
        checkpointBusyCount,
        exceeded,
        exceededTruncated,
        exceededTruncatedByKind: { ...exceededTruncatedByKind },
      };
      startMs = endMs;
      writerAcquireCount = 0;
      writerCount = 0;
      writerHoldSumMs = 0;
      writerHoldSumSqMs = 0;
      writerHoldMaxMs = 0;
      writerHoldOver100Ms = 0;
      writerLockWaitMaxMs = 0;
      writerLockWaitOver1000Ms = 0;
      readerCount = 0;
      readerHoldCount = 0;
      readerHoldMaxMs = 0;
      readerHoldOver100Ms = 0;
      readerLockWaitMaxMs = 0;
      readerLockWaitOver1000Ms = 0;
      writerWorkerExecSumMs = 0;
      writerWorkerExecMaxMs = 0;
      checkpointCount = 0;
      checkpointSumMs = 0;
      checkpointMaxMs = 0;
      checkpointBusyCount = 0;
      exceededByKind = {
        writer_hold: [],
        reader_hold: [],
        writer_wait: [],
        reader_wait: [],
      };
      exceededTruncatedByKind = {
        writer_hold: 0,
        reader_hold: 0,
        writer_wait: 0,
        reader_wait: 0,
      };
      exceededTruncated = 0;
      return hasData ? snapshot : undefined;
    },
  };
};

// Emits a root non-routine span (no db.system.name, no routine annotation) so every 10s window
// is retained regardless of routine sampling, capturing sub-10ms holds without span bloat.
const recordWriterWindow = Effect.fnUntraced(function* (
  snapshot: WriterWindowSnapshot,
  version: string,
) {
  if (!(yield* References.TracerEnabled)) return;
  const timingEnabled = yield* References.TracerTimingEnabled;
  const tracer = yield* Effect.tracer;
  const startTime = timingEnabled ? BigInt(snapshot.startMs) * 1_000_000n : 0n;
  const endTime = timingEnabled ? BigInt(snapshot.endMs) * 1_000_000n : 0n;
  const span = tracer.span({
    name: "sqlite.writer_window",
    parent: Option.none(),
    annotations: Context.empty(),
    links: [],
    startTime,
    kind: "internal",
    root: true,
    sampled: !LogLevel.isGreaterThan(yield* Tracer.MinimumTraceLevel, "Info"),
  });
  span.attribute("db.window.pid", process.pid);
  span.attribute("db.window.version", version);
  span.attribute("db.window.writer_acquire_count", snapshot.writerAcquireCount);
  span.attribute("db.window.writer_count", snapshot.writerCount);
  span.attribute("db.window.writer_hold_over_100ms", snapshot.writerHoldOver100Ms);
  span.attribute("db.window.writer_lock_wait_over_1000ms", snapshot.writerLockWaitOver1000Ms);
  span.attribute("db.window.reader_count", snapshot.readerCount);
  span.attribute("db.window.reader_hold_count", snapshot.readerHoldCount);
  span.attribute("db.window.reader_hold_over_100ms", snapshot.readerHoldOver100Ms);
  span.attribute("db.window.reader_lock_wait_over_1000ms", snapshot.readerLockWaitOver1000Ms);
  span.attribute("db.window.checkpoint_count", snapshot.checkpointCount);
  span.attribute("db.window.checkpoint_busy_count", snapshot.checkpointBusyCount);
  span.attribute("db.window.exceeded_truncated", snapshot.exceededTruncated);
  span.attribute(
    "db.window.exceeded_truncated.writer_hold",
    snapshot.exceededTruncatedByKind.writer_hold,
  );
  span.attribute(
    "db.window.exceeded_truncated.reader_hold",
    snapshot.exceededTruncatedByKind.reader_hold,
  );
  span.attribute(
    "db.window.exceeded_truncated.writer_wait",
    snapshot.exceededTruncatedByKind.writer_wait,
  );
  span.attribute(
    "db.window.exceeded_truncated.reader_wait",
    snapshot.exceededTruncatedByKind.reader_wait,
  );
  if (timingEnabled) {
    span.attribute("db.window.start_ms", snapshot.startMs);
    span.attribute("db.window.end_ms", snapshot.endMs);
    span.attribute("db.window.duration_ms", Math.max(0, snapshot.endMs - snapshot.startMs));
    span.attribute(
      "db.window.writer_hold_sum_ms",
      Math.round(snapshot.writerHoldSumMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.writer_hold_sum_sq_ms",
      Math.round(snapshot.writerHoldSumSqMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.writer_hold_max_ms",
      Math.round(snapshot.writerHoldMaxMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.writer_lock_wait_max_ms",
      Math.round(snapshot.writerLockWaitMaxMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.reader_hold_max_ms",
      Math.round(snapshot.readerHoldMaxMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.reader_lock_wait_max_ms",
      Math.round(snapshot.readerLockWaitMaxMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.writer_worker_exec_sum_ms",
      Math.round(snapshot.writerWorkerExecSumMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.writer_worker_exec_max_ms",
      Math.round(snapshot.writerWorkerExecMaxMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.checkpoint_sum_ms",
      Math.round(snapshot.checkpointSumMs * 1000) / 1000,
    );
    span.attribute(
      "db.window.checkpoint_max_ms",
      Math.round(snapshot.checkpointMaxMs * 1000) / 1000,
    );
    if (snapshot.exceeded.length > 0) {
      // oxlint-disable-next-line effecttsgo/global-json-in-effect -- primitive telemetry snapshot serialization
      span.attribute("db.window.exceeded_json", JSON.stringify(snapshot.exceeded));
    }
  }
  span.end(endTime, Exit.void);
});

const checkpointWorkerSource = `
const { parentPort, workerData } = require("node:worker_threads");
const { DatabaseSync } = require("node:sqlite");
let db;
let frames;
let passive;
let deadline;
let retryTimer;
let retryDelay = 0;
let lastAttempt = 0;
const check = (force, retry) => {
  if (db === undefined) {
    db = new DatabaseSync(workerData.filename);
    db.exec("PRAGMA busy_timeout = 15000;");
    // macOS requires F_FULLFSYNC to flush the drive cache.
    db.exec("PRAGMA checkpoint_fullfsync = " + (workerData.fullfsync ? "ON" : "OFF") + ";");
    frames = db.prepare("PRAGMA wal_checkpoint(NOOP)");
    passive = db.prepare("PRAGMA wal_checkpoint(PASSIVE)");
  }
  let state = frames.get();
  // While a reader pins the WAL, count new frames instead of retrying on every writer reply.
  if (state.log >= 0 && state.log < lastAttempt) lastAttempt = 0;
  const added = state.log - Math.max(state.checkpointed, lastAttempt);
  const attempted =
    added >= workerData.frames || ((force || retry) && state.log > state.checkpointed);
  if (attempted) {
    lastAttempt = state.log;
    const before = state;
    const startedAtMs = Date.now();
    const startedNs = process.hrtime.bigint();
    const result = passive.get();
    const durationNs = process.hrtime.bigint() - startedNs;
    state = frames.get();
    parentPort.postMessage({
      type: "checkpoint",
      startedAtMs,
      durationNs,
      force,
      retry,
      busy: result.busy,
      logBefore: before.log,
      checkpointedBefore: before.checkpointed,
      logAfter: state.log,
      checkpointedAfter: state.checkpointed,
    });
    if (state.log >= 0 && state.log < lastAttempt) lastAttempt = 0;
    clearTimeout(retryTimer);
    retryTimer = undefined;
    const backlog = state.log - state.checkpointed;
    // At the former writer threshold, drain even a small tail in a quiet gap so
    // the next writer can reset the WAL. A pinned reader still gets backoff.
    if (backlog >= workerData.frames ||
        (backlog > 0 && (result.busy || state.log >= workerData.resetTargetFrames))) {
      // Any movement counts, including a lower count after the WAL restarted.
      const progressed = state.checkpointed !== before.checkpointed;
      retryDelay =
        progressed || retryDelay === 0
          ? workerData.retryMinMs
          : Math.min(retryDelay * 2, workerData.retryMaxMs);
      retryTimer = setTimeout(() => run(false, true), retryDelay);
    } else retryDelay = 0;
  }
  const pending = state.busy || state.log > state.checkpointed;
  if (force || attempted || !pending) {
    clearTimeout(deadline);
    deadline = undefined;
  }
  // Retry even if a reader pinned frame zero and writes have stopped.
  if (pending) deadline ??= setTimeout(() => run(true), workerData.maxAgeMs);
  else {
    lastAttempt = 0;
    clearTimeout(retryTimer);
    retryTimer = undefined;
    retryDelay = 0;
  }
  parentPort.postMessage({ type: "checked", log: state.log, checkpointed: state.checkpointed });
};
const run = (force, retry = false) => {
  try {
    check(force, retry);
  } catch (error) {
    parentPort.postMessage({ type: "failed", message: String(error && error.message ? error.message : error) });
  }
};
parentPort.on("message", () => run(false));
`;

const sqliteVersion = () => {
  const db = new NodeSqlite.DatabaseSync(":memory:");
  try {
    return String(db.prepare("SELECT sqlite_version() AS version").get()?.version);
  } finally {
    db.close();
  }
};

// Returns the writer's per-statement notification, or undefined when the writer checkpoints alone.
const startCheckpointWorker = Effect.fnUntraced(function* (
  filename: string,
  onFailure: () => void,
  onCheckpoint?: (sample: CheckpointSample) => void,
  onChecked?: (sample: CheckpointChecked) => void,
) {
  const warn = (reason: string) =>
    Effect.logWarning("SQLite checkpoint worker unavailable; the writer checkpoints its own WAL", {
      reason,
    });
  const version = sqliteVersion();
  const [major = 0, minor = 0] = version.split(".").map(Number);
  // Older SQLite treats NOOP as PASSIVE, so counting frames would checkpoint on every write.
  if (major < 3 || (major === 3 && minor < 51)) {
    yield* warn(`SQLite ${version} has no NOOP checkpoint`);
    return undefined;
  }
  const env = yield* HostProcess.Environment;
  const fullfsync = checkpointFullfsync(env.T3_SQLITE_CHECKPOINT_FULLFSYNC);
  const maxAgeMs = checkpointMaxAgeMs(env.T3_SQLITE_CHECKPOINT_MAX_AGE_MS);
  const started = Result.try(
    () =>
      new NodeWorkerThreads.Worker(checkpointWorkerSource, {
        eval: true,
        workerData: {
          filename,
          frames: CHECKPOINT_FRAMES,
          resetTargetFrames: WAL_RESET_TARGET_FRAMES,
          maxAgeMs,
          retryMinMs: CHECKPOINT_RETRY_MIN_MS,
          retryMaxMs: CHECKPOINT_RETRY_MAX_MS,
          fullfsync,
        },
      }),
  );
  if (Result.isFailure(started)) {
    yield* warn(String(started.failure));
    return undefined;
  }
  const worker = started.success;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  let stopped = false;
  const stop = (reason: string) => {
    if (stopped) return;
    stopped = true;
    void worker.terminate();
    onFailure();
    runFork(warn(reason));
  };
  worker.on(
    "message",
    (
      message:
        | CheckpointSample
        | CheckpointChecked
        | { readonly type?: unknown; readonly message?: unknown },
    ) => {
      if (message?.type === "checkpoint") {
        const sample = message as CheckpointSample;
        onCheckpoint?.(sample);
        runFork(recordCheckpoint(sample, fullfsync));
      } else if (message?.type === "checked") {
        onChecked?.(message as CheckpointChecked);
      } else if (message && "message" in message && message.type === "failed") {
        stop(String(message.message));
      }
    },
  );
  worker.on("error", (cause) => stop(cause.message));
  worker.on("exit", (code) => stop(`exited with code ${code}`));
  // Attaching the "message" listener starts and re-refs the worker port, so unref after listeners are registered.
  worker.unref();
  yield* Effect.addFinalizer(() =>
    Effect.promise(() => {
      stopped = true;
      return worker.terminate();
    }),
  );
  let scheduled = false;
  return () => {
    if (stopped || scheduled) return;
    scheduled = true;
    // Writes in the window share one check, which also runs after the last write.
    // oxlint-disable-next-line effecttsgo/global-timers -- Called from the writer's reply callback, outside a fiber.
    setTimeout(() => {
      scheduled = false;
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
      if (!stopped) worker.postMessage(0);
    }, CHECKPOINT_NOTIFY_MS);
  };
});

const make = Effect.fn("makeWithDatabase")(function* (
  options: SqliteClientConfig,
): Effect.fn.Return<Client.SqlClient, SqlError, Scope.Scope | Reactivity.Reactivity> {
  yield* checkNodeSqliteCompat();

  const baseCompiler = Statement.makeCompilerSqlite();
  // Set once the archive connection is opened: an archive without the threads table reads live only.
  const overlayState = { archiveHasThreads: true };
  const compiler = options.archiveOverlay
    ? overlayCompiler(baseCompiler, overlayState)
    : baseCompiler;
  const isFileDatabase = options.filename !== ":memory:" && options.filename !== "";

  const makeConnection = Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const db = yield* Effect.try({
      try: () =>
        new NodeSqlite.DatabaseSync(options.filename, {
          readOnly: options.readonly ?? false,
          allowExtension: false,
        }),
      catch: (cause) =>
        new SqlError({
          reason: classifyError(cause, "Failed to open database", "open"),
        }),
    });
    if (options.archiveOverlay) {
      const overlay = options.archiveOverlay;
      yield* Effect.try({
        try: () => {
          try {
            db.exec(attachLiveSql(overlay.liveFilename));
            overlayState.archiveHasThreads =
              db
                .prepare(
                  `SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='${THREADS_TABLE}' LIMIT 1`,
                )
                .get() !== undefined;
          } catch (error) {
            db.close();
            throw error;
          }
        },
        catch: (cause) =>
          new SqlError({
            reason: classifyError(cause, "Failed to attach live database", "open"),
          }),
      });
    }
    yield* Scope.addFinalizer(
      scope,
      Effect.try({
        try: () => db.close(),
        catch: (cause) =>
          new SqlError({
            reason: classifyError(cause, "Failed to close database", "close"),
          }),
      }).pipe(Effect.orDie),
    );
    const statementReaderCache = new WeakMap<NodeSqlite.StatementSync, boolean>();
    const hasRows = (statement: NodeSqlite.StatementSync): boolean => {
      const cached = statementReaderCache.get(statement);
      if (cached !== undefined) {
        return cached;
      }
      const value = statement.columns().length > 0 || incrementalVacuum.test(statement.sourceSQL);
      statementReaderCache.set(statement, value);
      return value;
    };

    const prepare = (sql: string) =>
      Effect.try({
        try: () => db.prepare(sql),
        catch: (cause) =>
          new SqlError({
            reason: classifyError(cause, "Failed to prepare statement", "prepare"),
          }),
      });

    const prepareCache = yield* Cache.makeWith(prepare, {
      capacity: 200,
      // A transient prepare failure must not outlive the lock or missing schema.
      timeToLive: (exit) => (Exit.isSuccess(exit) ? Duration.minutes(10) : Duration.zero),
    });

    const statementFor = (sql: string, params: ReadonlyArray<unknown>) =>
      hasLargeBinding(params) ? prepare(sql) : Cache.get(prepareCache, sql);

    const runStatement = (
      statement: NodeSqlite.StatementSync,
      params: ReadonlyArray<unknown>,
      mode: "rows" | "raw" | "values" = "rows",
    ) =>
      Effect.withFiber<ReadonlyArray<any>, SqlError>((fiber) => {
        let arrays = false;
        let result: Exit.Exit<ReadonlyArray<unknown>, SqlError>;
        try {
          statement.setReadBigInts(Boolean(Context.get(fiber.context, Client.SafeIntegers)));
          if (hasRows(statement)) {
            arrays = mode === "values";
            if (arrays) statement.setReturnArrays(true);
            result = Exit.succeed(statement.all(...(params as any)));
          } else {
            // `run` reports the connection's last insert rowid even for BEGIN. One above 2^53
            // throws on conversion after the statement already took effect, so a discarded
            // result is read as BigInt.
            if (mode !== "raw") statement.setReadBigInts(true);
            const value = statement.run(...(params as any));
            result = Exit.succeed(
              mode === "raw" ? (value as unknown as ReadonlyArray<unknown>) : [],
            );
          }
        } catch (cause) {
          result = Exit.fail(
            new SqlError({
              reason: classifyError(cause, "Failed to execute statement", "execute"),
            }),
          );
        }
        if (arrays) {
          try {
            statement.setReturnArrays(false);
          } catch (cause) {
            return Exit.die(
              new SqlError({
                reason: classifyError(
                  cause,
                  "Failed to reset statement result mode",
                  "resetResultMode",
                ),
              }),
            );
          }
        }
        return result;
      });

    const run = (sql: string, params: ReadonlyArray<unknown>, raw = false) =>
      Effect.flatMap(statementFor(sql, params), (statement) =>
        runStatement(statement, params, raw ? "raw" : "rows"),
      );
    const runValues = (sql: string, params: ReadonlyArray<unknown>) =>
      Effect.flatMap(statementFor(sql, params), (statement) =>
        runStatement(statement, params, "values"),
      );

    return identity<Connection>({
      execute(sql, params, rowTransform) {
        return rowTransform ? Effect.map(run(sql, params), rowTransform) : run(sql, params);
      },
      executeRaw(sql, params) {
        return run(sql, params, true);
      },
      executeValues(sql, params) {
        return runValues(sql, params);
      },
      executeValuesUnprepared(sql, params) {
        return Effect.flatMap(prepare(sql), (statement) =>
          runStatement(statement, params ?? [], "values"),
        );
      },
      executeUnprepared(sql, params, rowTransform) {
        const effect = prepare(sql).pipe(
          Effect.flatMap((statement) => runStatement(statement, params ?? [])),
        );
        return rowTransform ? Effect.map(effect, rowTransform) : effect;
      },
      executeStream(_sql, _params) {
        return Stream.die(new UnsupportedNodeSqliteOperationError());
      },
    });
  });

  const env = yield* HostProcess.Environment;
  const telemetryIntervalMs = isFileDatabase ? statsWindowMs(env.T3_SQLITE_STATS_WINDOW_MS) : 0;
  const healthEnabled =
    isFileDatabase &&
    options.writerWorker === true &&
    !options.readonly &&
    env.T3_ADMISSION_CONTROL_ENABLED !== "0";
  const windowIntervalMs = telemetryIntervalMs || (healthEnabled ? STATS_WINDOW_DEFAULT_MS : 0);
  const windowVersion = env.T3CODE_VERSION ?? env.npm_package_version ?? "unknown";
  const writerWindow =
    windowIntervalMs > 0 ? makeWriterWindowAccumulator(windowVersion) : undefined;
  let uncheckpointedFrames = 0;
  let healthWindowStart = nowWallMs();
  let healthHeldMs = 0;
  let healthActiveSince: number | undefined;
  let healthMaxWaitMs = 0;
  const healthAcquire = (at: number, wait: number) => {
    if (!healthEnabled) return;
    healthActiveSince = at;
    healthMaxWaitMs = Math.max(healthMaxWaitMs, wait);
  };
  const healthRelease = (at: number) => {
    if (!healthEnabled) return;
    if (healthActiveSince !== undefined) healthHeldMs += Math.max(0, at - healthActiveSince);
    healthActiveSince = undefined;
  };
  if (writerWindow !== undefined) {
    let lastHealth = { writerUtilization: 0, maxLockWaitMs: 0 };
    let cachedWalBytes = 0;
    let walCheckedAt = 0;
    const source = (): SqliteHealthSnapshot => {
      const now = nowWallMs();
      if (now - walCheckedAt >= 1_000 || now < walCheckedAt) {
        try {
          cachedWalBytes = NodeFS.statSync(`${NodeFS.realpathSync(options.filename)}-wal`).size;
        } catch (error) {
          if ((error as NodeJS.ErrnoException).code === "ENOENT") cachedWalBytes = 0;
        }
        walCheckedAt = now;
      }
      return { walBytes: cachedWalBytes, uncheckpointedFrames, ...lastHealth };
    };
    if (healthEnabled) healthSource = source;
    const runFork = Effect.runForkWith(yield* Effect.context<never>());
    const flushWindow = () => {
      const now = nowWallMs();
      const activeMs = healthActiveSince === undefined ? 0 : Math.max(0, now - healthActiveSince);
      lastHealth = {
        writerUtilization: Math.min(
          1,
          (healthHeldMs + activeMs) / Math.max(1, now - healthWindowStart),
        ),
        maxLockWaitMs: healthMaxWaitMs,
      };
      healthWindowStart = now;
      healthHeldMs = 0;
      healthMaxWaitMs = 0;
      if (healthActiveSince !== undefined) healthActiveSince = now;
      const snapshot = writerWindow.takeSnapshot();
      if (snapshot !== undefined && telemetryIntervalMs > 0) {
        runFork(recordWriterWindow(snapshot, writerWindow.version));
      }
    };
    // oxlint-disable-next-line effecttsgo/global-timers-in-effect -- periodic unref'd telemetry flush must not keep process alive
    const timer = setInterval(flushWindow, windowIntervalMs);
    timer.unref();
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        clearInterval(timer);
        flushWindow();
        if (healthSource === source) healthSource = undefined;
      }),
    );
  }

  const semaphore = yield* Semaphore.make(1);
  const writerWorker = options.writerWorker === true && isFileDatabase;
  let checkpointAfterWrite: (() => void) | undefined;
  const writerConnection: Effect.Effect<Connection, SqlError> = writerWorker
    ? yield* makeWorkerConnection({
        filename: options.filename,
        role: "writer",
        readOnly: options.readonly ?? false,
        onReply: () => checkpointAfterWrite?.(),
        ...(writerWindow !== undefined
          ? { onWorkerExec: (ms: number) => writerWindow.recordWriterWorkerExec(ms) }
          : {}),
      })
    : Effect.succeed(yield* makeConnection);
  // Opening now fails the layer for a file that is not a database, not its first query.
  const opened = yield* writerConnection;
  // Started after the writer, so it stops first and the writer's close can checkpoint.
  if (writerWorker && options.readonly !== true) {
    const runFork = Effect.runForkWith(yield* Effect.context<never>());
    // Serialize both changes with transactions and with each other, including an
    // asynchronous worker startup failure while the first PRAGMA is in flight.
    let failed = false;
    const configureCheckpoint = semaphore.withPermits(1)(
      Effect.suspend(() =>
        opened.executeUnprepared(
          `PRAGMA wal_autocheckpoint = ${failed ? WAL_RESET_TARGET_FRAMES : 0}`,
          [],
          undefined,
        ),
      ),
    );
    checkpointAfterWrite = yield* startCheckpointWorker(
      options.filename,
      () => {
        failed = true;
        runFork(
          configureCheckpoint.pipe(
            Effect.catch((cause) =>
              Effect.logError("Failed to restore SQLite writer checkpoints", { cause }),
            ),
          ),
        );
      },
      (sample) => {
        writerWindow?.recordCheckpoint(sample);
        if (healthEnabled)
          uncheckpointedFrames = Math.max(0, sample.logAfter - sample.checkpointedAfter);
      },
      (sample) => {
        if (healthEnabled) uncheckpointedFrames = Math.max(0, sample.log - sample.checkpointed);
      },
    );
    if (checkpointAfterWrite !== undefined) yield* configureCheckpoint;
  }
  const readerPool = { unavailable: false };
  const configuredReaderPoolSize = readerPoolSize(env.T3_SQLITE_READER_POOL_SIZE);
  const readers =
    options.readerWorker && isFileDatabase
      ? yield* Effect.forEach(Array.from({ length: configuredReaderPoolSize }), () =>
          Effect.map(
            Effect.all([
              makeReader(
                options.filename,
                readerPool,
                options.readerTuning,
                options.archiveOverlay?.liveFilename,
              ),
              Semaphore.make(1),
            ]),
            ([acquire, lock]) => ({
              acquire,
              lock,
              claimed: false,
              owner: undefined as ConnectionOwner | undefined,
            }),
          ),
        )
      : [];
  // One permit per slot, so a queued read waits for any reader, not one it picked while all were busy.
  const readerAdmission = yield* Semaphore.make(readers.length);

  interface Target {
    readonly name: Acquired["connection"];
    readonly lock: Semaphore.Semaphore;
    readonly connection: Connection;
    readonly readerHolders?: ReadonlyArray<string> | undefined;
  }
  const writer = Effect.map(writerConnection, (connection): Target => ({
    name: "writer",
    lock: semaphore,
    connection,
  }));
  let activeWriter: ConnectionOwner | undefined;
  // Callers must run route uninterruptibly and pass `claimed` a finalizer that runs `release` once.
  // Waits use the caller's `restore`, not readOnly's, which may have been captured outside a mask.
  const route = (
    claimed: (release: Effect.Effect<void>) => Effect.Effect<void>,
    restore: typeof Effect.interruptible,
  ) =>
    Effect.withFiber((fiber): Effect.Effect<Target, SqlError> => {
      if (readers.length === 0 || readerPool.unavailable || !Context.get(fiber.context, ReadOnly)) {
        return writer;
      }
      const readerHolders = readers.every((slot) => slot.claimed)
        ? readers.map((slot) => slot.owner?.name ?? "unknown")
        : undefined;
      const claim = Effect.andThen(
        restore(readerAdmission.take(1)),
        Effect.suspend(() => {
          // Holding a permit leaves a slot idle; the lowest wins, so idle slots never start a worker.
          const reader = readers.find((slot) => !slot.claimed)!;
          reader.claimed = true;
          reader.owner = connectionOwner(fiber);
          const release = Effect.andThen(
            Effect.sync(() => {
              reader.claimed = false;
              reader.owner = undefined;
            }),
            readerAdmission.release(1),
          );
          return Effect.as(claimed(release), reader);
        }),
      );
      return Effect.flatMap(
        // A scheduler yield after taking the permit must not precede its release finalizer.
        Effect.provideService(claim, Scheduler.PreventSchedulerYield, true),
        (reader) =>
          Effect.flatMap(
            Effect.provideService(reader.acquire, ReadOnly, restore),
            (readerConnection) =>
              readerConnection === undefined
                ? writer
                : Effect.succeed<Target>({
                    name: "reader",
                    lock: reader.lock,
                    connection: readerConnection,
                    readerHolders,
                  }),
          ),
      );
    });

  const acquired = (
    target: Pick<Target, "name" | "readerHolders">,
    clock: Clock.Clock,
    start: bigint,
  ): Acquired => ({
    connection: target.name,
    lockWaitMs: Number((clock.monotonicTimeNanosUnsafe() - start) / 1000n) / 1000,
    readerHolders: target.readerHolders,
  });

  const annotateHeld = (
    span: Tracer.AnySpan | undefined,
    clock: Clock.Clock,
    since: bigint,
    isWriter: boolean,
    heldAtEpochMs: number,
    owner: ConnectionOwner | undefined,
  ) => {
    const holdMs = Number((clock.monotonicTimeNanosUnsafe() - since) / 1000n) / 1000;
    if (isWriter) healthRelease(clock.currentTimeMillisUnsafe());
    if (writerWindow !== undefined) {
      const resolvedOwner = owner ?? { fiberId: -1, name: "untraced" };
      if (isWriter) {
        writerWindow.recordWriterHold(holdMs, heldAtEpochMs, resolvedOwner);
      } else {
        writerWindow.recordReaderHold(holdMs, heldAtEpochMs, resolvedOwner);
      }
    }
    if (span?._tag !== "Span") return;
    span.attribute("db.hold_ms", holdMs);
  };

  const borrower: Borrower = (use) =>
    Effect.uninterruptibleMask((restore) => {
      let release: Effect.Effect<void> = Effect.void;
      const claimed = (next: Effect.Effect<void>) =>
        Effect.sync(() => {
          release = next;
        });
      // Started before routing, so lock wait includes waiting for reader admission.
      return Effect.withFiber((fiber) => {
        const clock = fiber.getRef(Clock.Clock);
        const start = clock.monotonicTimeNanosUnsafe();
        const waitStartedAtMs = clock.currentTimeMillisUnsafe();
        return Effect.flatMap(route(claimed, restore), (target) =>
          restore(borrowTarget(target, use, start, waitStartedAtMs)),
        );
      }).pipe(Effect.ensuring(Effect.suspend(() => release)));
    });
  const borrowTarget = <A, E, R>(
    target: Target,
    use: (connection: Connection) => Effect.Effect<A, E, R>,
    start: bigint,
    waitStartedAtMs: number,
  ): Effect.Effect<A, E, R> =>
    Effect.withFiber((fiber) => {
      const clock = fiber.getRef(Clock.Clock);
      const ownerAtWaitStart = target.name === "writer" ? activeWriter : undefined;
      const owner = connectionOwner(fiber);
      const useConnection = Effect.suspend(() => {
        if (target.name === "writer") activeWriter = owner;
        const info = acquired(target, clock, start);
        if (target.name === "writer")
          healthAcquire(clock.currentTimeMillisUnsafe(), info.lockWaitMs);
        if (writerWindow !== undefined) {
          writerWindow.recordLockWait(
            target.name,
            info.lockWaitMs,
            waitStartedAtMs,
            owner,
            ownerAtWaitStart,
            info.readerHolders,
          );
        }
        if (
          fiber.getRef(References.TracerEnabled) &&
          fiber.getRef(Statement.SpanPropagationEnabled)
        ) {
          annotateAcquired(fiber, info, ownerAtWaitStart);
        }
        const span = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
        const heldSince = clock.monotonicTimeNanosUnsafe();
        const heldAtEpochMs = clock.currentTimeMillisUnsafe();
        return Effect.ensuring(
          use(target.connection),
          Effect.sync(() =>
            annotateHeld(span, clock, heldSince, target.name === "writer", heldAtEpochMs, owner),
          ),
        );
      });
      const useOwnedConnection =
        target.name === "writer"
          ? Effect.onExit(useConnection, () =>
              Effect.sync(() => {
                if (activeWriter === owner) activeWriter = undefined;
              }),
            )
          : useConnection;
      return target.lock.withPermits(1)(useOwnedConnection);
    });
  const claimedUntilScopeCloses = (release: Effect.Effect<void>) =>
    Effect.withFiber((fiber) =>
      Scope.addFinalizer(Context.getUnsafe(fiber.context, Scope.Scope), release),
    );
  // Started before routing, so lock wait includes waiting for reader admission.
  const transactionAcquirer = Effect.uninterruptibleMask((maskRestore) =>
    Effect.withFiber((fiber) => {
      const startClock = fiber.getRef(Clock.Clock);
      const start = startClock.monotonicTimeNanosUnsafe();
      const waitStartedAtMs = startClock.currentTimeMillisUnsafe();
      const pending = fiber.getRef(TransactionAcquire);
      const restore = pending?.restore ?? maskRestore;
      return Effect.flatMap(route(claimedUntilScopeCloses, restore), (target) => {
        const scope = Context.getUnsafe(fiber.context, Scope.Scope);
        const clock = fiber.getRef(Clock.Clock);
        const ownerAtWaitStart = target.name === "writer" ? activeWriter : undefined;
        const owner = connectionOwner(fiber);
        const span = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
        const acquire = Effect.tap(restore(target.lock.take(1)), () => {
          const heldSince = clock.monotonicTimeNanosUnsafe();
          const heldAtEpochMs = clock.currentTimeMillisUnsafe();
          if (target.name === "writer") activeWriter = owner;
          const info = acquired(target, clock, start);
          if (target.name === "writer") healthAcquire(heldAtEpochMs, info.lockWaitMs);
          if (writerWindow !== undefined) {
            writerWindow.recordLockWait(
              target.name,
              info.lockWaitMs,
              waitStartedAtMs,
              owner,
              ownerAtWaitStart,
              info.readerHolders,
            );
          }
          if (pending !== undefined) {
            pending.acquired = info;
            pending.ownerAtWaitStart = ownerAtWaitStart;
          }
          return Scope.addFinalizer(
            scope,
            Effect.sync(() => {
              if (target.name === "writer" && activeWriter === owner) activeWriter = undefined;
              annotateHeld(span, clock, heldSince, target.name === "writer", heldAtEpochMs, owner);
            }).pipe(Effect.andThen(target.lock.release(1))),
          );
        });
        return Effect.as(
          // A scheduler yield after taking the permit must not precede its release finalizer.
          Effect.provideService(acquire, Scheduler.PreventSchedulerYield, true),
          target.connection,
        );
      });
    }),
  );

  const isNoTransactionError = (error: SqlError): boolean => {
    const cause = error.reason.cause;
    const message =
      typeof cause === "string"
        ? cause
        : Predicate.hasProperty(cause, "message") && typeof cause.message === "string"
          ? cause.message
          : "";
    return /no transaction is active/i.test(message);
  };

  const client = yield* Client.make({
    driver: "node:sqlite",
    acquirer: transactionAcquirer,
    borrower,
    compiler,
    transactionAcquirer,
    // BEGIN IMMEDIATE avoids read-then-write SQLITE_BUSY_SNAPSHOT, which busy_timeout cannot resolve.
    beginTransaction: options.readonly === true ? "BEGIN" : "BEGIN IMMEDIATE",
    onCommitFailure: (conn) =>
      Effect.catchIf(
        conn.executeUnprepared("ROLLBACK", [], undefined),
        isNoTransactionError,
        () => Effect.void,
      ).pipe(Effect.asVoid),
    spanAttributes: [
      ...(options.spanAttributes ? Object.entries(options.spanAttributes) : []),
      [ATTR_DB_SYSTEM_NAME, "sqlite"],
    ],
  });
  if (writerWorker && !options.readonly) workerClients.add(client);
  const withTransaction = client.withTransaction;
  return Object.assign(client, {
    withTransaction: <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.uninterruptibleMask((restore) => {
        // SqlClient masks setup; acquisition must preserve the caller's interruptibility.
        const pending: {
          acquired?: Acquired;
          ownerAtWaitStart: ConnectionOwner | undefined;
          restore: typeof Effect.interruptible | undefined;
        } = {
          ownerAtWaitStart: undefined,
          restore,
        };
        const body = Effect.withFiber<A, E, R>((fiber) => {
          annotateAcquired(fiber, pending.acquired, pending.ownerAtWaitStart);
          pending.restore = undefined;
          return effect;
        });
        return restore(
          withTransaction(body).pipe(Effect.provideService(TransactionAcquire, pending)),
        );
      }),
  });
});

export const layer = (config: SqliteClientConfig): Layer.Layer<Client.SqlClient, SqlError> =>
  Layer.effect(Client.SqlClient, make(config)).pipe(Layer.provide(Reactivity.layer));
