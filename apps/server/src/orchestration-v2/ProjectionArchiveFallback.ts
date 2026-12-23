// Transparent read fallback to an archive database made by `t3 archive` (see DatabaseArchive.ts).
// Opt-in: T3_SQLITE_ARCHIVE_PATH must name an existing file, otherwise nothing here runs and the
// store behaves exactly as before. The archive is opened read-only and is never written.
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Startup-time existence probe of an optional file; Effect's FileSystem would add a service requirement to the shared layer.
import * as NodeFS from "node:fs";

export const ARCHIVE_PATH_ENV = "T3_SQLITE_ARCHIVE_PATH";

/** The archive file to read from, or null when unset or absent (fail-safe: old behaviour). */
export const resolveArchivePath = (): string | null => {
  const configured = process.env[ARCHIVE_PATH_ENV]?.trim();
  if (configured === undefined || configured === "") return null;
  try {
    return NodeFS.statSync(configured).isFile() ? configured : null;
  } catch {
    return null;
  }
};

// Phase 1-B keeps the thread's meta row in the live database and moves only heavy child rows, so
// "the live database has the thread" is not the test; "the live database has its history" is.
const hasHistory = (sql: SqlClient.SqlClient, threadId: string) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present WHERE
      EXISTS (SELECT 1 FROM orchestration_v2_projection_runs WHERE thread_id = ${threadId})
      OR EXISTS (SELECT 1 FROM orchestration_v2_projection_turn_items WHERE thread_id = ${threadId})
      OR EXISTS (SELECT 1 FROM orchestration_v2_projection_messages WHERE thread_id = ${threadId})
  `.pipe(Effect.map((rows) => rows.length > 0));

const archiveHolds = (sql: SqlClient.SqlClient, threadId: string) =>
  hasHistory(sql, threadId).pipe(
    Effect.flatMap((history) =>
      history
        ? Effect.succeed(true)
        : sql<{ readonly present: number }>`
            SELECT 1 AS present FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId} LIMIT 1
          `.pipe(Effect.map((rows) => rows.length > 0)),
    ),
  );

/**
 * Routes a thread-keyed read: the live database answers unless it holds no history rows for the
 * thread and the archive holds some (or the thread's row). Probe errors keep the live answer, and
 * an error from the archive read itself (missing index, damaged page) falls back to the live
 * answer with a warning, so the archive can only add history, never break a read.
 */
export const makeArchiveRouter =
  (live: SqlClient.SqlClient, archive: SqlClient.SqlClient) =>
  <Args extends ReadonlyArray<unknown>, A, E, R>(
    liveMethod: (...args: Args) => Effect.Effect<A, E, R>,
    archiveMethod: (...args: Args) => Effect.Effect<A, E, R>,
    threadOf: (...args: Args) => string,
  ) =>
  (...args: Args): Effect.Effect<A, E, R> =>
    Effect.gen(function* () {
      const threadId = threadOf(...args);
      const inLive = yield* hasHistory(live, threadId).pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => true),
      );
      if (inLive) return yield* liveMethod(...args);
      const inArchive = yield* archiveHolds(archive, threadId).pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => false),
      );
      if (!inArchive) return yield* liveMethod(...args);
      return yield* archiveMethod(...args).pipe(
        Effect.catch((error) =>
          Effect.logWarning("archive read failed; using live database", {
            threadId,
            error: String(error),
          }).pipe(Effect.andThen(liveMethod(...args))),
        ),
      );
    });
