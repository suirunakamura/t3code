// Transparent read fallback to an archive database made by `t3 archive` (see DatabaseArchive.ts).
// Opt-in: T3_SQLITE_ARCHIVE_PATH must name an existing file, otherwise nothing here runs and the
// store behaves exactly as before. The archive is opened read-only and is never written.
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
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

const threadPresent = (sql: SqlClient.SqlClient, threadId: string) =>
  sql<{ readonly present: number }>`
    SELECT 1 AS present FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId} LIMIT 1
  `.pipe(Effect.map((rows) => rows.length > 0));

/**
 * Routes a thread-keyed read: the live database answers unless it has no such thread and the
 * archive has it. Any error while probing keeps the live database as the answer, so the archive
 * can only add history, never hide or replace a live thread.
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
      const inLive = yield* threadPresent(live, threadId).pipe(Effect.orElseSucceed(() => true));
      if (inLive) return yield* liveMethod(...args);
      const inArchive = yield* threadPresent(archive, threadId).pipe(
        Effect.orElseSucceed(() => false),
      );
      return yield* (inArchive ? archiveMethod : liveMethod)(...args);
    });
