import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect has no hard-link call; link(2) fails instead of overwriting.
import * as NodeFSP from "node:fs/promises";

import { rebuildMessageSearch } from "../orchestration-v2/messageSearchIndex.ts";

export class DatabaseArchiveError extends Schema.TaggedError<DatabaseArchiveError>()(
  "DatabaseArchiveError",
  { path: Schema.String, reason: Schema.String },
) {
  override get message() {
    return `Archiving old threads failed: ${this.reason}`;
  }
}

export type ArchiveOptions = {
  readonly olderThanDays: number;
  /** Destination for the archive. Never overwritten. */
  readonly archivePath: string;
  readonly apply: boolean;
  readonly nowMillis: number;
};

export type ArchiveReport = {
  readonly cutoff: string;
  readonly candidateThreadIds: ReadonlyArray<string>;
  /** Candidates left out because a reference ties them to a thread that stays. */
  readonly excluded: ReadonlyArray<{ readonly threadId: string; readonly reason: string }>;
  readonly selectedThreadIds: ReadonlyArray<string>;
  readonly tableRows: ReadonlyArray<{ readonly table: string; readonly rows: number }>;
  readonly applied: boolean;
};

// Same set as ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES in @t3tools/contracts.
const ACTIVE_RUN_STATUSES = ["preparing", "queued", "starting", "running", "waiting"] as const;
const PROMPT_EVENT_TYPES = ["subagent.updated", "turn-item.updated"] as const;
const SELECTED = "temp._archive_selected_threads";

const quote = (identifier: string) => `"${identifier.replaceAll('"', '""')}"`;

// Columns that name another T3 thread. Provider thread ids are a different id space.
const isThreadReference = (column: string) =>
  /(^|_)thread_id$/.test(column) && !/provider_thread_id$/.test(column);

type ThreadTable = {
  readonly table: string;
  readonly references: ReadonlyArray<string>;
};

const readThreadTables = Effect.fn("DatabaseArchive.readThreadTables")(function* (
  sql: SqlClient.SqlClient,
) {
  const columns = yield* sql<{ readonly tbl: string; readonly col: string }>`
    SELECT m.name AS tbl, p.name AS col
    FROM sqlite_master AS m, pragma_table_info(m.name) AS p
    WHERE m.type = 'table'
      AND m.name NOT LIKE 'sqlite_%'
      AND m.sql NOT LIKE 'CREATE VIRTUAL%'
    ORDER BY m.name, p.cid
  `;
  const byTable = new Map<string, string[]>();
  for (const { tbl, col } of columns) {
    if (!isThreadReference(col)) continue;
    byTable.set(tbl, [...(byTable.get(tbl) ?? []), col]);
  }
  return [...byTable].map(([table, references]): ThreadTable => ({ table, references }));
});

const rowFilter = (table: ThreadTable) =>
  table.table === "orchestration_events"
    ? `(aggregate_kind = 'thread' AND stream_id IN (SELECT thread_id FROM ${SELECTED}))`
    : table.references
        .map((column) => `${quote(column)} IN (SELECT thread_id FROM ${SELECTED})`)
        .join(" OR ");

class Components {
  private readonly parent = new Map<string, string>();
  find(key: string): string {
    const parent = this.parent.get(key);
    if (parent === undefined || parent === key) {
      this.parent.set(key, key);
      return key;
    }
    const root = this.find(parent);
    this.parent.set(key, root);
    return root;
  }
  union(a: string, b: string) {
    this.parent.set(this.find(a), this.find(b));
  }
}

/**
 * Threads that stay when the others leave: `plan` unions every reference between threads (columns
 * ending in `thread_id`, and `promptSequence` anchors across event streams) and drops a candidate
 * whose group reaches any thread that is not itself a candidate. Unknown ids fail closed.
 */
const plan = Effect.fn("DatabaseArchive.plan")(function* (
  sql: SqlClient.SqlClient,
  cutoff: string,
) {
  const blocking = ACTIVE_RUN_STATUSES;
  const candidates = yield* sql<{ readonly thread_id: string }>`
    SELECT thread.thread_id
    FROM orchestration_v2_projection_threads AS thread
    WHERE thread.deleted_at IS NULL
      AND thread.updated_at < ${cutoff}
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS run
        WHERE run.thread_id = thread.thread_id AND run.status IN ${sql.in(blocking)}
      )
    ORDER BY thread.thread_id
  `;
  const candidateIds = new Set(candidates.map((row) => row.thread_id));
  const components = new Components();
  const tables = yield* readThreadTables(sql);
  for (const { table, references } of tables) {
    const owner = references.includes("thread_id") ? "thread_id" : references[0];
    if (owner === undefined) continue;
    for (const other of references) {
      if (other === owner) continue;
      const edges = yield* sql.unsafe<{ readonly a: string; readonly b: string }>(
        `SELECT DISTINCT ${quote(owner)} AS a, ${quote(other)} AS b FROM ${quote(table)}
         WHERE ${quote(owner)} IS NOT NULL AND ${quote(other)} IS NOT NULL
           AND ${quote(owner)} <> ${quote(other)}`,
      );
      for (const { a, b } of edges) components.union(a, b);
    }
  }
  // An archived turn must carry the anchor row its prompt borrows, so both streams move together.
  const anchorEdges = yield* sql<{ readonly a: string; readonly b: string }>`
    SELECT DISTINCT
      CASE referrer.aggregate_kind WHEN 'thread' THEN referrer.stream_id
        ELSE referrer.aggregate_kind || ':' || referrer.stream_id END AS a,
      CASE anchor.aggregate_kind WHEN 'thread' THEN anchor.stream_id
        ELSE anchor.aggregate_kind || ':' || anchor.stream_id END AS b
    FROM orchestration_events AS referrer
    JOIN orchestration_events AS anchor
      ON anchor.sequence = json_extract(referrer.payload_json, '$.promptSequence')
    WHERE referrer.event_type IN ${sql.in(PROMPT_EVENT_TYPES)}
      AND json_type(referrer.payload_json, '$.promptSequence') = 'integer'
      AND (referrer.aggregate_kind <> anchor.aggregate_kind OR referrer.stream_id <> anchor.stream_id)
  `;
  for (const { a, b } of anchorEdges) components.union(a, b);

  // Any member of a group that is not a candidate (retained, deleted, unknown, or a non-thread
  // stream) keeps the whole group.
  const blockedRoots = new Set<string>();
  const members = new Map<string, string[]>();
  const nodes = new Set<string>([...candidateIds]);
  for (const { a, b } of anchorEdges) (nodes.add(a), nodes.add(b));
  for (const { table, references } of tables) {
    const owner = references.includes("thread_id") ? "thread_id" : references[0];
    if (owner === undefined || references.length < 2) continue;
    for (const column of references) {
      const rows = yield* sql.unsafe<{ readonly id: string }>(
        `SELECT DISTINCT ${quote(column)} AS id FROM ${quote(table)} WHERE ${quote(column)} IS NOT NULL`,
      );
      for (const { id } of rows) nodes.add(id);
    }
  }
  for (const node of nodes) {
    const root = components.find(node);
    members.set(root, [...(members.get(root) ?? []), node]);
    if (!candidateIds.has(node)) blockedRoots.add(root);
  }
  const selected: string[] = [];
  const excluded: { threadId: string; reason: string }[] = [];
  for (const threadId of candidateIds) {
    const root = components.find(threadId);
    if (!blockedRoots.has(root)) {
      selected.push(threadId);
      continue;
    }
    const blocker = (members.get(root) ?? []).find((node) => !candidateIds.has(node));
    excluded.push({
      threadId,
      reason: `references ${blocker ?? "a thread"}, which is not eligible`,
    });
  }
  return {
    candidateThreadIds: [...candidateIds],
    selected: selected.sort(),
    excluded: excluded.sort((x, y) => x.threadId.localeCompare(y.threadId)),
    tables,
  };
});

const countRows = Effect.fn("DatabaseArchive.countRows")(function* (
  sql: SqlClient.SqlClient,
  table: ThreadTable,
) {
  const [row] = yield* sql.unsafe<{ readonly n: number }>(
    `SELECT COUNT(*) AS n FROM main.${quote(table.table)} WHERE ${rowFilter(table)}`,
  );
  return row?.n ?? 0;
});

/**
 * Offline only: the caller holds the exclusive lock. Dry run reports; `apply` copies the selected
 * threads into a temporary archive, verifies it, links it into place without overwriting, and only
 * then deletes them from the live database.
 */
export const run = Effect.fn("DatabaseArchive.run")(function* (
  sql: SqlClient.SqlClient,
  options: ArchiveOptions,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const fail = (reason: string) =>
    new DatabaseArchiveError({ path: options.archivePath, reason });
  if (!Number.isFinite(options.olderThanDays) || options.olderThanDays < 0) {
    return yield* fail("--older-than-days must be zero or more.");
  }
  const cutoff = new Date(options.nowMillis - options.olderThanDays * 86_400_000).toISOString();
  yield* sql`CREATE TEMP TABLE IF NOT EXISTS _archive_selected_threads (thread_id TEXT PRIMARY KEY)`;
  yield* sql.unsafe(`DELETE FROM ${SELECTED}`);
  return yield* Effect.gen(function* () {
    const result = yield* plan(sql, cutoff);
    for (const threadId of result.selected) {
      yield* sql.unsafe(`INSERT INTO ${SELECTED} (thread_id) VALUES (?)`, [threadId]);
    }
    const counts: { table: ThreadTable; rows: number }[] = [];
    for (const table of result.tables) {
      counts.push({ table, rows: result.selected.length === 0 ? 0 : yield* countRows(sql, table) });
    }
    const report = (applied: boolean): ArchiveReport => ({
      cutoff,
      candidateThreadIds: result.candidateThreadIds,
      excluded: result.excluded,
      selectedThreadIds: result.selected,
      tableRows: counts.map(({ table, rows }) => ({ table: table.table, rows })),
      applied,
    });
    if (!options.apply || result.selected.length === 0) return report(false);

    if (yield* fs.exists(options.archivePath)) {
      return yield* fail("The archive path already exists. Choose a new path; it is never overwritten.");
    }
    const directory = path.dirname(options.archivePath);
    if (!(yield* fs.exists(directory))) return yield* fail(`Directory ${directory} does not exist.`);
    const staging = `${options.archivePath}.partial-${process.pid}-${options.nowMillis}`;
    if (yield* fs.exists(staging)) return yield* fail("A staging file already exists.");

    const removeStaging = fs.remove(staging, { force: true }).pipe(Effect.ignore);
    const published = yield* Effect.gen(function* () {
      yield* sql`ATTACH DATABASE ${staging} AS archive`;
      const copied = yield* Effect.gen(function* () {
        for (const { table, rows } of counts) {
          const name = quote(table.table);
          yield* sql.unsafe(`CREATE TABLE archive.${name} AS SELECT * FROM main.${name} WHERE 0`);
          yield* sql.unsafe(
            `INSERT INTO archive.${name} SELECT * FROM main.${name} WHERE ${rowFilter(table)}`,
          );
          const [copiedRow] = yield* sql.unsafe<{ readonly n: number }>(
            `SELECT COUNT(*) AS n FROM archive.${name}`,
          );
          if ((copiedRow?.n ?? -1) !== rows) {
            return yield* fail(`Copied ${copiedRow?.n} rows of ${table.table}, expected ${rows}.`);
          }
        }
        yield* sql`CREATE TABLE archive.archive_manifest (
          table_name TEXT PRIMARY KEY, row_count INTEGER NOT NULL
        )`;
        for (const { table, rows } of counts) {
          yield* sql`INSERT INTO archive.archive_manifest (table_name, row_count)
            VALUES (${table.table}, ${rows})`;
        }
        yield* sql`CREATE TABLE archive.archive_threads (thread_id TEXT PRIMARY KEY, archived_at TEXT NOT NULL)`;
        yield* sql.unsafe(
          `INSERT INTO archive.archive_threads (thread_id, archived_at) SELECT thread_id, ? FROM ${SELECTED}`,
          [new Date(options.nowMillis).toISOString()],
        );
        const check = yield* sql<{ readonly integrity_check: string }>`PRAGMA archive.integrity_check`;
        if (check.length !== 1 || check[0]?.integrity_check !== "ok") {
          return yield* fail("The archive failed PRAGMA integrity_check.");
        }
        return true;
      }).pipe(Effect.ensuring(sql`DETACH DATABASE archive`.pipe(Effect.ignore)));
      // link(2) refuses an existing destination, so a racing writer is never overwritten.
      yield* Effect.tryPromise({
        try: () => NodeFSP.link(staging, options.archivePath),
        catch: (cause) =>
          fail(`Could not publish the archive without overwriting: ${String(cause)}`),
      });
      return copied;
    }).pipe(Effect.ensuring(removeStaging));
    if (!published) return yield* fail("The archive was not published.");

    // Only after the archive is in place and verified.
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`PRAGMA defer_foreign_keys = ON`;
        for (const { table, rows } of counts) {
          yield* sql.unsafe(`DELETE FROM main.${quote(table.table)} WHERE ${rowFilter(table)}`);
          const [changed] = yield* sql<{ readonly count: number }>`SELECT changes() AS count`;
          if ((changed?.count ?? -1) !== rows) {
            return yield* fail(`Deleted ${changed?.count} rows of ${table.table}, expected ${rows}.`);
          }
        }
      }),
    );
    yield* rebuildMessageSearch(sql);
    yield* sql`PRAGMA wal_checkpoint(TRUNCATE)`;
    return report(true);
  }).pipe(Effect.ensuring(sql.unsafe(`DROP TABLE IF EXISTS ${SELECTED}`).pipe(Effect.ignore)));
});
