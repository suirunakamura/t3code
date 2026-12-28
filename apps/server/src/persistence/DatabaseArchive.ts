import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Effect has no hard-link call; link(2) fails instead of overwriting.
import * as NodeFSP from "node:fs/promises";

import { rebuildMessageSearch } from "../orchestration-v2/messageSearchIndex.ts";
import { pinBlobs } from "../orchestration-v2/toolOutputSpill.ts";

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
  /** Columns that name a thread; used to link threads that reference each other. */
  readonly references: ReadonlyArray<string>;
  /** Predicate selecting this table's rows that belong to the selected threads (and runs). */
  readonly filter: string;
  /** The workflow engine's run id column, when the table is keyed by it. */
  readonly runKeyed: boolean;
};

type TablePlan = {
  readonly tables: ReadonlyArray<ThreadTable>;
  /** Tables with a workflow `run_id` and a thread column; they link runs to threads. */
  readonly runThreadLinks: ReadonlyArray<{ readonly table: string; readonly thread: string }>;
  readonly hasParentRun: boolean;
  /** Tables with a `run_id` that this tool does not know how to move; they block their runs. */
  readonly unknownRunTables: ReadonlyArray<string>;
};

// WorkflowRunStatus in @t3tools/contracts minus running, waiting and paused.
const TERMINAL_WORKFLOW_STATUSES = ["completed", "stopped", "skipped", "cancelled"] as const;
const SELECTED_RUNS = "temp._archive_selected_runs";
// Task ids fixed before any delete: deleting scheduled_tasks cascades into its webhook tables.
const SELECTED_TASKS = "temp._archive_selected_scheduled_tasks";
// Neutral graph nodes for workflow runs and blockers; thread ids never start with a NUL.
const RUN_PREFIX = "\u0000run:";
const JOURNAL_PREFIX = "\u0000unmovable:";

const isWorkflowTable = (name: string) => name.startsWith("workflow_");

const readTables = Effect.fn("DatabaseArchive.readTables")(function* (sql: SqlClient.SqlClient) {
  const columns = yield* sql<{ readonly tbl: string; readonly col: string }>`
    SELECT m.name AS tbl, p.name AS col
    FROM sqlite_master AS m, pragma_table_info(m.name) AS p
    WHERE m.type = 'table'
      AND m.name NOT LIKE 'sqlite_%'
      AND m.sql NOT LIKE 'CREATE VIRTUAL%'
    ORDER BY m.name, p.cid
  `;
  const byTable = new Map<string, string[]>();
  for (const { tbl, col } of columns) byTable.set(tbl, [...(byTable.get(tbl) ?? []), col]);
  const inSelectedThreads = (column: string) =>
    `${quote(column)} IN (SELECT thread_id FROM ${SELECTED})`;
  const tables: ThreadTable[] = [];
  const runThreadLinks: { table: string; thread: string }[] = [];
  const unknownRunTables: string[] = [];
  for (const [table, cols] of byTable) {
    const references = cols.filter(isThreadReference);
    if (table === "orchestration_events") {
      // No thread_id column: a thread's events are its own stream.
      if (cols.includes("aggregate_kind") && cols.includes("stream_id")) {
        tables.push({
          table,
          references: [],
          filter: `(aggregate_kind = 'thread' AND ${inSelectedThreads("stream_id")})`,
          runKeyed: false,
        });
      }
    } else if (table === "workflow_mail" && cols.includes("address")) {
      // Mail for a sleeping run is addressed `run:<id>:<wait>`; it leaves with that run. Mail
      // addressed by `key:<workflow>:<key>` belongs to no run and stays.
      tables.push({
        table,
        references: [],
        filter: `EXISTS (SELECT 1 FROM ${SELECTED_RUNS} AS sr
          WHERE substr(address, 1, length('run:' || sr.run_id || ':')) = 'run:' || sr.run_id || ':')`,
        runKeyed: true,
      });
    } else if (isWorkflowTable(table) && cols.includes("run_id")) {
      // Workflow tables are moved as whole runs: a run is archived only with every thread its
      // steps touch, so no step, wait or preview is left without its run.
      tables.push({
        table,
        references,
        filter: `run_id IN (SELECT run_id FROM ${SELECTED_RUNS})`,
        runKeyed: true,
      });
      for (const thread of references) runThreadLinks.push({ table, thread });
    } else if (references.length > 0) {
      tables.push({
        table,
        references,
        filter: references.map(inSelectedThreads).join(" OR "),
        runKeyed: false,
      });
    } else if (cols.includes("run_id") && !isWorkflowTable(table)) {
      unknownRunTables.push(table);
    }
  }
  // scheduled_tasks(task_id) cascades into these tables on delete; move them with their tasks.
  const tasks = tables.find((t) => t.table === "scheduled_tasks");
  if (tasks !== undefined && byTable.get("scheduled_tasks")?.includes("task_id")) {
    for (const child of ["scheduled_task_webhook_pending", "scheduled_task_webhook_replay_keys"]) {
      if (byTable.get(child)?.includes("task_id") && !tables.some((t) => t.table === child)) {
        tables.push({
          table: child,
          references: [],
          filter: `task_id IN (SELECT task_id FROM ${SELECTED_TASKS})`,
          runKeyed: false,
        });
      }
    }
  }
  // Delete parents last: workflow_run_result_previews cascades from workflow_runs.
  tables.sort(
    (a, b) =>
      Number(a.table === "workflow_runs") - Number(b.table === "workflow_runs") ||
      a.table.localeCompare(b.table),
  );
  return {
    tables,
    runThreadLinks,
    hasParentRun: byTable.get("workflow_runs")?.includes("parent_run_id") ?? false,
    unknownRunTables,
  } satisfies TablePlan;
});

const rowFilter = (table: ThreadTable) => table.filter;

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
  archivePath: string,
) {
  const { tables, runThreadLinks, hasParentRun, unknownRunTables } = yield* readTables(sql);
  const blocking = ACTIVE_RUN_STATUSES;
  const candidates = yield* sql<{ readonly thread_id: string }>`
    SELECT thread.thread_id
    FROM orchestration_v2_projection_threads AS thread
    WHERE thread.deleted_at IS NULL
      AND thread.updated_at < ${cutoff}
      AND CASE WHEN json_valid(thread.payload_json)
        THEN json_extract(thread.payload_json, '$.pinnedAt') IS NULL ELSE 0 END
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS run
        WHERE run.thread_id = thread.thread_id AND run.status IN ${sql.in(blocking)}
      )
    ORDER BY thread.thread_id
  `;
  // Disabled tasks can be re-enabled. An unbound task can still be waiting for a turn's outcome.
  const scheduledThreadIds = new Set<string>();
  const scheduledTasks = tables.find(({ table }) => table === "scheduled_tasks");
  for (const column of scheduledTasks?.references ?? []) {
    if (column !== "thread_id" && column !== "pending_outcome_thread_id") continue;
    const name = quote(column);
    const destinations = yield* sql.unsafe<{ readonly thread_id: string }>(
      `SELECT DISTINCT ${name} AS thread_id FROM main.scheduled_tasks WHERE ${name} IS NOT NULL`,
    );
    for (const { thread_id } of destinations) scheduledThreadIds.add(thread_id);
  }
  const candidateIds = new Set(
    candidates.map(({ thread_id }) => thread_id).filter((id) => !scheduledThreadIds.has(id)),
  );
  const components = new Components();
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
  // The run-delete trigger decrements turn_item_counts of the run's thread; a count row of another
  // thread that points at this run (run_key) would be changed, so tie those threads together.
  const projectionRunEdges: { readonly a: string; readonly b: string }[] = [];
  const [hasRunKey] = yield* sql<{ readonly n: number }>`
    SELECT COUNT(*) AS n FROM pragma_table_info('orchestration_v2_projection_turn_item_counts')
    WHERE name IN ('run_key', 'thread_id')`;
  const [hasRuns] = yield* sql<{ readonly n: number }>`
    SELECT COUNT(*) AS n FROM sqlite_master
    WHERE type = 'table' AND name = 'orchestration_v2_projection_runs'`;
  if ((hasRuns?.n ?? 0) === 1) {
    // An empty run_id never occurs in the real schema and the joins below skip it, so it could
    // hide a cross-thread reference. Refuse rather than guess.
    const [emptyRun] = yield* sql<{ readonly n: number }>`
      SELECT COUNT(*) AS n FROM orchestration_v2_projection_runs WHERE run_id = ''`;
    if ((emptyRun?.n ?? 0) > 0) {
      return yield* new DatabaseArchiveError({
        path: archivePath,
        reason: `orchestration_v2_projection_runs has ${emptyRun?.n} rows with an empty run_id; refusing to archive.`,
      });
    }
  }
  if ((hasRunKey?.n ?? 0) === 2 && (hasRuns?.n ?? 0) === 1) {
    const rows = yield* sql<{ readonly a: string; readonly b: string }>`
      SELECT DISTINCT r.thread_id AS a, c.thread_id AS b
      FROM orchestration_v2_projection_runs AS r
      JOIN orchestration_v2_projection_turn_item_counts AS c ON c.run_key = r.run_id
      WHERE c.run_key <> '' AND r.thread_id <> c.thread_id`;
    projectionRunEdges.push(...rows);
  }
  // Same tie through turn_items, whose delete trigger also maintains counts, in case the
  // aggregate row is missing.
  const [hasItemRun] = yield* sql<{ readonly n: number }>`
    SELECT COUNT(*) AS n FROM pragma_table_info('orchestration_v2_projection_turn_items')
    WHERE name IN ('run_id', 'thread_id')`;
  if ((hasItemRun?.n ?? 0) === 2 && (hasRuns?.n ?? 0) === 1) {
    const rows = yield* sql<{ readonly a: string; readonly b: string }>`
      SELECT DISTINCT r.thread_id AS a, i.thread_id AS b
      FROM orchestration_v2_projection_runs AS r
      JOIN orchestration_v2_projection_turn_items AS i ON i.run_id = r.run_id
      WHERE i.run_id IS NOT NULL AND i.run_id <> '' AND r.thread_id <> i.thread_id`;
    projectionRunEdges.push(...rows);
  }
  for (const { a, b } of projectionRunEdges) components.union(a, b);

  // Workflow runs: a run ties together every thread its steps use, and a child run ties to its
  // parent. A run id seen in a table this tool cannot move ties the run to a blocker.
  const runNodes = new Set<string>();
  const link = (a: string, b: string) => {
    runNodes.add(a);
    components.union(a, b);
  };
  const extraNodes = new Set<string>();
  for (const { table, thread } of runThreadLinks) {
    const rows = yield* sql.unsafe<{ readonly run_id: string; readonly id: string }>(
      `SELECT DISTINCT run_id, ${quote(thread)} AS id FROM ${quote(table)}
       WHERE run_id IS NOT NULL AND ${quote(thread)} IS NOT NULL`,
    );
    for (const { run_id, id } of rows) {
      link(RUN_PREFIX + run_id, id);
      extraNodes.add(id);
    }
  }
  if (hasParentRun) {
    const rows = yield* sql<{ readonly run_id: string; readonly parent: string }>`
      SELECT run_id, parent_run_id AS parent FROM workflow_runs WHERE parent_run_id IS NOT NULL
    `;
    for (const { run_id, parent } of rows) {
      link(RUN_PREFIX + run_id, RUN_PREFIX + parent);
      runNodes.add(RUN_PREFIX + parent);
    }
  }
  // Only an ended run may leave. Anything not provably ended (running, waiting, paused, no
  // ended_at, or a status this tool does not know) ties its group to a blocker.
  if (tables.some((table) => table.table === "workflow_runs")) {
    const live = yield* sql<{ readonly run_id: string }>`
      SELECT run_id FROM workflow_runs
      WHERE ended_at IS NULL OR status IS NULL OR status NOT IN ${sql.in(TERMINAL_WORKFLOW_STATUSES)}
    `;
    for (const { run_id } of live) {
      link(RUN_PREFIX + run_id, JOURNAL_PREFIX + "unfinished workflow run");
      extraNodes.add(JOURNAL_PREFIX + "unfinished workflow run");
    }
  }
  const hasWorkflowRuns = tables.some((table) => table.table === "workflow_runs");
  for (const table of hasWorkflowRuns ? unknownRunTables : []) {
    const rows = yield* sql.unsafe<{ readonly run_id: string }>(
      `SELECT DISTINCT run_id FROM ${quote(table)} WHERE run_id IN (SELECT run_id FROM workflow_runs)`,
    );
    for (const { run_id } of rows) {
      link(RUN_PREFIX + run_id, JOURNAL_PREFIX + table);
      extraNodes.add(JOURNAL_PREFIX + table);
    }
  }

  // Any member of a group that is not a candidate (retained, deleted, unknown, or a non-thread
  // stream) keeps the whole group.
  const blockedRoots = new Set<string>();
  const members = new Map<string, string[]>();
  const nodes = new Set<string>([...candidateIds, ...extraNodes]);
  for (const { a, b } of anchorEdges) (nodes.add(a), nodes.add(b));
  for (const { a, b } of projectionRunEdges) (nodes.add(a), nodes.add(b));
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
    if (runNodes.has(node)) continue;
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
  const selectedRoots = new Set(selected.map((threadId) => components.find(threadId)));
  const selectedRuns = [...runNodes]
    .filter((node) => selectedRoots.has(components.find(node)))
    .map((node) => node.slice(RUN_PREFIX.length));
  return {
    candidateThreadIds: [...candidateIds],
    selectedRuns,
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

// The archive keeps outputRef rows but not their blob files, so keep those from orphan removal.
const pinArchivedBlobs = Effect.fn("DatabaseArchive.pinArchivedBlobs")(function* (
  sql: SqlClient.SqlClient,
  tables: ReadonlyArray<ThreadTable>,
) {
  const path = yield* Path.Path;
  const databases = yield* sql<{ readonly name: string; readonly file: string }>`
    PRAGMA database_list`;
  const file = databases.find((database) => database.name === "main")?.file;
  if (!file) return;
  const digests = new Set<string>();
  for (const table of tables) {
    if (
      table.table !== "orchestration_events" &&
      table.table !== "orchestration_v2_projection_turn_items"
    ) {
      continue;
    }
    const rows = yield* sql.unsafe<{ readonly sha256: unknown }>(
      `SELECT DISTINCT CASE WHEN json_valid(payload_json)
         THEN json_extract(payload_json, '$.outputRef.sha256') END AS sha256
       FROM main.${quote(table.table)}
       WHERE (${rowFilter(table)}) AND instr(payload_json, '"outputRef"') > 0`,
    );
    for (const { sha256 } of rows) if (typeof sha256 === "string") digests.add(sha256);
  }
  yield* Effect.tryPromise({
    try: () => pinBlobs(path.join(path.dirname(file), "blobs", "tool-output"), digests),
    catch: (cause) => new DatabaseArchiveError({ path: file, reason: String(cause) }),
  });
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
  yield* sql`CREATE TEMP TABLE IF NOT EXISTS _archive_selected_runs (run_id TEXT PRIMARY KEY)`;
  yield* sql.unsafe(`DELETE FROM ${SELECTED_RUNS}`);
  yield* sql`CREATE TEMP TABLE IF NOT EXISTS _archive_selected_scheduled_tasks (task_id TEXT PRIMARY KEY)`;
  yield* sql.unsafe(`DELETE FROM ${SELECTED_TASKS}`);
  return yield* Effect.gen(function* () {
    const result = yield* plan(sql, cutoff, options.archivePath);
    for (const threadId of result.selected) {
      yield* sql.unsafe(`INSERT INTO ${SELECTED} (thread_id) VALUES (?)`, [threadId]);
    }
    for (const runId of result.selectedRuns) {
      yield* sql.unsafe(`INSERT OR IGNORE INTO ${SELECTED_RUNS} (run_id) VALUES (?)`, [runId]);
    }
    const taskTable = result.tables.find((t) => t.table === "scheduled_tasks");
    if (taskTable !== undefined && result.selected.length > 0) {
      yield* sql.unsafe(
        `INSERT OR IGNORE INTO ${SELECTED_TASKS} (task_id)
         SELECT task_id FROM main.scheduled_tasks WHERE ${rowFilter(taskTable)}`,
      );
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
    // Before anything moves; a marker left by a failed run only keeps a file.
    yield* pinArchivedBlobs(
      sql,
      counts.map(({ table }) => table),
    ).pipe(
      Effect.mapError((cause) => fail(`Could not pin archived tool output: ${String(cause)}`)),
    );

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
      }).pipe(
        // Best-effort detach while unwinding a failure; the clean path detaches strictly below.
        Effect.onError(() => sql`DETACH DATABASE archive`.pipe(Effect.ignore)),
      );
      // A detach that fails means the archive file may not be fully released: do not publish.
      yield* sql`DETACH DATABASE archive`.pipe(
        Effect.mapError((cause) => fail(`Could not detach the archive before publishing: ${String(cause)}`)),
      );
      // link(2) refuses an existing destination, so a racing writer is never overwritten.
      yield* Effect.tryPromise({
        try: () => NodeFSP.link(staging, options.archivePath),
        catch: (cause) =>
          fail(`Could not publish the archive without overwriting: ${String(cause)}`),
      });
      // Persist the new directory entry before any source row is deleted.
      yield* Effect.tryPromise({
        try: async () => {
          const dir = await NodeFSP.open(directory, "r");
          try {
            await dir.sync();
          } finally {
            await dir.close();
          }
        },
        catch: (cause) => fail(`Could not fsync the archive directory: ${String(cause)}`),
      });
      return copied;
    }).pipe(Effect.ensuring(removeStaging));
    if (!published) return yield* fail("The archive was not published.");

    // Only after the archive is in place and verified.
    yield* sql
      .withTransaction(
      Effect.gen(function* () {
        yield* sql`PRAGMA defer_foreign_keys = ON`;
        // AFTER DELETE triggers and ON DELETE CASCADE can remove target rows of a later table
        // before its own DELETE runs, so per-statement changes() is not a valid invariant.
        // Verify the end state instead: no target rows remain, and no non-target row changed.
        // Violations that already exist are unrelated to this archive; only new ones fail it.
        const violationKey = (v: Record<string, unknown>) => JSON.stringify(v);
        const countViolations = (rows: ReadonlyArray<Record<string, unknown>>) => {
          const counts = new Map<string, number>();
          for (const v of rows) {
            const key = violationKey(v);
            counts.set(key, (counts.get(key) ?? 0) + 1);
          }
          return counts;
        };
        const violationsBefore = countViolations(
          yield* sql<Record<string, unknown>>`PRAGMA foreign_key_check`,
        );
        const totalBefore = new Map<string, number>();
        for (const { table } of counts) {
          const [row] = yield* sql.unsafe<{ readonly n: number }>(
            `SELECT COUNT(*) AS n FROM main.${quote(table.table)}`,
          );
          totalBefore.set(table.table, row?.n ?? -1);
        }
        for (const { table } of counts) {
          yield* sql.unsafe(`DELETE FROM main.${quote(table.table)} WHERE ${rowFilter(table)}`);
        }
        for (const { table, rows } of counts) {
          const name = quote(table.table);
          const [left] = yield* sql.unsafe<{ readonly n: number }>(
            `SELECT COUNT(*) AS n FROM main.${name} WHERE ${rowFilter(table)}`,
          );
          if ((left?.n ?? -1) !== 0) {
            return yield* fail(`${left?.n} target rows of ${table.table} remain after deletion.`);
          }
          const [total] = yield* sql.unsafe<{ readonly n: number }>(
            `SELECT COUNT(*) AS n FROM main.${name}`,
          );
          const expected = (totalBefore.get(table.table) ?? -1) - rows;
          if ((total?.n ?? -1) !== expected) {
            return yield* fail(
              `${table.table} has ${total?.n} rows after deletion, expected ${expected} (non-target rows changed).`,
            );
          }
        }
        const violationsAfter = yield* sql<Record<string, unknown>>`PRAGMA foreign_key_check`;
        // WITHOUT ROWID tables report rowid NULL, so their rows cannot be told apart.
        if (violationsAfter.some((v) => v.rowid === null || v.rowid === undefined)) {
          return yield* fail(
            "Foreign key check found a violation in a table without a rowid; refusing to proceed.",
          );
        }
        let newViolations = 0;
        for (const [key, afterCount] of countViolations(violationsAfter)) {
          if (afterCount > (violationsBefore.get(key) ?? 0)) newViolations += 1;
        }
        if (newViolations > 0) {
          return yield* fail(
            `Foreign key check found ${newViolations} new violations after deletion.`,
          );
        }
      }),
      )
      .pipe(
        Effect.mapError(
          (cause) =>
            new DatabaseArchiveError({
              path: options.archivePath,
              reason: `Deleting from the source database failed and was rolled back (${
                cause instanceof DatabaseArchiveError ? cause.reason : String(cause)
              }). The verified archive file ${options.archivePath} remains published; the source still holds every row. Use another --archive-path or remove that file before retrying.`,
            }),
        ),
      );
    yield* rebuildMessageSearch(sql);
    yield* sql`PRAGMA wal_checkpoint(TRUNCATE)`;
    return report(true);
  }).pipe(Effect.ensuring(
    Effect.all([
      sql.unsafe(`DROP TABLE IF EXISTS ${SELECTED}`).pipe(Effect.ignore),
      sql.unsafe(`DROP TABLE IF EXISTS ${SELECTED_RUNS}`).pipe(Effect.ignore),
      sql.unsafe(`DROP TABLE IF EXISTS ${SELECTED_TASKS}`).pipe(Effect.ignore),
    ]),
  ));
});
