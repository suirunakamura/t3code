// oxlint-disable-next-line effecttsgo/node-builtin-import -- Optional archive discovery; a FileSystem service would widen this layer's requirements.
import * as NodeFS from "node:fs";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Same discovery, path joining only.
import * as NodePath from "node:path";
import type { ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";
import type * as Statement from "effect/sql/Statement";

import { ServerConfig } from "../config.ts";
import {
  EVENT_LOG_PRUNE_MARK,
  EVENT_LOG_PRUNED_THROUGH,
} from "../persistence/OrchestrationEventStore.ts";
import { ARCHIVE_PATH_ENV } from "./ProjectionArchiveFallback.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { removeOrphanBlobs } from "./toolOutputSpill.ts";

export class ProjectionMaintenanceError extends Schema.TaggedError<ProjectionMaintenanceError>()(
  "ProjectionMaintenanceError",
  {
    operation: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface ProjectionMaintenanceV2Shape {
  /**
   * Deletes events the projections already cover once they are older than the retained history,
   * then purges any deleted thread that still holds conversation content.
   */
  readonly pruneEventStore: (
    betweenPages?: Effect.Effect<void>,
    options?: { readonly offline?: boolean },
  ) => Effect.Effect<
    {
      readonly deletedEventCount: number;
      readonly deletedReceiptCount: number;
      readonly purgedRowCount: number;
      readonly truncatedTurnItemCount: number;
      readonly truncatedEventCount: number;
      readonly reclaimableBytes: number;
      /** Newest event sequence when the pass started. */
      readonly headSequence: number;
      /** Sequence the log is pruned through after this pass. */
      readonly prunedThrough: number;
      /** Sequence span (head - prunedThrough, gaps included; not a row count) still retained. */
      readonly retainedSequenceSpan: number;
      /** Sequence span past retention that this pass could not prune (projections lagging; not a row count). */
      readonly backlogSequenceSpan: number;
      /** True when expired events remain, so the caller should come back sooner. */
      readonly hasMoreExpired: boolean;
    },
    ProjectionMaintenanceError
  >;
  /**
   * Removes a deleted thread's conversation, and that of deleted run-fork sources it alone kept.
   * Returns the number of rows removed.
   */
  readonly purgeDeletedThread: (
    threadId: ThreadId,
  ) => Effect.Effect<number, ProjectionMaintenanceError>;
}

export class ProjectionMaintenanceV2 extends Context.Service<
  ProjectionMaintenanceV2,
  ProjectionMaintenanceV2Shape
>()("t3/orchestration-v2/ProjectionMaintenance/ProjectionMaintenanceV2") {}

// Reconnect replay and command-id retries read this tail; older cursors resync from a snapshot.
const RETAINED_EVENT_HISTORY = Duration.days(1);
// Keep recent tool outputs for 7 days; older terminal payloads are stripped to bound DB growth.
const DEFAULT_TOOL_OUTPUT_RETENTION_DAYS = 7;
// Large outputs expire after this long instead, unless early truncation is turned off.
const DEFAULT_LARGE_OUTPUT_RETENTION_MINUTES = 60;
const EARLY_TRUNCATION_OFF = new Set(["0", "off", "false", "disabled"]);
const DEFAULT_LARGE_OUTPUT_THRESHOLD_BYTES = 64 * 1024;
const MIN_LARGE_OUTPUT_THRESHOLD_BYTES = 1024;
const MAX_TOOL_OUTPUT_RETENTION_DAYS = 36_500;
// Small pages bound work on the reader worker and synchronous fallback. 200 rows is still a
// short write transaction (well under busy_timeout) and quarters the per-page overhead.
const PAGE_SIZE = 200;
const TRUNCATE_BATCH_SIZE = 200;
// Key span one truncation statement may read; LIMIT alone only bounds what it returns.
const TRUNCATE_SCAN_WINDOW = 1000;
// Turn items change in place, so no rowid is ever finished. A pass reads this many windows and the
// next one resumes, wrapping around at the end.
const TRUNCATE_TURN_ITEM_WINDOWS_PER_PASS = 100;
// Events through this sequence hold no tool output that can still expire.
const TOOL_OUTPUT_EVENTS_THROUGH = "tool-output-events-through";
// The same for the early pass over large outputs, which runs ahead of the cursor above.
const LARGE_OUTPUT_EVENTS_THROUGH = "tool-output-large-events-through";
// Rowid the next turn item truncation pass resumes after.
const TOOL_OUTPUT_TURN_ITEMS_CURSOR = "tool-output-turn-items-cursor";
// Last rowid of the cycle that cursor belongs to. Fixed until the cycle completes, so rows
// appended meanwhile cannot keep it from wrapping around.
const TOOL_OUTPUT_TURN_ITEMS_END = "tool-output-turn-items-end";
const REFERENCE_SCAN_WINDOW = 1000;
const HEAD_SCAN_STREAMS = 500;
// Bounds how long one purge statement holds the writer: on a real database a 500-row batch of
// turn items took about 400 ms, index and count-trigger work included.
const PURGE_BATCH_SIZE = 50;
// Only the v2 migration made legacy receipts, so every later receipt has a higher rowid. This
// holds the newest legacy thread receipt a pass left, and later passes read no further.
const LEGACY_RECEIPTS_THROUGH = "legacy-receipts-through";
// Titles default to the first message, so a tombstone cannot keep the real one.
export const DELETED_THREAD_TITLE = "Deleted thread";

// Every thread_id table that holds conversation text. The thread row stays as the tombstone, and
// the metadata that storage cleanup and usage history still read (checkpoints, provider sessions,
// provider turns, run attempts, context transfers) stays with it. Storage cleanup removes the
// checkpoint rows itself, once the refs they name are gone.
export const DELETED_THREAD_CONTENT_TABLES = [
  "orchestration_v2_turn_item_positions",
  "orchestration_v2_projection_turn_items",
  "orchestration_v2_projection_messages",
  "orchestration_v2_projection_nodes",
  "orchestration_v2_projection_runs",
  "orchestration_v2_projection_subagents",
  "orchestration_v2_projection_context_handoffs",
  "orchestration_v2_projection_runtime_requests",
  "orchestration_v2_projection_plans",
  "mcp_app_model_context",
  // A legacy thread's transcript source; deleting it means the importer has nothing to restore.
  "projection_thread_messages",
] as const;

// Stripping output cannot be undone, so a value that does not parse or is out of range is ignored.
const readInteger = (name: string, min: number, max: number) => {
  const value = process.env[name]?.trim();
  if (value === undefined || !/^(0|[1-9]\d*)$/.test(value)) return undefined;
  const parsed = Number(value);
  return parsed >= min && parsed <= max ? parsed : undefined;
};

const readToolOutputRetention = () => {
  const days = readInteger("T3_SQLITE_TURN_ITEM_RETENTION_DAYS", 1, MAX_TOOL_OUTPUT_RETENTION_DAYS);
  // Early truncation is on unless explicitly turned off; any other unusable value means default.
  const minutes = EARLY_TRUNCATION_OFF.has(
    process.env.T3_SQLITE_LARGE_OUTPUT_RETENTION_MINUTES?.trim().toLowerCase() ?? "",
  )
    ? undefined
    : (readInteger(
        "T3_SQLITE_LARGE_OUTPUT_RETENTION_MINUTES",
        1,
        MAX_TOOL_OUTPUT_RETENTION_DAYS * 24 * 60,
      ) ?? DEFAULT_LARGE_OUTPUT_RETENTION_MINUTES);
  // The default applies only when the threshold is unset. A bad value turns early truncation off.
  const thresholdBytes =
    process.env.T3_SQLITE_LARGE_OUTPUT_THRESHOLD_BYTES === undefined
      ? DEFAULT_LARGE_OUTPUT_THRESHOLD_BYTES
      : readInteger(
          "T3_SQLITE_LARGE_OUTPUT_THRESHOLD_BYTES",
          MIN_LARGE_OUTPUT_THRESHOLD_BYTES,
          Number.MAX_SAFE_INTEGER,
        );
  return {
    history: Duration.days(days ?? DEFAULT_TOOL_OUTPUT_RETENTION_DAYS),
    large:
      minutes === undefined || thresholdBytes === undefined
        ? undefined
        : { history: Duration.minutes(minutes), thresholdBytes },
  };
};

type MetadataRow = {
  readonly projection_name: string;
  readonly last_sequence: number;
  readonly updated_at: string;
};

const TURN_ITEMS_TABLE = "orchestration_v2_projection_turn_items";
const EVENTS_TABLE = "orchestration_events";
const ARCHIVE_DATABASE_NAME = /archive.*\.sqlite$/i;

/**
 * The configured archive and the `archive*.sqlite` files in the state directory and its backups.
 * A missing path is no archive; any other error rejects, so nothing is judged unreferenced.
 */
async function listArchiveDatabases(stateDir: string): Promise<ReadonlyArray<string>> {
  const unlessMissing = (error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return undefined;
    throw error;
  };
  const paths = new Set<string>();
  const configured = process.env[ARCHIVE_PATH_ENV]?.trim();
  if (configured) {
    const stats = await NodeFS.promises.stat(configured).catch(unlessMissing);
    if (stats !== undefined) paths.add(NodePath.resolve(configured));
  }
  for (const directory of [stateDir, NodePath.join(stateDir, "backups")]) {
    const entries = await NodeFS.promises
      .readdir(directory, { withFileTypes: true })
      .catch(unlessMissing);
    for (const entry of entries ?? []) {
      if (!entry.isDirectory() && ARCHIVE_DATABASE_NAME.test(entry.name)) {
        paths.add(NodePath.resolve(directory, entry.name));
      }
    }
  }
  return [...paths];
}

export const layer: Layer.Layer<ProjectionMaintenanceV2, never, SqlClient.SqlClient> = Layer.effect(
  ProjectionMaintenanceV2,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const toolOutputRetention = readToolOutputRetention();
    // Absent in offline maintenance, which therefore leaves blob files alone.
    const config = Option.getOrUndefined(yield* Effect.serviceOption(ServerConfig));
    const toolOutputBlobsDir = config?.toolOutputBlobsDir;

    const writeMetadata = (name: string, sequence: number, at: DateTime.Utc) => sql`
      INSERT INTO orchestration_v2_projection_metadata (
        projection_name, schema_version, last_sequence, updated_at
      )
      VALUES (
        ${name},
        ${ProjectionStore.ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION},
        ${sequence},
        ${DateTime.formatIso(at)}
      )
      ON CONFLICT(projection_name) DO UPDATE SET
        last_sequence = excluded.last_sequence,
        updated_at = excluded.updated_at
    `;

    // Collects anchors whose prompt later rows borrow through promptSequence.
    const readPromptReferences = Effect.fnUntraced(function* (
      afterSequence: number,
      throughSequence: number,
      betweenPages: Effect.Effect<void>,
    ) {
      const referenced = new Set<number>();
      for (let cursor = afterSequence; cursor < throughSequence;) {
        const windowEnd = Math.min(cursor + REFERENCE_SCAN_WINDOW, throughSequence);
        const rows = yield* sql<{ readonly prompt_sequence: number }>`
          SELECT json_extract(payload_json, '$.promptSequence') AS prompt_sequence
          FROM orchestration_events
          WHERE sequence > ${cursor}
            AND sequence <= ${windowEnd}
            AND event_type IN ('subagent.updated', 'turn-item.updated')
            AND json_type(payload_json, '$.promptSequence') = 'integer'
        `.pipe(NodeSqliteClient.readOnly);
        for (const row of rows) referenced.add(row.prompt_sequence);
        cursor = windowEnd;
        yield* betweenPages;
      }
      return referenced;
    });

    const pruneEvents = Effect.fnUntraced(function* (
      throughSequence: number,
      head: number,
      betweenPages: Effect.Effect<void>,
    ) {
      const referenced = yield* readPromptReferences(throughSequence, head, betweenPages);
      // Stream heads at or below the boundary are kept, so the anchors they borrow must stay too.
      // Walks streams in descending key order, one index seek per stream landing on its head, so
      // each page stays bounded however long or many the streams are. A later page's seed row is
      // only the cursor: its NULL sequence joins no event.
      let below: { readonly kind: string; readonly stream: string } | undefined;
      while (true) {
        const start = below
          ? sql`SELECT ${below.kind}, ${below.stream}, NULL, 0`
          : sql`
              SELECT aggregate_kind, stream_id, sequence, 1 FROM (
                SELECT aggregate_kind, stream_id, sequence FROM orchestration_events
                ORDER BY aggregate_kind DESC, stream_id DESC, sequence DESC
                LIMIT 1
              )
            `;
        const heads = yield* sql<{
          readonly aggregate_kind: string;
          readonly stream_id: string;
          readonly prompt_sequence: number | null;
        }>`
          WITH RECURSIVE heads(aggregate_kind, stream_id, sequence, n) AS (
            ${start}
            UNION ALL
            SELECT event.aggregate_kind, event.stream_id, event.sequence, heads.n + 1
            FROM heads
            JOIN orchestration_events AS event ON event.sequence = coalesce(
              (
                SELECT sequence FROM orchestration_events
                WHERE aggregate_kind = heads.aggregate_kind AND stream_id < heads.stream_id
                ORDER BY stream_id DESC, sequence DESC
                LIMIT 1
              ),
              (
                SELECT sequence FROM orchestration_events
                WHERE aggregate_kind < heads.aggregate_kind
                ORDER BY aggregate_kind DESC, stream_id DESC, sequence DESC
                LIMIT 1
              )
            )
            WHERE heads.n < ${HEAD_SCAN_STREAMS}
          )
          SELECT
            event.aggregate_kind,
            event.stream_id,
            CASE
              WHEN event.sequence <= ${throughSequence}
                AND event.event_type IN ('subagent.updated', 'turn-item.updated')
                AND json_type(event.payload_json, '$.promptSequence') = 'integer'
              THEN json_extract(event.payload_json, '$.promptSequence')
            END AS prompt_sequence
          FROM heads
          JOIN orchestration_events AS event ON event.sequence = heads.sequence
          ORDER BY heads.n
        `.pipe(NodeSqliteClient.readOnly);
        for (const row of heads) {
          if (row.prompt_sequence !== null) referenced.add(row.prompt_sequence);
        }
        yield* betweenPages;
        const last = heads.at(-1);
        if (last === undefined || heads.length < HEAD_SCAN_STREAMS) break;
        below = { kind: last.aggregate_kind, stream: last.stream_id };
      }
      let referencesThrough = head;
      let deleted = 0;
      let cursor = 0;
      while (cursor < throughSequence) {
        const rows = yield* sql<{ readonly sequence: number; readonly prunable: number }>`
          SELECT
            event.sequence,
            CASE
              WHEN event.application_event_version = 1 THEN 0
              -- The legacy importer treats a thread without thread.created as not yet imported.
              WHEN event.event_type = 'thread.created' THEN 0
              -- Codex usage history reads the selection a run attempt started with.
              WHEN event.event_type = 'run.updated'
                AND json_extract(event.payload_json, '$.status') = 'running' THEN 0
              -- The newest row keeps each stream's high water, stream_version, and snapshot sequence.
              WHEN event.sequence = (
                SELECT MAX(newer.sequence) FROM orchestration_events AS newer
                WHERE newer.aggregate_kind = event.aggregate_kind
                  AND newer.stream_id = event.stream_id
              ) THEN 0
              ELSE 1
            END AS prunable
          FROM orchestration_events AS event
          WHERE event.sequence > ${cursor}
            AND event.sequence <= ${throughSequence}
          ORDER BY event.sequence ASC
          LIMIT ${PAGE_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const candidates = rows.filter((row) => row.prunable === 1).map((row) => row.sequence);
        // Never hold a transaction or the reader lock across a yield or a rest.
        yield* Effect.yieldNow;
        if (candidates.length > 0) {
          deleted += yield* sql.withTransaction(
            Effect.gen(function* () {
              // Rows appended since the reference scan may borrow a prompt from a candidate.
              const appended = yield* sql<{
                readonly sequence: number;
                readonly prompt_sequence: number | null;
              }>`
                SELECT
                  sequence,
                  CASE
                    WHEN event_type IN ('subagent.updated', 'turn-item.updated')
                      AND json_type(payload_json, '$.promptSequence') = 'integer'
                    THEN json_extract(payload_json, '$.promptSequence')
                  END AS prompt_sequence
                FROM orchestration_events
                WHERE sequence > ${referencesThrough}
              `;
              for (const row of appended) {
                if (row.prompt_sequence !== null) referenced.add(row.prompt_sequence);
                referencesThrough = Math.max(referencesThrough, row.sequence);
              }
              const obsolete = candidates.filter((sequence) => !referenced.has(sequence));
              if (obsolete.length === 0) return 0;
              yield* sql`DELETE FROM orchestration_events WHERE sequence IN ${sql.in(obsolete)}`;
              return obsolete.length;
            }),
          );
          yield* Effect.yieldNow;
        }
        // Rest after every page, including the last, so the next loop starts a fresh slice.
        yield* betweenPages;
        if (rows.length < PAGE_SIZE) break;
        cursor = rows.at(-1)?.sequence ?? throughSequence;
      }
      return deleted;
    });

    const readChanges = Effect.fnUntraced(function* () {
      const [row] = yield* sql<{ readonly count: number }>`SELECT changes() AS count`;
      return row?.count ?? 0;
    });

    // Offline repair holds exclusive access, so set-based deletes in one transaction skip per-page commits and correlated head lookups.
    const pruneEventsOffline = Effect.fnUntraced(function* (throughSequence: number, head: number) {
      if (throughSequence <= 0) return 0;
      return yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* sql`CREATE TEMP TABLE IF NOT EXISTS _prune_stream_heads (sequence INTEGER PRIMARY KEY)`;
            yield* sql`DELETE FROM _prune_stream_heads`;
            yield* sql`
              INSERT OR IGNORE INTO _prune_stream_heads (sequence)
              SELECT MAX(sequence) FROM orchestration_events
              GROUP BY aggregate_kind, stream_id
            `;
            yield* sql`CREATE TEMP TABLE IF NOT EXISTS _prune_keep_sequences (sequence INTEGER PRIMARY KEY)`;
            yield* sql`DELETE FROM _prune_keep_sequences`;
            yield* sql`
              INSERT OR IGNORE INTO _prune_keep_sequences (sequence)
              SELECT sequence FROM _prune_stream_heads
            `;
            yield* sql`
              INSERT OR IGNORE INTO _prune_keep_sequences (sequence)
              SELECT json_extract(event.payload_json, '$.promptSequence')
              FROM _prune_stream_heads AS heads
              JOIN orchestration_events AS event ON event.sequence = heads.sequence
              WHERE heads.sequence <= ${throughSequence}
                AND event.event_type IN ('subagent.updated', 'turn-item.updated')
                AND json_type(event.payload_json, '$.promptSequence') = 'integer'
            `;
            yield* sql`
              INSERT OR IGNORE INTO _prune_keep_sequences (sequence)
              SELECT json_extract(payload_json, '$.promptSequence')
              FROM orchestration_events
              WHERE sequence > ${throughSequence}
                AND sequence <= ${head}
                AND event_type IN ('subagent.updated', 'turn-item.updated')
                AND json_type(payload_json, '$.promptSequence') = 'integer'
            `;
            yield* sql`
              DELETE FROM orchestration_events
              WHERE sequence <= ${throughSequence}
                AND application_event_version <> 1
                AND event_type <> 'thread.created'
                AND NOT (
                  event_type = 'run.updated'
                  AND json_extract(payload_json, '$.status') = 'running'
                )
                AND NOT EXISTS (
                  SELECT 1 FROM _prune_keep_sequences AS keep
                  WHERE keep.sequence = orchestration_events.sequence
                )
            `;
            return yield* readChanges();
          }),
        )
        .pipe(
          Effect.ensuring(
            sql`DROP TABLE IF EXISTS _prune_keep_sequences`.pipe(
              Effect.andThen(sql`DROP TABLE IF EXISTS _prune_stream_heads`),
              Effect.ignore,
            ),
          ),
        );
    });

    // Imported legacy threads are served from v2 rows; their v1 events and receipts have no reader.
    const pruneImportedLegacyHistory = Effect.fnUntraced(function* (
      throughSequence: number,
      throughReceiptRowId: number,
      betweenPages: Effect.Effect<void>,
    ) {
      let deletedEventCount = 0;
      let deletedReceiptCount = 0;
      let legacyReceiptsThrough = 0;
      for (let cursor = 0; ;) {
        const rows = yield* sql<{ readonly sequence: number; readonly imported: number }>`
          SELECT
            event.sequence,
            event.aggregate_kind = 'thread' AND EXISTS (
              SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import
              WHERE legacy_import.thread_id = event.stream_id
                AND legacy_import.transcript_imported_at IS NOT NULL
            ) AS imported
          FROM orchestration_events AS event
            INDEXED BY idx_orchestration_events_application_sequence
          WHERE event.application_event_version = 1
            AND event.sequence > ${cursor}
            AND event.sequence <= ${throughSequence}
          ORDER BY event.sequence ASC
          LIMIT ${PAGE_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const obsolete = rows.filter((row) => row.imported === 1).map((row) => row.sequence);
        yield* Effect.yieldNow;
        if (obsolete.length > 0) {
          yield* sql`DELETE FROM orchestration_events WHERE sequence IN ${sql.in(obsolete)}`;
          deletedEventCount += obsolete.length;
          yield* Effect.yieldNow;
        }
        yield* betweenPages;
        if (rows.length < PAGE_SIZE) break;
        cursor = rows.at(-1)?.sequence ?? cursor;
      }
      for (let cursor = 0; ;) {
        const rows = yield* sql<{
          readonly row_id: number;
          readonly command_id: string;
          readonly legacy: number;
          readonly imported: number;
        }>`
          SELECT
            receipt.rowid AS row_id,
            receipt.command_id,
            receipt.command_type = 'legacy' AND receipt.aggregate_kind = 'thread' AS legacy,
            receipt.command_type = 'legacy' AND receipt.aggregate_kind = 'thread' AND EXISTS (
              SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import
              WHERE legacy_import.thread_id = receipt.aggregate_id
                AND legacy_import.transcript_imported_at IS NOT NULL
            ) AS imported
          FROM orchestration_command_receipts AS receipt
          WHERE receipt.rowid > ${cursor} AND receipt.rowid <= ${throughReceiptRowId}
          ORDER BY receipt.rowid ASC
          LIMIT ${PAGE_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const obsolete = rows.filter((row) => row.imported === 1).map((row) => row.command_id);
        for (const row of rows) {
          if (row.legacy === 1 && row.imported === 0) legacyReceiptsThrough = row.row_id;
        }
        yield* Effect.yieldNow;
        if (obsolete.length > 0) {
          yield* sql`DELETE FROM orchestration_command_receipts WHERE command_id IN ${sql.in(obsolete)}`;
          deletedReceiptCount += obsolete.length;
          yield* Effect.yieldNow;
        }
        yield* betweenPages;
        if (rows.length < PAGE_SIZE) break;
        cursor = rows.at(-1)?.row_id ?? cursor;
      }
      return { deletedEventCount, deletedReceiptCount, legacyReceiptsThrough };
    });

    const pruneImportedLegacyHistoryOffline = Effect.fnUntraced(function* (
      throughSequence: number,
      throughReceiptRowId: number,
    ) {
      return yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* sql`
            DELETE FROM orchestration_events
            WHERE application_event_version = 1
              AND sequence <= ${throughSequence}
              AND aggregate_kind = 'thread'
              AND EXISTS (
                SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import
                WHERE legacy_import.thread_id = orchestration_events.stream_id
                  AND legacy_import.transcript_imported_at IS NOT NULL
              )
          `;
          const deletedEventCount = yield* readChanges();
          if (throughReceiptRowId <= 0) {
            return { deletedEventCount, deletedReceiptCount: 0, legacyReceiptsThrough: 0 };
          }
          yield* sql`
            DELETE FROM orchestration_command_receipts
            WHERE rowid <= ${throughReceiptRowId}
              AND command_type = 'legacy'
              AND aggregate_kind = 'thread'
              AND EXISTS (
                SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import
                WHERE legacy_import.thread_id = orchestration_command_receipts.aggregate_id
                  AND legacy_import.transcript_imported_at IS NOT NULL
              )
          `;
          const deletedReceiptCount = yield* readChanges();
          const [remaining] = yield* sql<{ readonly row_id: number }>`
            SELECT COALESCE(MAX(receipt.rowid), 0) AS row_id
            FROM orchestration_command_receipts AS receipt
            WHERE receipt.rowid <= ${throughReceiptRowId}
              AND receipt.command_type = 'legacy'
              AND receipt.aggregate_kind = 'thread'
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_legacy_imports AS legacy_import
                WHERE legacy_import.thread_id = receipt.aggregate_id
                  AND legacy_import.transcript_imported_at IS NOT NULL
              )
          `;
          return {
            deletedEventCount,
            deletedReceiptCount,
            legacyReceiptsThrough: remaining?.row_id ?? 0,
          };
        }),
      );
    });

    // A run fork shows its source's history without copying it, through any chain of forks, and a
    // pending merge-back still reads its source. Such a deleted thread keeps its content until
    // every live thread that shows it is deleted too.
    const purgeableThreads = (deletedThreadId: ThreadId | undefined) =>
      sql<{
        readonly thread_id: string;
      }>`
      WITH RECURSIVE shown(thread_id) AS (
        -- Only deleted threads are candidates, so seed from what live run forks show.
        SELECT CASE WHEN json_valid(payload_json)
          THEN json_extract(payload_json, '$.forkedFrom.threadId') END
        FROM orchestration_v2_projection_threads
        WHERE deleted_at IS NULL
          AND (CASE WHEN json_valid(payload_json)
            THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
        UNION
        SELECT transfer.source_thread_id
        FROM orchestration_v2_projection_context_transfers AS transfer
        JOIN orchestration_v2_projection_threads AS target
          ON target.thread_id = transfer.target_thread_id
        WHERE transfer.type = 'merge_back' AND transfer.status = 'pending'
          AND target.deleted_at IS NULL
        UNION
        SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId')
        FROM shown
        JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id
        WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
      ),
      candidate(thread_id) AS (${
        deletedThreadId === undefined
          ? sql`SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NOT NULL`
          : // Deleting a fork can release the deleted sources it was the last to show.
            sql`
              SELECT ${deletedThreadId}
              UNION
              SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId')
              FROM candidate
              JOIN orchestration_v2_projection_threads AS fork
                ON fork.thread_id = candidate.thread_id
              WHERE json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
            `
      })
      SELECT thread.thread_id
      FROM candidate
      JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = candidate.thread_id
      WHERE thread.deleted_at IS NOT NULL
        AND thread.thread_id NOT IN (SELECT thread_id FROM shown WHERE thread_id IS NOT NULL)
        -- Earlier effects still read the thread; a later purge or sweep takes it.
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox AS effect
          WHERE effect.thread_id = thread.thread_id
            AND effect.status IN ('pending', 'running')
            -- Title generation has its own lane and needs nothing the purge removes.
            AND effect.effect_type NOT IN ('thread-content.purge', 'thread-title.generate')
        )
        -- A live parent settles its delegated task from this child's runs.
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_subagents AS task
          JOIN orchestration_v2_projection_threads AS parent ON parent.thread_id = task.thread_id
          WHERE task.child_thread_id = thread.thread_id
            AND task.status IN ('idle', 'pending', 'running', 'waiting')
            AND parent.deleted_at IS NULL
        )
        -- The delete's own purge always runs; the sweep only takes threads with something left.
        AND ${
          deletedThreadId !== undefined
            ? sql`1 = 1`
            : sql.or([
                sql`thread.title <> ${DELETED_THREAD_TITLE}`,
                // A thread renamed to the placeholder still has its first title in thread.created.
                sql`EXISTS (
            SELECT 1 FROM orchestration_events
              INDEXED BY idx_orchestration_events_agent_stream_sequence
            WHERE application_event_version = 2
              AND aggregate_kind = 'thread'
              AND stream_id = thread.thread_id
              AND event_type IN ('thread.created', 'thread.deleted')
              AND json_extract(payload_json, '$.title') IS NOT ${DELETED_THREAD_TITLE}
          )`,
                sql`json_type(thread.payload_json, '$.guestShare') IS NOT NULL`,
                // An interrupted pass leaves events the purge does not keep.
                sql`EXISTS (
                  SELECT 1 FROM orchestration_events
                    INDEXED BY idx_orchestration_events_agent_stream_sequence
                  WHERE application_event_version = 2
                    AND aggregate_kind = 'thread'
                    AND stream_id = thread.thread_id
                    AND event_type NOT IN ('thread.created', 'thread.deleted')
                    AND NOT (
                      event_type = 'run.updated'
                      AND json_extract(payload_json, '$.status') = 'running'
                    )
                )`,
                // The purge deletes settled requests and clears a failed one's error.
                sql`EXISTS (
                  SELECT 1 FROM orchestration_v2_effect_outbox AS effect
                  WHERE effect.thread_id = thread.thread_id
                    AND effect.effect_type <> 'thread-content.purge'
                    AND (
                      effect.status IN ('succeeded', 'cancelled')
                      OR (effect.status = 'failed' AND effect.last_error IS NOT NULL)
                    )
                )`,
                ...DELETED_THREAD_CONTENT_TABLES.map(
                  (table) =>
                    sql`EXISTS (SELECT 1 FROM ${sql(table)} WHERE thread_id = thread.thread_id)`,
                ),
              ])
        }
    `.pipe(NodeSqliteClient.readOnly);

    const purgeThreads = Effect.fnUntraced(function* (
      deletedThreadId: ThreadId | undefined,
      betweenPages: Effect.Effect<void>,
    ) {
      const threads = yield* purgeableThreads(deletedThreadId);
      const now = DateTime.formatIso(yield* DateTime.now);
      let purged = 0;
      // Each statement commits on its own, so a huge thread never holds the writer for long.
      const drain = Effect.fnUntraced(function* (
        deleteBatch: Effect.Effect<ReadonlyArray<unknown>, SqlError.SqlError>,
      ) {
        for (;;) {
          const rows = yield* deleteBatch;
          purged += rows.length;
          yield* Effect.yieldNow;
          yield* betweenPages;
          if (rows.length < PURGE_BATCH_SIZE) return;
        }
      });
      for (const { thread_id: threadId } of threads) {
        // A re-import restores a deleted thread in one transaction, and each statement here
        // commits on its own, so each checks again that the thread is still deleted.
        const stillDeleted = sql`EXISTS (
          SELECT 1 FROM orchestration_v2_projection_threads
          WHERE thread_id = ${threadId} AND deleted_at IS NOT NULL
        )`;
        const tombstone = sql`(
          SELECT json_remove(json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE}), '$.guestShare')
          FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}
        )`;
        yield* sql`
          UPDATE orchestration_events
          SET payload_json = json_remove(
            json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE}),
            '$.guestShare'
          )
          WHERE application_event_version = 2
            AND aggregate_kind = 'thread'
            AND stream_id = ${threadId}
            AND event_type IN ('thread.created', 'thread.deleted')
            AND ${stillDeleted}
        `;
        // The head row only holds the stream's position, so any other head becomes the tombstone.
        // First, so the head never borrows a prompt from an anchor already deleted below.
        yield* sql`
          UPDATE orchestration_events
          SET event_type = 'thread.deleted', payload_json = ${tombstone}, metadata_json = '{}'
          WHERE sequence = (
              SELECT MAX(sequence) FROM orchestration_events
              WHERE application_event_version = 2
                AND aggregate_kind = 'thread'
                AND stream_id = ${threadId}
            )
            AND event_type NOT IN ('thread.created', 'thread.deleted')
            AND NOT (
              event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running'
            )
            AND ${stillDeleted}
        `;
        for (const table of DELETED_THREAD_CONTENT_TABLES) {
          yield* drain(sql`
            DELETE FROM ${sql(table)}
            WHERE rowid IN (
              SELECT rowid FROM ${sql(table)} WHERE thread_id = ${threadId} LIMIT ${PURGE_BATCH_SIZE}
            )
              AND ${stillDeleted}
            RETURNING 1 AS purged
          `);
        }
        // Keep only what the pruner keeps for any stream: replay still delivers the deletion.
        yield* drain(sql`
          DELETE FROM orchestration_events
          WHERE sequence IN (
            SELECT sequence FROM orchestration_events
              INDEXED BY idx_orchestration_events_agent_stream_sequence
            WHERE application_event_version = 2
              AND aggregate_kind = 'thread'
              AND stream_id = ${threadId}
              AND event_type NOT IN ('thread.created', 'thread.deleted')
              AND NOT (
                event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running'
              )
              AND sequence < (
                SELECT MAX(sequence) FROM orchestration_events
                WHERE application_event_version = 2
                  AND aggregate_kind = 'thread'
                  AND stream_id = ${threadId}
              )
            -- Newest first: a row borrowing its prompt goes before the anchor it borrows from.
            ORDER BY sequence DESC
            LIMIT ${PURGE_BATCH_SIZE}
          )
            AND ${stillDeleted}
          RETURNING 1 AS purged
        `);
        // Settled requests can hold answers, feedback, and titles. A failed one stays as the
        // marker that keeps a deleted thread's worktree, so only its text goes.
        yield* sql`
          DELETE FROM orchestration_v2_effect_outbox
          WHERE thread_id = ${threadId} AND status IN ('succeeded', 'cancelled')
            AND ${stillDeleted}
        `;
        yield* sql`
          UPDATE orchestration_v2_effect_outbox
          SET payload_json = CASE
            WHEN json_type(payload_json, '$.title') = 'text'
              THEN json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE})
            ELSE json_remove(payload_json, '$.feedback', '$.answers')
          END,
            last_error = NULL
          WHERE thread_id = ${threadId} AND status = 'failed' AND ${stillDeleted}
        `;
        // Its v1 events then go with the imported-history prune, and no import refills it.
        yield* sql`
          UPDATE orchestration_v2_legacy_imports
          SET transcript_imported_at = ${now}
          WHERE thread_id = ${threadId} AND transcript_imported_at IS NULL AND ${stillDeleted}
        `;
        // Last, because the new title is what marks the purge as done.
        yield* sql`
          UPDATE projection_threads SET title = ${DELETED_THREAD_TITLE}
          WHERE thread_id = ${threadId} AND ${stillDeleted}
        `;
        yield* sql`
          UPDATE orchestration_v2_projection_threads
          SET title = ${DELETED_THREAD_TITLE}, payload_json = ${tombstone}
          WHERE thread_id = ${threadId} AND deleted_at IS NOT NULL
        `;
      }
      return purged;
    });

    const purgeThreadsOffline = Effect.fnUntraced(function* () {
      const threads = yield* purgeableThreads(undefined);
      if (threads.length === 0) return 0;
      const now = DateTime.formatIso(yield* DateTime.now);
      return yield* sql.withTransaction(
        Effect.gen(function* () {
          let purged = 0;
          for (const { thread_id: threadId } of threads) {
            const tombstone = sql`(
              SELECT json_remove(json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE}), '$.guestShare')
              FROM orchestration_v2_projection_threads WHERE thread_id = ${threadId}
            )`;
            yield* sql`
              UPDATE orchestration_events
              SET payload_json = json_remove(
                json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE}),
                '$.guestShare'
              )
              WHERE application_event_version = 2
                AND aggregate_kind = 'thread'
                AND stream_id = ${threadId}
                AND event_type IN ('thread.created', 'thread.deleted')
            `;
            yield* sql`
              UPDATE orchestration_events
              SET event_type = 'thread.deleted', payload_json = ${tombstone}, metadata_json = '{}'
              WHERE sequence = (
                  SELECT MAX(sequence) FROM orchestration_events
                  WHERE application_event_version = 2
                    AND aggregate_kind = 'thread'
                    AND stream_id = ${threadId}
                )
                AND event_type NOT IN ('thread.created', 'thread.deleted')
                AND NOT (
                  event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running'
                )
            `;
            for (const table of DELETED_THREAD_CONTENT_TABLES) {
              yield* sql`DELETE FROM ${sql(table)} WHERE thread_id = ${threadId}`;
              purged += yield* readChanges();
            }
            yield* sql`
              DELETE FROM orchestration_events
              WHERE application_event_version = 2
                AND aggregate_kind = 'thread'
                AND stream_id = ${threadId}
                AND event_type NOT IN ('thread.created', 'thread.deleted')
                AND NOT (
                  event_type = 'run.updated' AND json_extract(payload_json, '$.status') = 'running'
                )
                AND sequence < (
                  SELECT MAX(sequence) FROM orchestration_events
                  WHERE application_event_version = 2
                    AND aggregate_kind = 'thread'
                    AND stream_id = ${threadId}
                )
            `;
            purged += yield* readChanges();
            yield* sql`
              DELETE FROM orchestration_v2_effect_outbox
              WHERE thread_id = ${threadId} AND status IN ('succeeded', 'cancelled')
            `;
            yield* sql`
              UPDATE orchestration_v2_effect_outbox
              SET payload_json = CASE
                WHEN json_type(payload_json, '$.title') = 'text'
                  THEN json_set(payload_json, '$.title', ${DELETED_THREAD_TITLE})
                ELSE json_remove(payload_json, '$.feedback', '$.answers')
              END,
                last_error = NULL
              WHERE thread_id = ${threadId} AND status = 'failed'
            `;
            yield* sql`
              UPDATE orchestration_v2_legacy_imports
              SET transcript_imported_at = ${now}
              WHERE thread_id = ${threadId} AND transcript_imported_at IS NULL
            `;
            yield* sql`
              UPDATE projection_threads SET title = ${DELETED_THREAD_TITLE}
              WHERE thread_id = ${threadId}
            `;
            yield* sql`
              UPDATE orchestration_v2_projection_threads
              SET title = ${DELETED_THREAD_TITLE}, payload_json = ${tombstone}
              WHERE thread_id = ${threadId} AND deleted_at IS NOT NULL
            `;
          }
          return purged;
        }),
      );
    });

    const purgeDeletedThread: ProjectionMaintenanceV2Shape["purgeDeletedThread"] = (threadId) =>
      purgeThreads(threadId, Effect.void).pipe(
        Effect.withSpan("ProjectionMaintenance.purgeDeletedThread"),
        Effect.mapError(
          (cause) => new ProjectionMaintenanceError({ operation: "purge deleted thread", cause }),
        ),
      );

    const truncateStaleEventPayloads = Effect.fnUntraced(function* (options: {
      readonly cursorName: string;
      readonly after: number;
      readonly cutoffIso: string;
      readonly matching: Statement.Fragment;
      readonly head: number;
      readonly now: DateTime.Utc;
      readonly betweenPages: Effect.Effect<void>;
    }) {
      let truncatedEventCount = 0;
      let afterSequence = options.after;
      while (afterSequence < options.head) {
        let windowEnd = Math.min(afterSequence + TRUNCATE_SCAN_WINDOW, options.head);
        // Stop before the first candidate still too new, so the stored cursor never passes a row
        // that can still expire. An older-stamped row behind it waits until that one expires.
        const fresh = yield* sql<{ readonly sequence: number | null }>`
          SELECT MIN(sequence) AS sequence
          FROM orchestration_events NOT INDEXED
          WHERE sequence > ${afterSequence}
            AND sequence <= ${windowEnd}
            AND application_event_version = 2
            AND aggregate_kind = 'thread'
            AND event_type = 'turn-item.updated'
            AND occurred_at >= ${options.cutoffIso}
        `.pipe(NodeSqliteClient.readOnly);
        const firstFresh = fresh[0]?.sequence ?? null;
        if (firstFresh !== null) windowEnd = firstFresh - 1;
        const rows = yield* sql<{ readonly sequence: number; readonly item_type: string }>`
          SELECT sequence, json_extract(payload_json, '$.type') AS item_type
          FROM orchestration_events NOT INDEXED
          WHERE sequence > ${afterSequence}
            AND sequence <= ${windowEnd}
            AND application_event_version = 2
            AND aggregate_kind = 'thread'
            AND event_type = 'turn-item.updated'
            AND occurred_at < ${options.cutoffIso}
            AND json_valid(payload_json)
            AND json_extract(payload_json, '$.type') IN ('command_execution', 'dynamic_tool', 'file_search', 'web_search')
            AND json_extract(payload_json, '$.status') IN ('completed', 'failed', 'cancelled', 'interrupted')
            AND (
              (json_extract(payload_json, '$.type') IN ('command_execution', 'dynamic_tool') AND json_type(payload_json, '$.output') IS NOT NULL)
              OR (json_extract(payload_json, '$.type') IN ('file_search', 'web_search') AND json_type(payload_json, '$.results') IS NOT NULL)
            )
            AND ${options.matching}
          ORDER BY sequence
          LIMIT ${TRUNCATE_BATCH_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const outputSequences = rows
          .filter(
            (row) => row.item_type === "command_execution" || row.item_type === "dynamic_tool",
          )
          .map((row) => row.sequence);
        const resultsSequences = rows
          .filter((row) => row.item_type === "file_search" || row.item_type === "web_search")
          .map((row) => row.sequence);
        // The projected item may have changed since the read, so ask again in the write.
        if (outputSequences.length > 0) {
          const updated = yield* sql`
            UPDATE orchestration_events
            SET payload_json = json_remove(payload_json, '$.output', '$.outputRef')
            WHERE ${sql.in("sequence", outputSequences)}
              AND ${options.matching}
            RETURNING sequence
          `;
          truncatedEventCount += updated.length;
        }
        if (resultsSequences.length > 0) {
          const updated = yield* sql`
            UPDATE orchestration_events
            SET payload_json = json_remove(payload_json, '$.results')
            WHERE ${sql.in("sequence", resultsSequences)}
              AND ${options.matching}
            RETURNING sequence
          `;
          truncatedEventCount += updated.length;
        }
        const pageFull = rows.length === TRUNCATE_BATCH_SIZE;
        const nextSequence = pageFull ? rows.at(-1)!.sequence : windowEnd;
        // Saved per page, so an interrupted first pass does not start over.
        if (nextSequence > afterSequence) {
          yield* writeMetadata(options.cursorName, nextSequence, options.now);
        }
        afterSequence = nextSequence;
        yield* options.betweenPages;
        if (firstFresh !== null && !pageFull) break;
      }

      return { truncatedEventCount, through: afterSequence };
    });

    const truncateStaleTurnItemPayloads = Effect.fnUntraced(function* (
      cutoffIso: string,
      betweenPages: Effect.Effect<void>,
      options: {
        readonly offline: boolean;
        // Large outputs that expire before the rest, when early truncation is on.
        readonly large: { readonly cutoffIso: string; readonly thresholdBytes: number } | undefined;
        readonly eventsThrough: number;
        readonly largeEventsThrough: number;
        readonly turnItemsCursor: number;
        readonly turnItemsEnd: number;
        readonly head: number;
        readonly now: DateTime.Utc;
      },
    ) {
      let truncatedTurnItemCount = 0;
      const large = options.large;
      const latestCutoffIso = large?.cutoffIso ?? cutoffIso;
      // A spilled output is only a preview in the database, so it never expires early.
      const expiredOrLargeTurnItem = large
        ? sql`(
              updated_at < ${cutoffIso}
              OR (json_type(payload_json, '$.outputRef') IS NULL
                AND length(CAST(json_extract(payload_json, CASE
                  WHEN type IN ('command_execution', 'dynamic_tool') THEN '$.output' ELSE '$.results'
                END) AS BLOB)) > ${large.thresholdBytes})
            )`
        : sql`1 = 1`;
      const bounds = yield* sql<{ readonly row_id: number }>`
        SELECT COALESCE(MAX(rowid), 0) AS row_id FROM orchestration_v2_projection_turn_items
      `.pipe(NodeSqliteClient.readOnly);
      const maxRowid = bounds[0]?.row_id ?? 0;
      // A missing end starts a new cycle. Deleted tail rows can leave the table short of a saved one.
      let cycleEnd = options.turnItemsEnd > 0 ? options.turnItemsEnd : maxRowid;
      // An offline pass is a deliberate full compaction.
      let afterRowid = options.offline ? 0 : Math.max(0, options.turnItemsCursor);
      if (options.offline || afterRowid >= Math.min(cycleEnd, maxRowid)) {
        afterRowid = 0;
        cycleEnd = maxRowid;
      }
      const scanEnd = Math.min(cycleEnd, maxRowid);
      const windowBudget = options.offline
        ? Number.POSITIVE_INFINITY
        : TRUNCATE_TURN_ITEM_WINDOWS_PER_PASS;
      for (let windows = 0; afterRowid < scanEnd && windows < windowBudget; windows += 1) {
        const windowEnd = Math.min(afterRowid + TRUNCATE_SCAN_WINDOW, scanEnd);
        const rows = yield* sql<{ readonly rowid: number; readonly type: string }>`
          SELECT rowid, type
          FROM orchestration_v2_projection_turn_items NOT INDEXED
          WHERE rowid > ${afterRowid}
            AND rowid <= ${windowEnd}
            AND type IN ('command_execution', 'dynamic_tool', 'file_search', 'web_search')
            AND status IN ('completed', 'failed', 'cancelled', 'interrupted')
            AND inline_work_output = 0
            AND updated_at < ${latestCutoffIso}
            AND json_valid(payload_json)
            AND (
              (type IN ('command_execution', 'dynamic_tool') AND json_type(payload_json, '$.output') IS NOT NULL)
              OR (type IN ('file_search', 'web_search') AND json_type(payload_json, '$.results') IS NOT NULL)
            )
            AND ${expiredOrLargeTurnItem}
          ORDER BY rowid
          LIMIT ${TRUNCATE_BATCH_SIZE}
        `.pipe(NodeSqliteClient.readOnly);
        const outputRowids = rows
          .filter((row) => row.type === "command_execution" || row.type === "dynamic_tool")
          .map((row) => row.rowid);
        const resultsRowids = rows
          .filter((row) => row.type === "file_search" || row.type === "web_search")
          .map((row) => row.rowid);
        // The rows were read outside the write, so a row that changed since must still qualify.
        const stillExpired = sql`inline_work_output = 0
          AND status IN ('completed', 'failed', 'cancelled', 'interrupted')
          AND updated_at < ${latestCutoffIso}
          AND json_valid(payload_json)
          AND ${expiredOrLargeTurnItem}`;
        if (outputRowids.length > 0) {
          const updated = yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_remove(payload_json, '$.output', '$.outputRef')
            WHERE ${sql.in("rowid", outputRowids)}
              AND type IN ('command_execution', 'dynamic_tool')
              AND ${stillExpired}
            RETURNING rowid
          `;
          truncatedTurnItemCount += updated.length;
        }
        if (resultsRowids.length > 0) {
          const updated = yield* sql`
            UPDATE orchestration_v2_projection_turn_items
            SET payload_json = json_remove(payload_json, '$.results')
            WHERE ${sql.in("rowid", resultsRowids)}
              AND type IN ('file_search', 'web_search')
              AND ${stillExpired}
            RETURNING rowid
          `;
          truncatedTurnItemCount += updated.length;
        }
        // A full page may leave matches behind in the same window.
        afterRowid = rows.length < TRUNCATE_BATCH_SIZE ? windowEnd : rows.at(-1)!.rowid;
        yield* betweenPages;
      }
      const cycleDone = afterRowid >= scanEnd;
      yield* writeMetadata(TOOL_OUTPUT_TURN_ITEMS_CURSOR, cycleDone ? 0 : afterRowid, options.now);
      yield* writeMetadata(TOOL_OUTPUT_TURN_ITEMS_END, cycleDone ? 0 : cycleEnd, options.now);

      // Events carry no inline_work_output column, so ask the projected item.
      const notInlineWorkOutput = sql`NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items AS inline_item
        WHERE inline_item.turn_item_id = json_extract(orchestration_events.payload_json, '$.id')
          AND inline_item.inline_work_output = 1
      )`;
      const general = yield* truncateStaleEventPayloads({
        cursorName: TOOL_OUTPUT_EVENTS_THROUGH,
        after: options.eventsThrough,
        cutoffIso,
        matching: notInlineWorkOutput,
        head: options.head,
        now: options.now,
        betweenPages,
      });
      let truncatedEventCount = general.truncatedEventCount;
      if (large) {
        const early = yield* truncateStaleEventPayloads({
          cursorName: LARGE_OUTPUT_EVENTS_THROUGH,
          after: Math.max(options.largeEventsThrough, general.through),
          cutoffIso: large.cutoffIso,
          matching: sql`json_type(payload_json, '$.outputRef') IS NULL
            AND length(CAST(json_extract(payload_json, CASE
              WHEN json_extract(payload_json, '$.type') IN ('command_execution', 'dynamic_tool')
              THEN '$.output' ELSE '$.results'
            END) AS BLOB)) > ${large.thresholdBytes}
            AND ${notInlineWorkOutput}`,
          head: options.head,
          now: options.now,
          betweenPages,
        });
        truncatedEventCount += early.truncatedEventCount;
      }

      return { truncatedTurnItemCount, truncatedEventCount };
    });

    // Which of these blobs a turn item or event still points at. Read in windows off the writer.
    const readReferencedBlobs = Effect.fnUntraced(function* (
      candidates: ReadonlySet<string>,
      betweenPages: Effect.Effect<void>,
    ) {
      const referenced = new Set<string>();
      const collect = (rows: ReadonlyArray<{ readonly sha256: unknown }>) => {
        for (const { sha256 } of rows) {
          if (typeof sha256 === "string" && candidates.has(sha256)) referenced.add(sha256);
        }
      };
      const bounds = yield* sql<{ readonly row_id: number; readonly sequence: number }>`
        SELECT
          COALESCE((SELECT MAX(rowid) FROM orchestration_v2_projection_turn_items), 0) AS row_id,
          COALESCE((SELECT MAX(sequence) FROM orchestration_events), 0) AS sequence
      `.pipe(NodeSqliteClient.readOnly);
      const maxRowid = bounds[0]?.row_id ?? 0;
      for (let cursor = 0; cursor < maxRowid; cursor += REFERENCE_SCAN_WINDOW) {
        collect(
          yield* sql<{ readonly sha256: unknown }>`
            SELECT json_extract(payload_json, '$.outputRef.sha256') AS sha256
            FROM orchestration_v2_projection_turn_items NOT INDEXED
            WHERE rowid > ${cursor}
              AND rowid <= ${cursor + REFERENCE_SCAN_WINDOW}
              AND instr(payload_json, '"outputRef"') > 0
              AND json_valid(payload_json)
          `.pipe(NodeSqliteClient.readOnly),
        );
        yield* betweenPages;
      }
      const head = bounds[0]?.sequence ?? 0;
      for (let cursor = 0; cursor < head; cursor += REFERENCE_SCAN_WINDOW) {
        collect(
          yield* sql<{ readonly sha256: unknown }>`
            SELECT json_extract(payload_json, '$.outputRef.sha256') AS sha256
            FROM orchestration_events
            WHERE sequence > ${cursor}
              AND sequence <= ${cursor + REFERENCE_SCAN_WINDOW}
              AND instr(payload_json, '"outputRef"') > 0
              AND json_valid(payload_json)
          `.pipe(NodeSqliteClient.readOnly),
        );
        yield* betweenPages;
      }
      return referenced;
    });

    // Which of these blobs an archive database still points at. Archives made before pin markers
    // have only their rows to say so. Any archive that cannot be read fails the whole cleanup.
    const readArchivedReferences = Effect.fnUntraced(function* (
      candidates: ReadonlySet<string>,
      stateDir: string,
      betweenPages: Effect.Effect<void>,
    ) {
      const referenced = new Set<string>();
      for (const path of yield* Effect.promise(() => listArchiveDatabases(stateDir))) {
        yield* Effect.gen(function* () {
          const context = yield* Layer.build(
            // Off the event loop on the writer worker: archives are not WAL, which readers require.
            NodeSqliteClient.layer({ filename: path, readonly: true, writerWorker: true }),
          );
          const archive = Context.get(context, SqlClient.SqlClient);
          const tables = yield* archive<{ readonly name: string }>`
            SELECT name FROM sqlite_master
            WHERE type = 'table' AND name IN (${TURN_ITEMS_TABLE}, ${EVENTS_TABLE})
          `;
          // Archive tables are copies without keys, so both page by rowid.
          for (const { name } of tables) {
            const bounds = yield* archive<{ readonly row_id: number }>`
              SELECT COALESCE(MAX(rowid), 0) AS row_id FROM ${archive(name)}
            `;
            const maxRowid = bounds[0]?.row_id ?? 0;
            for (let cursor = 0; cursor < maxRowid; cursor += REFERENCE_SCAN_WINDOW) {
              const rows = yield* archive<{ readonly sha256: unknown }>`
                SELECT json_extract(payload_json, '$.outputRef.sha256') AS sha256
                FROM ${archive(name)}
                WHERE rowid > ${cursor}
                  AND rowid <= ${cursor + REFERENCE_SCAN_WINDOW}
                  AND instr(payload_json, '"outputRef"') > 0
                  AND json_valid(payload_json)
              `;
              for (const { sha256 } of rows) {
                if (typeof sha256 === "string" && candidates.has(sha256)) referenced.add(sha256);
              }
              yield* betweenPages;
            }
          }
        }).pipe(Effect.scoped);
      }
      return referenced;
    });

    // A pass prunes through the mark the previous pass left once that mark is a day old, so
    // at least RETAINED_EVENT_HISTORY of events always remains. Receipts stay for idempotency.
    const pruneEventStore = Effect.fn("ProjectionMaintenance.pruneEventStore")(
      function* (
        betweenPages: Effect.Effect<void> = Effect.void,
        options?: { readonly offline?: boolean },
      ) {
        const offline = options?.offline === true;
        const now = yield* DateTime.now;
        const metadata = yield* sql<MetadataRow>`
          SELECT projection_name, last_sequence, updated_at
          FROM orchestration_v2_projection_metadata
          WHERE projection_name IN (
            'thread-projections', ${EVENT_LOG_PRUNE_MARK}, ${EVENT_LOG_PRUNED_THROUGH},
            ${LEGACY_RECEIPTS_THROUGH}, ${TOOL_OUTPUT_EVENTS_THROUGH}, ${LARGE_OUTPUT_EVENTS_THROUGH},
            ${TOOL_OUTPUT_TURN_ITEMS_CURSOR}, ${TOOL_OUTPUT_TURN_ITEMS_END}
          )
        `.pipe(NodeSqliteClient.readOnly);
        const read = (name: string) => metadata.find((row) => row.projection_name === name);
        const projected = read("thread-projections")?.last_sequence ?? 0;
        const mark = read(EVENT_LOG_PRUNE_MARK);
        const prunedThrough = read(EVENT_LOG_PRUNED_THROUGH)?.last_sequence ?? 0;
        // Fixed bounds: foreground commits during the pass wait for the next one.
        const bounds = yield* sql<{ readonly sequence: number; readonly receipt_row_id: number }>`
          SELECT
            COALESCE((SELECT MAX(sequence) FROM orchestration_events), 0) AS sequence,
            COALESCE((SELECT MAX(rowid) FROM orchestration_command_receipts), 0) AS receipt_row_id
        `.pipe(NodeSqliteClient.readOnly);
        const head = bounds[0]?.sequence ?? 0;

        let deletedEventCount = 0;
        let prunedThroughAfter = prunedThrough;
        let backlogSequenceSpan = 0;
        const markIsDue =
          mark !== undefined &&
          DateTime.toEpochMillis(now) - Date.parse(mark.updated_at) >=
            Duration.toMillis(RETAINED_EVENT_HISTORY);
        if (mark !== undefined && markIsDue) {
          const throughSequence = Math.max(Math.min(mark.last_sequence, projected), prunedThrough);
          prunedThroughAfter = throughSequence;
          // Expired by age but not yet covered by projections: they stay for the next pass.
          // Sequence span (gaps possible), not a row count; a COUNT(*) would scan the whole table.
          backlogSequenceSpan = Math.max(0, mark.last_sequence - throughSequence);
          if (throughSequence > prunedThrough) {
            // Publish the boundary first so resuming clients take a snapshot, never a partial replay.
            yield* writeMetadata(EVENT_LOG_PRUNED_THROUGH, throughSequence, now);
          }
          deletedEventCount += offline
            ? yield* pruneEventsOffline(throughSequence, head)
            : yield* pruneEvents(throughSequence, head, betweenPages);
        }
        // While a backlog remains, keep the old mark so it stays due and the next catch-up pass
        // prunes it as soon as projections advance, instead of waiting another retention period.
        if (mark === undefined || (markIsDue && backlogSequenceSpan === 0)) {
          yield* writeMetadata(EVENT_LOG_PRUNE_MARK, head, now);
        }

        // Catches threads deleted before purging existed, and any purge a crash interrupted.
        // It runs first so the legacy prune below takes the v1 events of threads it marks.
        const purgedRowCount = offline
          ? yield* purgeThreadsOffline()
          : yield* purgeThreads(undefined, betweenPages);

        const receiptRowId = bounds[0]?.receipt_row_id ?? 0;
        const legacyReceiptsThrough = read(LEGACY_RECEIPTS_THROUGH)?.last_sequence;
        const throughReceiptRowId = Math.min(receiptRowId, legacyReceiptsThrough ?? receiptRowId);
        const legacy = offline
          ? yield* pruneImportedLegacyHistoryOffline(head, throughReceiptRowId)
          : yield* pruneImportedLegacyHistory(head, throughReceiptRowId, betweenPages);
        deletedEventCount += legacy.deletedEventCount;
        if (legacy.legacyReceiptsThrough !== legacyReceiptsThrough) {
          yield* writeMetadata(LEGACY_RECEIPTS_THROUGH, legacy.legacyReceiptsThrough, now);
        }

        const cutoffBefore = (history: Duration.Duration) =>
          DateTime.formatIso(DateTime.subtract(now, { milliseconds: Duration.toMillis(history) }));
        const cutoffIso = cutoffBefore(toolOutputRetention.history);
        // Nothing to do early unless large outputs expire before the rest.
        const large =
          toolOutputRetention.large &&
          Duration.toMillis(toolOutputRetention.large.history) <
            Duration.toMillis(toolOutputRetention.history)
            ? {
                cutoffIso: cutoffBefore(toolOutputRetention.large.history),
                thresholdBytes: toolOutputRetention.large.thresholdBytes,
              }
            : undefined;
        const truncated = yield* truncateStaleTurnItemPayloads(
          cutoffIso,
          offline ? Effect.void : betweenPages,
          {
            offline,
            large,
            eventsThrough: read(TOOL_OUTPUT_EVENTS_THROUGH)?.last_sequence ?? 0,
            largeEventsThrough: read(LARGE_OUTPUT_EVENTS_THROUGH)?.last_sequence ?? 0,
            turnItemsCursor: read(TOOL_OUTPUT_TURN_ITEMS_CURSOR)?.last_sequence ?? 0,
            turnItemsEnd: read(TOOL_OUTPUT_TURN_ITEMS_END)?.last_sequence ?? 0,
            head,
            now,
          },
        );

        // After truncation, which is what drops most references. A failure waits for the next pass.
        if (toolOutputBlobsDir !== undefined) {
          const pause = offline ? Effect.void : betweenPages;
          yield* removeOrphanBlobs(toolOutputBlobsDir, (candidates) =>
            Effect.gen(function* () {
              const live = yield* readReferencedBlobs(candidates, pause);
              if (config === undefined) return live;
              const archived = yield* readArchivedReferences(candidates, config.stateDir, pause);
              return new Set([...live, ...archived]);
            }),
          ).pipe(
            // Opening a damaged archive can die rather than fail; either way nothing is removed.
            Effect.catchCause((cause) =>
              Cause.hasInterrupts(cause)
                ? Effect.failCause(cause as Cause.Cause<never>)
                : Effect.logWarning("Orphan tool output cleanup failed", { cause }),
            ),
          );
        }

        const freelistRows = yield* sql<{ readonly freelist_count: number }>`PRAGMA freelist_count`;
        const pageSizeRows = yield* sql<{ readonly page_size: number }>`PRAGMA page_size`;
        const reclaimableBytes =
          (freelistRows[0]?.freelist_count ?? 0) * (pageSizeRows[0]?.page_size ?? 0);

        return {
          deletedEventCount,
          deletedReceiptCount: legacy.deletedReceiptCount,
          purgedRowCount,
          truncatedTurnItemCount: truncated.truncatedTurnItemCount,
          truncatedEventCount: truncated.truncatedEventCount,
          reclaimableBytes,
          headSequence: head,
          prunedThrough: prunedThroughAfter,
          retainedSequenceSpan: Math.max(0, head - prunedThroughAfter),
          backlogSequenceSpan,
          hasMoreExpired: backlogSequenceSpan > 0,
        };
      },
      Effect.mapError(
        (cause) => new ProjectionMaintenanceError({ operation: "prune event store", cause }),
      ),
    );

    return ProjectionMaintenanceV2.of({ pruneEventStore, purgeDeletedThread });
  }),
);
