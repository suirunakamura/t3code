# Projected turn-item output compression

New servers read both formats. Start with `T3_SQLITE_COMPRESS_TURN_ITEM_OUTPUT` unset. Setting it to
`1` enables gzip writes for eligible completed tool items on the live projection. The event log
and existing rows keep their current format until a projection row is rewritten. The writer stores
the compressed form only when it saves bytes after base64 and JSON overhead. Its input range is
4 KiB to 8 MiB of encoded output.

Inline dynamic tools and preview-recording attachment candidates stay in plain JSON because the
shell and attachment cleanup inspect their output in SQL. The FTS index reads message text from
`orchestration_v2_projection_messages`. Archive databases copy projection rows in their stored
format. A server with the dual-format reader can open either archive format.

Resolve compatibility with external SQLite consumers before enabling writes. The workspace
scripts `rule_compliance_audit.py` and `parent_resume_observation.py` inspect the original output.
`compact_statev2.py` can replace it in place and must remove the compression marker if it does.
External export tools that copy rows must preserve the full payload or expand the output.

## Downgrade

Stop new compressed writes by unsetting the flag. An older server can read the database directly
if it has no compressed turn items. After compressed writes, use the new reader or expand those
rows before opening the database in an older server.

With the app stopped, make a consistent SQLite backup of the state database. Keep the source
intact and run the following from the new source checkout on the backup. Repeat for each archive
the older server will open. The command rewrites the output and removes its format marker. It
preserves row IDs. If it stops partway, rerun on the same copy or take a fresh backup. Allow space
for the expanded rows.

```sh
node --input-type=module - /absolute/path/to/offline-copy.sqlite <<'JS'
import { statSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import {
  decompressTurnItemPayload,
  outputCompressionPath,
} from "./apps/server/src/orchestration-v2/turnItemOutputCompression.ts";

const file = process.argv[2];
if (!file || !statSync(file).isFile()) throw new Error("Expected an offline SQLite copy");

const table = "orchestration_v2_projection_turn_items";
const compressed = "CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, ?) IS 1 ELSE 0 END";
const db = new DatabaseSync(file);
try {
  const page = db.prepare(`SELECT rowid FROM ${table}
    WHERE rowid > ? AND ${compressed} ORDER BY rowid LIMIT 128`);
  const read = db.prepare(`SELECT payload_json FROM ${table} WHERE rowid = ?`);
  const write = db.prepare(`UPDATE ${table} SET payload_json = ? WHERE rowid = ?`);
  let after = 0;
  let changed = 0;
  for (;;) {
    const rows = page.all(after, outputCompressionPath);
    if (rows.length === 0) break;
    db.exec("BEGIN IMMEDIATE");
    try {
      for (const { rowid } of rows) {
        const { payload_json } = read.get(rowid);
        const plain = decompressTurnItemPayload(payload_json);
        if (plain === payload_json) throw new Error(`Could not expand row ${rowid}`);
        write.run(plain, rowid);
        after = rowid;
        changed++;
      }
      db.exec("COMMIT");
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
  }
  const remaining = db
    .prepare(`SELECT COUNT(*) AS n FROM ${table} WHERE ${compressed}`)
    .get(outputCompressionPath).n;
  if (remaining !== 0) throw new Error(`${remaining} compressed rows remain`);
  db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
  console.log(`Expanded ${changed} rows. Compressed rows remaining: ${remaining}.`);
} finally {
  db.close();
}
JS
```

Use the expanded copy for the downgrade after the command reports zero compressed rows. Keep the
original backup and the tool-output blob directory. The expansion leaves `outputRef` intact.

## Restoring turn-item indexes

`getTurnItemTail` and `readCommandPrompts` name the window and fold indexes using `INDEXED BY`.
Keep both in the live database. If either is missing, restore it offline using the current
definition from [migration 139](../../apps/server/src/persistence/Migrations/139_TurnItemFoldPlanningIndexes.ts).
For an existing database with the early, larger fold index from that migration, take its original
DDL from `sqlite_schema.sql` before any manual recreation.

```sql
CREATE INDEX IF NOT EXISTS orchestration_v2_projection_turn_items_window_ordinal_idx
ON orchestration_v2_projection_turn_items(
  thread_id, ordinal, turn_item_id, run_id, type, status, node_id, inline_work_output
)
WHERE inline_work_output >= 0;

CREATE INDEX IF NOT EXISTS orchestration_v2_projection_turn_items_fold_run_idx
ON orchestration_v2_projection_turn_items(
  run_id, ordinal, turn_item_id, thread_id, type, status, node_id, parent_item_id,
  inline_work_output
)
WHERE inline_work_output >= 0;
```
