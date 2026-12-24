import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// Nullable 4-timestamp recording columns (submitted_at / ready_at) so wait-minus-lower-bound
// analysis can distinguish submission, prerequisite readiness, execution start, and end without
// altering existing row semantics. Existing rows stay NULL (treated as UNKNOWN by observers).
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE workflow_runs ADD COLUMN submitted_at TEXT`;
  yield* sql`ALTER TABLE workflow_runs ADD COLUMN ready_at TEXT`;
  yield* sql`ALTER TABLE workflow_steps ADD COLUMN submitted_at TEXT`;
  yield* sql`ALTER TABLE workflow_steps ADD COLUMN ready_at TEXT`;
  yield* sql`ALTER TABLE orchestration_v2_projection_runs ADD COLUMN ready_at TEXT`;
});
