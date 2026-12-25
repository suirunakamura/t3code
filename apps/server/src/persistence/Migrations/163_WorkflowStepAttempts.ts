import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE workflow_step_attempts (
      run_id TEXT NOT NULL,
      name TEXT NOT NULL,
      attempt INTEGER NOT NULL,
      started_at TEXT NOT NULL,
      finished_at TEXT,
      status TEXT NOT NULL,
      failure_reason TEXT,
      process_id TEXT NOT NULL,
      PRIMARY KEY (run_id, name, attempt),
      FOREIGN KEY (run_id, name) REFERENCES workflow_steps (run_id, name) ON DELETE CASCADE
    )
  `;
});
