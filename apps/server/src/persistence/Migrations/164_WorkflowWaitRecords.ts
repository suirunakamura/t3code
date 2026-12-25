import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

/**
 * Who a run belongs to, and one place to read what every stopped run waits for. The view only
 * reads: an agent wait keeps no deadline of its own, since its time counts only while the server
 * is up.
 */
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE workflow_runs ADD COLUMN owner TEXT`;
  yield* sql`
    CREATE VIEW IF NOT EXISTS workflow_wait_records AS
    WITH live AS (
      SELECT
        r.run_id, r.workflow, r.status, r.detail, r.owner, r.held, r.updated_at,
        w.name AS wait_name, w.deadline AS wait_deadline, w.watch_json,
        w.key AS wait_key, w.opened_at,
        (
          SELECT p.pool FROM workflow_pool_places p
          WHERE p.run_id = r.run_id AND p.name = w.name AND p.state = 'queued'
        ) AS queued_pool,
        -- A resumed run is not woken, by an open wait either, until it has its place back.
        CASE WHEN r.status = 'waiting' THEN (
          SELECT p.pool FROM workflow_pool_places p
          WHERE p.run_id = r.run_id AND p.state = 'returning' ORDER BY p.seq LIMIT 1
        ) END AS returning_pool,
        CASE WHEN r.status = 'waiting' AND w.name IS NULL THEN (
          SELECT MIN(s.detail) FROM workflow_steps s
          WHERE s.run_id = r.run_id AND s.kind = 'sleep' AND s.status = 'running'
        ) END AS sleep_until
      FROM workflow_runs r
      LEFT JOIN workflow_waits w ON w.run_id = r.run_id AND w.signalled_at IS NULL
      WHERE r.status IN ('waiting', 'paused') AND r.ended_at IS NULL
    )
    SELECT
      run_id,
      workflow,
      status,
      wait_name,
      COALESCE(NULLIF(owner, ''), 'unknown') AS owner,
      COALESCE(NULLIF(detail, ''), wait_name, status) AS reason,
      CASE
        WHEN status = 'paused' THEN
          json_object('kind', 'resume', 'held', json(CASE WHEN held = 1 THEN 'true' ELSE 'false' END))
        WHEN returning_pool IS NOT NULL THEN
          json_object('kind', 'pool_place', 'pool', returning_pool)
        WHEN queued_pool IS NOT NULL THEN
          json_object('kind', 'pool_place', 'pool', queued_pool)
        WHEN json_type(watch_json, '$.agent') IS NOT NULL THEN
          json_object(
            'kind', 'agent_turn_end',
            'threadId', json_extract(watch_json, '$.agent.turn.threadId'),
            'turnId', json_extract(watch_json, '$.agent.turn.turnId')
          )
        WHEN json_type(watch_json, '$.pullRequest') IS NOT NULL THEN
          json_object(
            'kind', 'pr_watch',
            'pullRequest', json_extract(watch_json, '$.pullRequest'),
            'until', json_extract(watch_json, '$.until')
          )
        WHEN sleep_until IS NOT NULL THEN
          json_object('kind', 'sleep', 'at', sleep_until)
        ELSE
          json_object('kind', 'signal', 'name', wait_name, 'channel', wait_key)
      END AS resume_condition,
      CASE
        WHEN returning_pool IS NOT NULL THEN
          json_object('kind', 'none', 'at', NULL, 'why', 'pool の空き待ち')
        WHEN wait_deadline IS NOT NULL THEN
          json_object('kind', 'wall', 'at', wait_deadline)
        WHEN sleep_until IS NOT NULL THEN
          json_object('kind', 'wall', 'at', sleep_until)
        WHEN status = 'waiting' AND json_extract(watch_json, '$.agent.timeoutMs') IS NOT NULL THEN
          json_object(
            'kind', 'awake',
            'at', NULL,
            'limitMs', json_extract(watch_json, '$.agent.timeoutMs'),
            'why', '起動中の時間で数えるため時刻を決められない'
          )
        ELSE
          json_object(
            'kind', 'none',
            'at', NULL,
            'why', CASE
              WHEN status = 'paused' AND held = 1 THEN '止めたまま。resume されるまで再開しない'
              WHEN status = 'paused' THEN '自動再開の時刻はワークフロー定義側にあり DB に無い'
              WHEN queued_pool IS NOT NULL THEN 'pool の空き待ちで、順番が来る時刻は決まらない'
              WHEN json_type(watch_json, '$.agent') IS NOT NULL THEN 'agent の待ちに timeout の指定が無い'
              WHEN json_type(watch_json, '$.pullRequest') IS NOT NULL THEN 'PR の変化待ちに timeout の指定が無い'
              WHEN wait_name IS NOT NULL THEN 'signal の待ちに timeout の指定が無い'
              ELSE '開いている wait も実行中の sleep も記録に無い'
            END
          )
      END AS deadline,
      json_object(
        'pool', json((
          SELECT json_group_array(json_object('pool', p.pool, 'name', p.name, 'state', p.state))
          FROM workflow_pool_places p
          WHERE p.run_id = live.run_id AND p.state IN ('held', 'back')
        )),
        'turn', json_extract(watch_json, '$.agent.turn'),
        'worktree', 'unknown',
        'landCustody', 'unknown'
      ) AS holds,
      COALESCE(opened_at, updated_at) AS since
    FROM live
  `;
});
