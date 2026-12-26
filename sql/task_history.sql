-- One row per execution. A task without an attempt would appear as MISSING.
SELECT t.id AS task_id, a.id AS attempt_id, t.environment,
       CASE a.state WHEN 0 THEN 'QUEUED' WHEN 1 THEN 'RUNNING'
                    WHEN 2 THEN 'SUCCEEDED' WHEN 3 THEN 'FAILED'
                    WHEN 4 THEN 'UNKNOWN' ELSE 'MISSING' END AS state,
       a.worker, a.exit_code, OCTET_LENGTH(a.log_bytes) AS log_bytes,
       a.created_at AS queued_at, a.started_at, a.finished_at
FROM tasks AS t LEFT JOIN attempts AS a ON a.task_id = t.id
ORDER BY t.id DESC, a.id DESC
LIMIT 50;
