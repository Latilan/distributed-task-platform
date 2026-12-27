CREATE TABLE IF NOT EXISTS tasks (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    template_name VARCHAR(48) NOT NULL,
    environment VARCHAR(48) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX tasks_environment_id (environment, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS attempts (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT UNSIGNED NOT NULL,
    state TINYINT UNSIGNED NOT NULL DEFAULT 0,
    worker VARCHAR(48) NULL,
    worker_session VARCHAR(64) NULL,
    lease_until DATETIME(6) NULL,
    exit_code SMALLINT NULL,
    log_bytes MEDIUMBLOB NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    started_at DATETIME(6) NULL,
    finished_at DATETIME(6) NULL,
    FOREIGN KEY (task_id) REFERENCES tasks(id),
    INDEX attempts_task_id (task_id, id),
    INDEX attempts_queue (state, id),
    INDEX attempts_expiry (state, lease_until),
    INDEX attempts_worker (worker, state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS workers (
    name VARCHAR(48) PRIMARY KEY,
    session_id VARCHAR(64) NOT NULL,
    environment VARCHAR(48) NOT NULL,
    last_seen DATETIME(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- Maintenance applies to the worker name across process restarts.
CREATE TABLE IF NOT EXISTS worker_drains (
    name VARCHAR(48) PRIMARY KEY,
    FOREIGN KEY (name) REFERENCES workers(name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS comments (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    attempt_id BIGINT UNSIGNED NOT NULL,
    author VARCHAR(48) NOT NULL,
    body TEXT NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    FOREIGN KEY (attempt_id) REFERENCES attempts(id),
    INDEX comments_attempt_id (attempt_id, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

SET time_zone = '+00:00';

-- A task has one timeline across attempts. Log events reference immutable byte
-- ranges in attempts.log_bytes, so repeated subscriptions do not copy the log.
CREATE TABLE IF NOT EXISTS task_events (
    id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    task_id BIGINT UNSIGNED NOT NULL,
    attempt_id BIGINT UNSIGNED NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    state TINYINT UNSIGNED NULL,
    log_start INT UNSIGNED NULL,
    log_length INT UNSIGNED NULL,
    comment_id BIGINT UNSIGNED NULL,
    FOREIGN KEY (task_id) REFERENCES tasks(id),
    FOREIGN KEY (attempt_id) REFERENCES attempts(id),
    FOREIGN KEY (comment_id) REFERENCES comments(id),
    INDEX events_task_cursor (task_id, id),
    CHECK ((state IS NOT NULL) + (log_start IS NOT NULL) + (comment_id IS NOT NULL) = 1),
    CHECK ((log_start IS NULL) = (log_length IS NULL))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

-- MySQL 8.0.29+. Each event commits or rolls back with the underlying write.
CREATE TRIGGER IF NOT EXISTS event_attempt_insert AFTER INSERT ON attempts
FOR EACH ROW INSERT INTO task_events(task_id, attempt_id, state)
VALUES (NEW.task_id, NEW.id, NEW.state);

DELIMITER $$
CREATE TRIGGER IF NOT EXISTS event_attempt_update AFTER UPDATE ON attempts
FOR EACH ROW
BEGIN
    IF NEW.state <> OLD.state THEN
        INSERT INTO task_events(task_id, attempt_id, state)
        VALUES (NEW.task_id, NEW.id, NEW.state);
    END IF;
    IF OCTET_LENGTH(NEW.log_bytes) > OCTET_LENGTH(OLD.log_bytes) THEN
        INSERT INTO task_events(task_id, attempt_id, log_start, log_length)
        VALUES (NEW.task_id, NEW.id, OCTET_LENGTH(OLD.log_bytes),
                OCTET_LENGTH(NEW.log_bytes) - OCTET_LENGTH(OLD.log_bytes));
    END IF;
END$$
DELIMITER ;

CREATE TRIGGER IF NOT EXISTS event_comment_insert AFTER INSERT ON comments
FOR EACH ROW INSERT INTO task_events(task_id, attempt_id, comment_id)
SELECT task_id, NEW.attempt_id, NEW.id FROM attempts WHERE id=NEW.attempt_id;

-- Seed the current state once when upgrading an existing project database.
INSERT INTO task_events(task_id, attempt_id, state)
SELECT a.task_id, a.id, a.state FROM attempts a
WHERE NOT EXISTS (SELECT 1 FROM task_events e WHERE e.attempt_id=a.id)
ORDER BY a.id;
