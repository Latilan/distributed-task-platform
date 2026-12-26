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
