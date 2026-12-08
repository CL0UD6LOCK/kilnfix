CREATE TABLE IF NOT EXISTS workflow_experiments (
    run_id          BIGINT UNSIGNED NOT NULL,
    step            INT             NOT NULL DEFAULT 0,
    created_at      DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    revision        VARCHAR(64)     NULL,
    exit_code       INT             NOT NULL DEFAULT 0,
    output          MEDIUMBLOB      NULL,
    PRIMARY KEY(run_id,step)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;