CREATE TABLE failed_tasks (
    task_id   TEXT PRIMARY KEY,
    task_name TEXT,
    args      TEXT,
    error     TEXT,
    failed_at TIMESTAMPTZ DEFAULT now()
);