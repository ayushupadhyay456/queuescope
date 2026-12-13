CREATE TABLE failed_tasks (
    task_id   TEXT PRIMARY KEY,
    task_name TEXT,
    args      TEXT,
    error     TEXT,
    failed_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE processed_jobs (
    job_key TEXT PRIMARY KEY,
    done_at TIMESTAMPTZ DEFAULT now()
);