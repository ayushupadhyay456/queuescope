import random
import time
import psycopg
from celery import Celery, Task

app = Celery("tasks",
             broker="redis://redis:6379/0",
             backend="redis://redis:6379/1")

DB_URL = "postgresql://postgres:localpass@postgres:5432/postgres"

class SaveFailures(Task):
    # Celery calls this only after the task has failed for good
    def on_failure(self, exc, task_id, args, kwargs, einfo):
        with psycopg.connect(DB_URL) as conn:
            conn.execute(
                "INSERT INTO failed_tasks (task_id, task_name, args, error) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (task_id) DO NOTHING",
                (task_id, self.name, str(args), repr(exc)),
            )

@app.task(base=SaveFailures, autoretry_for=(ConnectionError,),
          retry_backoff=2, retry_jitter=False, max_retries=3)
def send_report(report_id):
    with psycopg.connect(DB_URL) as conn:
        claimed = conn.execute(
            "INSERT INTO processed_jobs (job_key) VALUES (%s) "
            "ON CONFLICT DO NOTHING RETURNING job_key",
            (f"report:{report_id}",),
        ).fetchone()
        if not claimed:
            return f"report {report_id} already sent"

        time.sleep(2)
        if random.random() < 0.5:
            raise ConnectionError("fake network error")   # claim is undone
        return f"report {report_id} sent"


