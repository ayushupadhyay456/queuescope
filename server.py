import functools
import inspect
import json
import logging
import time
import uuid
from pathlib import Path
from typing import Annotated, Any
from redis.backoff import NoBackoff
from redis.retry import Retry
import psycopg
import redis
from celery import Celery
from mcp.server import MCPServer
from mcp.server.mcpserver import (AcceptedElicitation, Elicit,
                                  ElicitationResult, Resolve)
from pydantic import BaseModel

mcp = MCPServer("queuescope")

DB_URL = "postgresql://postgres:localpass@localhost:5433/postgres"

r = redis.Redis(host="localhost", port=6380, db=0,
                socket_timeout=2, socket_connect_timeout=2,
                retry=Retry(NoBackoff(), 0))   # fail fast

celery_app = Celery(broker="redis://localhost:6380/0",
                    backend="redis://localhost:6380/1")
celery_app.conf.update(redis_socket_timeout=2,
                       redis_socket_connect_timeout=2,
                       broker_connection_timeout=2)

# ---------- logging ----------
log = logging.getLogger("queuescope")
log.setLevel(logging.INFO)
handler = logging.FileHandler(Path(__file__).with_name("queuescope.log"))
handler.setFormatter(logging.Formatter("%(asctime)s %(message)s"))
log.addHandler(handler)


def logged(func):
    """Write one log line for every tool call."""
    def write(kwargs, status, start):
        args = {k: v for k, v in kwargs.items() if k != "answer"}
        ms = (time.perf_counter() - start) * 1000
        log.info("tool=%s args=%s status=%s ms=%.0f",
                 func.__name__, args, status, ms)
        ok = status in ("ok", "queued again", "cancelled by user")
        try:
            with psycopg.connect(DB_URL, connect_timeout=2) as conn:
                conn.execute(
                    "INSERT INTO tool_calls (tool, ok, ms) VALUES (%s, %s, %s)",
                    (func.__name__, ok, ms))
        except psycopg.Error:
            log.warning("could not save metric")

    def status_of(result):
        return result.get("error") or result.get("status", "ok")

    if inspect.iscoroutinefunction(func):
        @functools.wraps(func)
        async def wrapper(**kwargs):
            start, status = time.perf_counter(), "crashed"
            try:
                result = await func(**kwargs)
                status = status_of(result)
                return result
            finally:
                write(kwargs, status, start)
    else:
        @functools.wraps(func)
        def wrapper(**kwargs):
            start, status = time.perf_counter(), "crashed"
            try:
                result = func(**kwargs)
                status = status_of(result)
                return result
            finally:
                write(kwargs, status, start)
    return wrapper


# ---------- read-only tools ----------
@mcp.tool()
@logged
def queue_depth() -> dict[str, str | int]:
    """Number of tasks waiting in the Celery queue."""
    try:
        return {"queue": "celery", "waiting": r.llen("celery")}
    except redis.RedisError:
        return {"error": "Redis is not reachable"}


@mcp.tool()
@logged
def failed_tasks(limit: int = 10) -> dict[str, Any]:
    """Most recent tasks that failed after all retries."""
    limit = max(1, min(limit, 50))
    try:
        with psycopg.connect(DB_URL, connect_timeout=2) as conn:
            rows = conn.execute(
                "SELECT task_id, args, error, failed_at FROM failed_tasks "
                "ORDER BY failed_at DESC LIMIT %s", (limit,)
            ).fetchall()
    except psycopg.Error:
        return {"error": "Postgres is not reachable"}
    return {"tasks": [
        {"task_id": t, "args": a, "error": e, "failed_at": str(f)}
        for t, a, e, f in rows
    ]}


@mcp.tool()
@logged
def task_status(task_id: str) -> dict[str, Any]:
    """State of one task. PENDING means waiting OR unknown ID."""
    try:
        uuid.UUID(task_id)
    except ValueError:
        return {"error": "task_id is not a valid ID"}
    try:
        return {"task_id": task_id,
                "state": celery_app.AsyncResult(task_id).state}
    except Exception:
        return {"error": "Could not read task status"}


@mcp.tool()
@logged
def worker_health() -> dict[str, Any]:
    """Which workers are online and how many tasks each is running."""
    try:
        active = celery_app.control.inspect(timeout=2).active()
    except Exception:
        return {"error": "Could not contact Redis"}
    if not active:
        return {"online": False, "workers": {}}
    return {"online": True,
            "workers": {name: len(tasks) for name, tasks in active.items()}}


# ---------- write tool ----------
class Confirmation(BaseModel):
    confirm: bool


async def ask_retry(task_id: str) -> Elicit[Confirmation]:
    return Elicit(f"Retry task {task_id}?", Confirmation)


@mcp.tool()
@logged
async def retry_task(
    task_id: str,
    answer: Annotated[ElicitationResult[Confirmation], Resolve(ask_retry)],
) -> dict[str, Any]:
    """Run a failed task again. The user is asked to confirm."""
    if not (isinstance(answer, AcceptedElicitation) and answer.data.confirm):
        return {"status": "cancelled by user"}
    try:
        with psycopg.connect(DB_URL, connect_timeout=2) as conn:
            row = conn.execute(
                "DELETE FROM failed_tasks WHERE task_id = %s "
                "RETURNING task_name, args", (task_id,)).fetchone()
            if not row:
                return {"error": "No failed task with that ID"}
            new = celery_app.send_task(row[0], args=json.loads(row[1]))
    except Exception:
        return {"error": "Retry failed, the record was kept"}
    return {"status": "queued again", "new_task_id": new.id}


if __name__ == "__main__":
    mcp.run()