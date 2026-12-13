import redis
from typing import Any
import psycopg
import uuid
from celery import Celery
from mcp.server import MCPServer

mcp = MCPServer("queuescope")
r = redis.Redis(host="localhost", port=6380, db=0,
                socket_timeout=2, socket_connect_timeout=2)

@mcp.tool()
def queue_depth() -> dict[str, str | int]:
    """Number of tasks waiting in the Celery queue."""
    try:
        return {"queue": "celery", "waiting": r.llen("celery")}
    except redis.RedisError:
        return {"error": "Redis is not reachable"}

DB_URL = "postgresql://postgres:localpass@localhost:5433/postgres"

@mcp.tool()
def failed_tasks(limit: int = 10) -> dict[str, Any]:
    """Most recent tasks that failed after all retries."""
    limit = max(1, min(limit, 50))   # keep it between 1 and 50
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

celery_app = Celery(broker="redis://localhost:6380/0",
                    backend="redis://localhost:6380/1")
celery_app.conf.update(redis_socket_timeout=2,
                       redis_socket_connect_timeout=2,
                       broker_connection_timeout=2)

@mcp.tool()
def task_status(task_id: str) -> dict[str, Any]:
    """State of one task. PENDING means waiting OR unknown ID."""
    try:
        uuid.UUID(task_id)          # reject junk input
    except ValueError:
        return {"error": "task_id is not a valid ID"}
    try:
        return {"task_id": task_id,
                "state": celery_app.AsyncResult(task_id).state}
    except Exception:
        return {"error": "Could not read task status"}

@mcp.tool()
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

if __name__ == "__main__":
    mcp.run()