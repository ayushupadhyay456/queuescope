import asyncio

import redis
from mcp import Client
from mcp.types import ElicitResult

import server


def call(tool, args=None, **options):
    async def run():
        async with Client(server.mcp, **options) as client:
            result = await client.call_tool(tool, args or {})
            return result.structured_content
    return asyncio.run(run())


def test_queue_depth():
    assert call("queue_depth")["waiting"] >= 0


def test_failed_tasks_limit():
    assert len(call("failed_tasks", {"limit": 1})["tasks"]) <= 1


def test_task_status_rejects_junk():
    assert "error" in call("task_status", {"task_id": "hello"})


def test_worker_health():
    assert "online" in call("worker_health")


def test_retry_needs_yes():
    async def say_no(context, params):
        return ElicitResult(action="decline")

    result = call("retry_task", {"task_id": "any-id"},
                  elicitation_callback=say_no)
    assert result["status"] == "cancelled by user"


def test_redis_down(monkeypatch):
    broken = redis.Redis(port=6399, socket_connect_timeout=1,
                         retry=Retry(NoBackoff(), 0))
    monkeypatch.setattr(server, "r", broken)
    assert call("queue_depth") == {"error": "Redis is not reachable"}


def test_tool_call_is_logged(caplog):
    call("queue_depth")
    assert "tool=queue_depth" in caplog.text