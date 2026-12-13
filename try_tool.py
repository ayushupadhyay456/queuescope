import asyncio
from mcp import Client
from server import mcp

async def main():
    async with Client(mcp) as client:
        for name, args in [
            ("task_status", {"task_id": "ed46e8f8-0719-4036-948b-a92cb6090840"}),
            ("worker_health", {}),
        ]:
            result = await client.call_tool(name, args)
            print(name, result.structured_content or result.content)

asyncio.run(main())