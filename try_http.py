import asyncio
import os
import sys

import httpx2
from dotenv import load_dotenv
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

load_dotenv()


async def main(key):
    async with httpx2.AsyncClient(headers={"X-API-Key": key}) as http:
        transport = streamable_http_client("http://127.0.0.1:8000/mcp",
                                           http_client=http)
        async with Client(transport) as client:
            result = await client.call_tool("queue_depth", {})
            print(result.structured_content)

key = sys.argv[1] if len(sys.argv) > 1 else os.environ["MCP_API_KEY"]
asyncio.run(main(key))