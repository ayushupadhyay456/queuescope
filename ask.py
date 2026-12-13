import asyncio
import json
import os

from dotenv import load_dotenv
from groq import Groq
from mcp import Client
from mcp.types import ElicitResult

from server import mcp

load_dotenv()

api_key = os.environ.get("GROQ_API_KEY")
if not api_key:
    raise SystemExit("GROQ_API_KEY is missing. Check your .env file.")

llm = Groq(api_key=api_key)


async def confirm(context, params):
    if input(f"{params.message} (yes/no): ").strip().lower() == "yes":
        return ElicitResult(action="accept", content={"confirm": True})
    return ElicitResult(action="decline")


async def main(question):
    async with Client(mcp, elicitation_callback=confirm) as client:
        tools = [{"type": "function", "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.input_schema}}
                 for t in (await client.list_tools()).tools]
        messages = [
            {"role": "system",
             "content": "You inspect a Celery queue. Use the tools. Answer simply."},
            {"role": "user", "content": question}]

        for _ in range(5):
            msg = llm.chat.completions.create(
                model="openai/gpt-oss-120b",
                messages=messages, tools=tools).choices[0].message
            if not msg.tool_calls:
                print(msg.content)
                return
            messages.append({"role": "assistant", "tool_calls": [
                c.model_dump() for c in msg.tool_calls]})
            for c in msg.tool_calls:
                args = json.loads(c.function.arguments or "{}") or {}
                print("calling", c.function.name, args)
                result = await client.call_tool(c.function.name, args)
                messages.append({
                    "role": "tool", "tool_call_id": c.id,
                    "content": json.dumps(
                        result.structured_content or str(result.content))})
        print("Stopped: too many tool calls.")


if __name__ == "__main__":
    asyncio.run(main(input("Ask: ")))