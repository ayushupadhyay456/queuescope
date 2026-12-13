import hmac
import os

import uvicorn
from dotenv import load_dotenv
from starlette.responses import JSONResponse

from server import mcp

load_dotenv()
API_KEY = os.environ.get("MCP_API_KEY")
if not API_KEY:
    raise SystemExit("MCP_API_KEY is missing. Check your .env file.")


class RequireApiKey:
    """Reject any web request that does not carry the right key."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            sent = dict(scope["headers"]).get(b"x-api-key", b"")
            if not hmac.compare_digest(sent, API_KEY.encode()):
                response = JSONResponse({"error": "bad API key"}, status_code=401)
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


app = RequireApiKey(mcp.streamable_http_app())

if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=8000)