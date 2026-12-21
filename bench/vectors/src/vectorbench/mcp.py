"""A small client of the MCP listener of `zoe serve`: streamable HTTP at
`/mcp`, one session, and the call of a tool. It speaks only what
`quality` needs of the content tools and of the answer cache.
"""

import itertools
import json
import urllib.request

PATH = "/mcp"
PROTOCOL = "2025-06-18"
# The longest time of one call, in seconds.
TIMEOUT = 300.0


class ToolError(Exception):
    """The result of a call of a tool that has `isError`."""


class Session:
    """A session of the MCP listener at `address`."""

    def __init__(self, address: str):
        self.url = f"http://{address}{PATH}"
        self.session: str | None = None
        self.protocol: str | None = None
        self.last = 0
        result = self.request(
            "initialize",
            {
                "protocolVersion": PROTOCOL,
                "capabilities": {},
                "clientInfo": {"name": "vectorbench", "version": "0"},
            },
        )
        self.protocol = result.get("protocolVersion", PROTOCOL)
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"}, None)

    def _headers(self) -> dict[str, str]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.session is not None:
            headers["Mcp-Session-Id"] = self.session
        if self.protocol is not None:
            headers["MCP-Protocol-Version"] = self.protocol
        return headers

    def _post(self, body: dict, wanted: int | None) -> dict | None:
        """Send `body`, and return the message of the id `wanted` that the
        listener answers, or None for a notification."""
        request = urllib.request.Request(
            self.url,
            data=json.dumps(body).encode(),
            headers=self._headers(),
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            if self.session is None:
                self.session = response.headers.get("Mcp-Session-Id")
            if wanted is None:
                response.read()
                return None
            return answer(response, wanted)

    def request(self, method: str, params: dict) -> dict:
        """The result of the request `method`. Raise RuntimeError for an
        error of JSON-RPC."""
        self.last += 1
        body = {"jsonrpc": "2.0", "id": self.last, "method": method, "params": params}
        message = self._post(body, self.last)
        if "error" in message:
            error = message["error"]
            raise RuntimeError(
                f"MCP {method}: {error.get('code')} {error.get('message')}"
            )
        return message["result"]

    def call(self, tool: str, arguments: dict) -> dict:
        """The structured result of the tool `tool`. Raise ToolError with its
        text when the result is an error."""
        result = self.request("tools/call", {"name": tool, "arguments": arguments})
        if result.get("isError"):
            texts = [item.get("text", "") for item in result.get("content", [])]
            raise ToolError(" ".join(texts))
        found = result.get("structuredContent")
        if found is None:
            found = json.loads(result["content"][0]["text"])
        return found

    def close(self) -> None:
        """End the session. A failure leaves it to the timeout of the
        listener."""
        if self.session is None:
            return
        request = urllib.request.Request(
            self.url, headers=self._headers(), method="DELETE"
        )
        try:
            with urllib.request.urlopen(request, timeout=30):
                pass
        except OSError:
            pass


def answer(response, wanted: int) -> dict:
    """The message of the id `wanted` in a reply of the listener: a JSON
    body, or a stream of events whose `data` lines hold the messages."""
    kind = response.headers.get("Content-Type", "")
    if kind.startswith("application/json"):
        return json.loads(response.read())
    data: list[str] = []
    # A blank line ends an event; the end of the stream ends the last one.
    for raw in itertools.chain(response, [b""]):
        line = raw.decode("utf-8").rstrip("\r\n")
        if line.startswith("data:"):
            value = line[5:]
            data.append(value[1:] if value.startswith(" ") else value)
            continue
        if line or not data:
            continue
        text = "\n".join(data).strip()
        data = []
        if not text:
            continue
        message = json.loads(text)
        if message.get("id") == wanted:
            return message
    raise RuntimeError("the MCP listener closed the stream without an answer")
