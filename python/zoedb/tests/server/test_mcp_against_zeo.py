"""Acceptance test of `zoe mcp` against a classic ZEO server (F20).

`zoe mcp --server ADDRESS --storage NAME` reads a running server over the
ZEO protocol, through the server source of Loupe, and serves the read-only
ops tools over MCP on stdin and stdout. A ZEO 6 server that speaks the
msgpack protocol works too, so a site can be inspected before its
conversion.

The test starts a ZEO 6 server with msgpack on, through the test forker
of ZEO, on a FileStorage file. A stock client writes a few objects. Then
`zoe mcp --server` answers `object_get` and `history` for them.
"""

import json
import os
import subprocess

from support import TIMEOUT
from ZODB.utils import oid_repr as zodb_id

from zoe.testing import ZoeServer


class Session:
    """A client of `zoe mcp` over its stdio: one JSON-RPC message on each
    line."""

    def __init__(self, *args):
        # No ZOE_* variable reaches the command.
        environment = {k: v for k, v in os.environ.items() if not k.startswith("ZOE_")}
        self.process = subprocess.Popen(
            [ZoeServer.binary(), "mcp", *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            env=environment,
            text=True,
        )
        self.next_id = 0
        init = self.request(
            "initialize",
            {
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "acceptance", "version": "0"},
            },
        )
        assert "tools" in init["result"]["capabilities"], init
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request(self, method, params):
        """Send a request and return its reply. Skip the other messages."""
        self.next_id += 1
        self.send(
            {"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params}
        )
        while True:
            line = self.process.stdout.readline()
            assert line, "zoe mcp stopped"
            message = json.loads(line)
            if message.get("id") == self.next_id:
                return message

    def call(self, tool, **arguments):
        """Call `tool`. Return whether it failed, and its structured
        content or the text of its error."""
        reply = self.request("tools/call", {"name": tool, "arguments": arguments})
        result = reply["result"]
        if result.get("isError"):
            return True, result["content"][0]["text"]
        return False, result["structuredContent"]

    def close(self):
        """Close stdin. Return the exit code of the command."""
        self.process.stdin.close()
        try:
            return self.process.wait(TIMEOUT)
        finally:
            self.process.kill()
            self.process.stdout.close()


def write_site(address):
    """Write a few objects through a stock client: a document in the root,
    then a second revision of it. Return the oid of the document and the
    tids of the two transactions."""
    import transaction
    import ZEO
    from persistent.mapping import PersistentMapping

    db = ZEO.DB(address, wait_timeout=TIMEOUT)
    try:
        connection = db.open()
        root = connection.root()
        document = PersistentMapping(title="first")
        root["document"] = document
        txn = transaction.get()
        txn.user = "admin"
        txn.description = "create"
        txn.commit()
        first = document._p_serial

        document["title"] = "second"
        txn = transaction.get()
        txn.user = "editor"
        txn.description = "rename"
        txn.commit()
        second = document._p_serial
        connection.close()
        return document._p_oid, first, second
    finally:
        db.close()


def test_zoe_mcp_against_a_zeo_server_answers_object_get_and_history(tmp_path):
    import ZEO

    path = tmp_path / "Data.fs"
    # A ZEO 6 server speaks the msgpack protocol only with this option.
    address, stop = ZEO.server(path=str(path), zeo_conf={"msgpack": True})
    try:
        # It is the server of ZEO: its store is a FileStorage file.
        assert path.is_file()
        oid, first, second = write_site(address)
        host, port = address
        session = Session("--server", f"{host}:{port}", "--storage", "1")
        try:
            failed, root = session.call("object_get", oid="0x00")
            assert not failed, root
            assert root["class"] == "persistent.mapping.PersistentMapping"
            assert zodb_id(oid) in [r["oid"] for r in root["references"]], root

            failed, document = session.call("object_get", oid=zodb_id(oid))
            assert not failed, document
            assert document["serial"] == zodb_id(second)
            assert "second" in json.dumps(document["state"]), document
            failed, then = session.call(
                "object_get", oid=zodb_id(oid), as_of=zodb_id(first)
            )
            assert not failed, then
            assert then["serial"] == zodb_id(first)
            assert "first" in json.dumps(then["state"]), then

            failed, history = session.call("history", oid=zodb_id(oid))
            assert not failed, history
            revisions = history["revisions"]
            assert [r["tid"] for r in revisions] == [zodb_id(second), zodb_id(first)]
            assert [r["description"] for r in revisions] == ["rename", "create"]
            assert [r["user"] for r in revisions] == ["editor", "admin"]

            # An oid without a record is a tool error, and the session goes
            # on.
            failed, message = session.call("history", oid="0x99")
            assert failed, message
            failed, _ = session.call("history", oid="0x00")
            assert not failed
        finally:
            assert session.close() == 0
    finally:
        stop()
