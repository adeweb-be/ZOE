# MCP

`zoe mcp` gives an AI agent read-only tools on one store, over the Model Context Protocol. With the ops tools, the agent can read an object, its history and the difference between two revisions, measure the space of the store, run the check of `zoe verify`, and explain a transaction. With the content tools, it can search and read the content of a Plone site as a user of the site sees it. No tool writes to the store.

`zoe mcp` is a subcommand of the static binary. The console script of the wheel does not have it (see [Install](install.md)).

## Run it

The MCP client of the agent starts the command and talks to it on stdin and stdout:

```sh
zoe mcp --path /var/lib/zoe
```

Most MCP clients take the command and its arguments in their configuration, for example:

```json
{
  "mcpServers": {
    "zoe": {
      "command": "/usr/local/bin/zoe",
      "args": ["mcp", "--path", "/var/lib/zoe"]
    }
  }
}
```

- `--blob-dir DIR` gives the blob directory when it is not `blobs` in the store directory. The tools `verify` and `space` read the blob files.
- The command opens the store read-only and holds its lock while it runs. So stop the Zope instance or the server first, or give the agent a copy of the store, such as a restore of a backup. To read a store while it runs, use `--server`.
- A store that a writer left open gets a repair at the start, and the command writes one line to stderr that holds `repaired the store`.
- The command ends when the client closes stdin.

## Run it against a server

With `--server`, the command reads a storage of a running server, and the site stays up:

```sh
zoe mcp --server 127.0.0.1:8100 --storage 1
```

- The server is a `zoe serve`, or a ZEO 6 server with msgpack on, so a site can be inspected before its conversion.
- The connection registers read-only. The tools give the same results as on a store folder, but `verify`, which needs the files of the store: run `zoe verify --path` on the store folder for it.
- `space` reads every current record over the connection, so it loads the server as a backup does.
- For a server with TLS, give `--tls-ca` with the CA certificates of the server, and `--tls-cert` with `--tls-key` when the server asks for a client certificate. A read-only client certificate of `zoe serve` (`--tls-read-only-client-ca`) is enough.
- A connection that does not open at the start ends the command with 1. When the server stops later, each call fails with a tool error until it runs again; the next call then connects again.
- With `ZOE_PATH` set, `--server` is a usage error: unset it for the command.

## Follow the commits

The resource `zoe://tail/NAME` gives the newest 100 commits of a storage, one JSON line each, as `zoe feed` prints them. An agent that subscribes to it gets a notification after each commit, at most one per second, and reads the resource again.

Against a `zoe serve`, give the address of its admin port with `--admin`:

```sh
zoe mcp --server 127.0.0.1:8100 --storage 1 --admin 127.0.0.1:8101
```

- The server needs `--admin-listen`. The command reads `GET /feed` there, as `zoe feed` does, and connects again when the stream stops.
- The admin port stays plain HTTP, so keep it on a private address.
- A store folder has no tail.

## Run it inside the server

With `--mcp-listen`, `zoe serve` serves the same tools, the prompts and the tail resource over MCP with streamable HTTP, at the path `/mcp`. An agent connects with no process of its own, and the tools read the stores that the server holds open:

```sh
zoe serve --path /var/lib/zoe --admin-listen 127.0.0.1:8101 --mcp-listen 127.0.0.1:8102
```

The command writes the line `mcp 127.0.0.1:8102` to stdout. The MCP client of the agent takes the URL `http://127.0.0.1:8102/mcp`.

- The tools run beside the ZEO clients. They take no lock of the store, and at most 4 calls run at once, for all the sessions together, each on one thread; the others wait for their turn without a thread. So the tools never take the threads that the commits need. A large `space` or `verify` still reads the whole store from the disk, and `verify` on the open store can give a false finding while clients commit: call it again before you act on one.
- On a server with several storages, each tool and each prompt takes the argument `storage`.
- On a loopback address, the listener needs no certificate. The tools give decoded object state, so an address that the network reaches needs TLS with client certificates: `--tls-cert`, `--tls-key` and `--tls-client-ca`. Without them, `zoe serve` refuses to start. A certificate of `--tls-read-only-client-ca` gets the same tools, because no tool writes.
- At most 64 sessions and 256 connections run at once.
- `zoe_mcp_sessions` and `zoe_mcp_calls_total` on `/metrics` count the sessions and the calls of each tool.

## The tools

The ops tools:

| Tool | What the agent gets |
| --- | --- |
| `object_get` | one object, by oid or by path from the Zope application, as decoded JSON. With `as_of`, the object as it was after a transaction. |
| `history` | the revisions of an object, newest first |
| `diff` | the changes of the state of an object between two revisions |
| `references` | the objects that an object refers to |
| `space` | the space of the store, by class, and its largest records |
| `verify` | the check of `zoe verify`, with at most 100 findings in each list |
| `explain_conflict` | a transaction: its user, its description and each object that it wrote, with the revisions just before and after it |

The prompts `explain_transaction`, `why_conflict` and `summarise_changes` give the agent a request with the data of these tools.

Oids and tids are strings in ZODB form, such as `0x00` or `0x03f0b0c0d0e0f000`. A result holds no pickle bytes. The user and the description of a transaction show at most 4 KiB of the record. A longer text ends with `…`.

The store keeps no record of conflicts. `explain_conflict` and `why_conflict` read the history of the objects, and the agent infers the conflict from it. To record the conflicts of a server or an instance and raise one again, use `--conflict-log` and `zoe replay` (see [A conflict that happened once](troubleshooting.md#a-conflict-that-happened-once)).

### The content tools

The content tools read the catalog of a Plone site. A session has them when a `zoe serve` holds the store and the site runs the backend `catalog` (see [The catalog backend](plone.md#the-catalog-backend)): through `zoe mcp --server`, or inside the server with `--mcp-listen`. A store folder and a ZEO server give none.

| Tool | What the agent gets |
| --- | --- |
| `search` | the content that answers a query, by its words, by its meaning, or by both. A search by meaning needs the vectors of `zoe.plone`. |
| `get_document` | the metadata and the passages of the text of one document |
| `list_children` | the content of a folder |
| `similar` | the content near one document, by meaning |

Each session reads for a principal, the roles and the groups of one user of the site. Give it with `--principal` of `zoe mcp`, or `--mcp-principal` of `zoe serve`: the session then gets the content tools alone, and sees only what that user sees. Without a principal, the session gets the ops tools, which read every object of the store, and the content tools as Anonymous. So give a principal to an agent that must not read the whole store (see [The principal](../reference/mcp.md#the-principal)).

Inside `zoe serve`, a session with a principal also gets `answer_lookup` and `answer_store`, a cache of answers in the memory of the server (see [The answer cache](../reference/mcp.md#the-answer-cache)).

[MCP tools](../reference/mcp.md) gives the arguments and the results of each tool. [Known issues](known-issues.md#not-built-yet) lists what is not built.
