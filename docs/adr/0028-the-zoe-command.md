# 0028. The zoe command: one binary in zoe-server, one code path for the console script, and tools that repair what they read

Status: accepted.

## Context

The naming table asks for one CLI, `zoe`: one binary and one console script. The crate names are fixed. `zoe serve` and `zoe mcp` use tokio. The extension links tokio only through `zoe-client`, and never links rmcp (ADR 0001).

redb clears its recovery flag and writes its allocator state only at a clean close. After a kill, every acknowledged commit is in the file, but the read-only open of redb fails with `RepairAborted` (`NotClosedCleanly` in the core). Only a writer open repairs the file. So after a crash, when the operator most needs to inspect a store, a strict read-only open refuses it.

## Decision

### One binary, one code path

`crates/zoe-server` declares `[[bin]] name = "zoe"`. `zoe_server::cli::main(args: Vec<OsString>) -> i32` parses with clap, runs one subcommand and returns the exit code. It never exits the process; the `main` of the binary only calls it. `zoe._zoe.main(argv) -> int` runs it with the GIL released, and `zoe/__main__.py` calls that with `sys.argv`. The console script is `zoe = "zoe.__main__:main"`. So the binary, the console script and `python -m zoe` run the same code. The Python entry point restores the default handler of SIGINT first, so Ctrl-C stops the process.

### `serve` sits behind a feature

`zoe-server` has the cargo feature `serve`, on by default. Only with it do the server and `zoe mcp` (tokio and rmcp, through `zoe-mcp`) compile. Without it, `zoe serve` and `zoe mcp` fail with 1 and a message that names the `zoe` binary. The workspace dependency on `zoe-server` turns the default features off, and `zoe-py` uses it without `serve`. So the extension holds the CLI and the converters, not the server or rmcp. `cargo tree -p zoe-py -e normal` shows it.

### The command line

```
zoe convert --from-data-fs FILE [--data-fs-blob-dir DIR] --path STORE [--blob-dir DIR]
zoe convert --to-data-fs FILE --data-fs-blob-dir DIR --path STORE [--blob-dir DIR]
zoe pack --path STORE --days N [--dry-run]
zoe mcp --path STORE
zoe verify --path STORE [--blob-dir DIR] [--format text|json] [--classes FILE]
zoe verify --path STORE [--blob-dir DIR] --backup DIR [--scratch SCRATCH] [--format text|json]
zoe backup --path STORE --to DIR
zoe restore --from DIR --path STORE
```

The store is `--path` in every subcommand. `--blob-dir` is its blob directory (`<path>/blobs` by default), `--data-fs-blob-dir` the one of the `Data.fs`. Each option has a `ZOE_*` twin: `ZOE_PATH`, `ZOE_BLOB_DIR`, `ZOE_FROM_DATA_FS`, `ZOE_TO_DATA_FS`, `ZOE_DATA_FS_BLOB_DIR`, `ZOE_DAYS`, `ZOE_DRY_RUN`, `ZOE_FORMAT`, `ZOE_CLASSES`, `ZOE_BACKUP`, `ZOE_SCRATCH`, `ZOE_TO` and `ZOE_FROM`. The help of each option names its twin, and the command line wins over the twin. A boolean twin takes the words that clap reads as a boolean. `--dry-run` alone means true, and `--dry-run=false` overrides the twin. Usage errors: two directions of a conversion, also from a twin; `--backup` with `--classes`; `--scratch` without `--backup`. Later options follow these rules.

The options of each command: specification, "Loupe: desktop inspector and editor", "Converters, `zoe convert` and a Loupe screen", "`zoe verify`" and "`zoe backup` and `zoe restore`: dumps (N15)"; and "AI-native: MCP server and retrieval", "MCP server, `zoe mcp`". ADR 0030 gives the layout of a dump.

`zoe mcp` also ends with 0 when stdin closes before `initialize`, and with 1 when the first message is a notification. A request before `initialize` gets a reply, and the session waits. `cli::main` does not hold the lock of stdout, because the MCP transport writes to it from another thread.

### Exit codes and output

The exit code is 0 on success, 1 on a failure, and 2 on a usage error. A conversion that reports a problem (`Mismatch` included), a verification that reports a finding and a comparison of dumps that reports a difference fail with 1 after the report. A damaged or missing dump fails `zoe restore` and `zoe verify --backup`. The report goes to stdout, a message to stderr, the help and the version to stdout with 0. A reader that closes stdout early does not change the code. The command parses all its arguments before it opens a file.

### `python -m zoe.serve` runs the binary

The wheel ships no server binary. `python -m zoe.serve -C FILE` writes the `<zoe-server>` section as a configuration file with no name on disk, and replaces itself with `zoe serve --config` on it. So no Python stays in the server process, and no value goes into its arguments (specification, "Server mode", "The `<zoe-server>` section").

### The pack tid

`--days N` gives the tid of the clock minus N days of 86,400 seconds, by ZODB's `TimeStamp` rule (`zoe_core::timestamp`), as `DB.pack(days=N)` does. The command reads the system clock through the `Clock` trait. A time before the Unix epoch gives the tid of the epoch.

### The opens

These commands only read, and use the repairing open of the next section: `zoe convert --to-data-fs`, `zoe pack --dry-run`, `zoe verify`, `zoe backup` and `zoe mcp`. `zoe mcp` opens the store through Loupe's `Folder`, and holds the lock of the store while it runs. `zoe convert --from-data-fs` creates the store, after it checks that the source is a regular file that starts with `FS30`. `zoe pack` opens an existing store and creates nothing. `zoe restore` creates a store only in a new or empty directory, after it checks every dump.

### A tool that reads a store repairs it

**The rule.** When a writer left the store open, a tool that reads it repairs it, then opens it read-only. On a store that was closed cleanly, it changes no byte and creates nothing.

**`Store::open_read_only_repairing(dir, options)`.** It holds the lock of the store from its start to its end. On a clean store, it is `Store::open_read_only_with`. Only on `RepairAborted`, it opens `zoe.redb` for writes with `redb::Builder::open`, which creates no file, drops it, then opens it read-only. `Store::repaired` tells the caller.

**`Store::open_read_only` stays strict.** It refuses a store that a writer left open with `NotClosedCleanly`. The tests of a clean stop use it.

**The repair writes only `zoe.redb`.** It runs no recovery of the store: it removes no file, replays no intent file and writes nothing in the blob directory. It keeps every durable commit and changes no part of the format.

**A failed repair is `RepairFailed`.** Its text says that the store was not closed cleanly, that the repair failed, and gives the error of the system. The open for writes fails before redb writes a byte. zoe-py maps `RepairFailed` to `StorageError`.

**Each tool says that it repaired the store.** The core logs nothing. A tool that repaired a store writes one line with the stable phrase `repaired the store`, for example `zoe verify: /srv/store: the store was not closed cleanly: repaired the store`: the commands and `zoe mcp` on stderr, `zoe serve` as a WARN log line that names the storage, Loupe in its window. On `RepairFailed`, the commands, `zoe serve` and `zoe mcp` exit with 1, and Loupe gives `notRepaired`.

## Consequences

- The extension grows by clap, `zoe-convert` and the CLI.
- A workspace build unifies the features, so there `zoe-py` has `serve`. maturin builds `zoe-py` alone, without it.
- The console script writes to the file descriptors: a replaced `sys.stdout` does not capture the report.
- A repair reads every page, shows no progress and cannot stop. It needs write access to `zoe.redb`.
- The kill loop runs `zoe verify`, which repairs, so it does not prove a clean stop. The tests with `Store::open_read_only` prove it.
- The scratch copy of `zoe verify --backup` uses the strict open, because the command closes it itself.
- The repair of the open of the tools also folds the write-ahead log into `zoe.redb` when it holds a commit after the folded tid, slice by slice, and still writes only `zoe.redb`; on a damaged log it fails with `CorruptTxn` and folds nothing. The strict read-only open refuses a store whose log holds a commit after the folded tid with `NotClosedCleanly` (ADR 0056, section 14).

## Alternatives

- **A thin binary crate.** Its name is outside the fixed list.
- **The binary in the wheel through maturin.** A second build and compiled copy.
- **A Python CLI.** A second parser with its own options and exit codes.
- **`zoe.serve` as the parent of the server.** It must pass on each signal.
- **The settings as arguments.** The process list shows them.
- **No feature for `serve`.** The extension links the server and rmcp.
- **A strict read-only open in every tool.** Every tool refuses the store after a crash.
- **A repairing `Store::open_read_only`.** The tests of a clean stop pass on an unclean store.
- **A writer open, a close, then a read-only open.** It runs the whole recovery and drops the lock between the opens.
- **A save of the allocator state at each commit.** Each commit writes more. The human declined it.
- **A rebuild of the allocator state in memory.** It needs a change to redb.

## Merged ADRs

- ADR 0032, a tool that reads a store repairs it when a writer left it open: Decision, "A tool that reads a store repairs it", with the list of tools in "The opens"; its consequences and alternatives are in Consequences and Alternatives.

## Amendment (ZOE-337): `zoe rekey` and the keys of an encrypted store

Status: accepted. ADR 0065 decides it (sections 6, 7 and 12). It adds one subcommand, the key options of an encrypted store and their twins. It changes no exit code, no report and no other option.

1. **`zoe rekey`.** `zoe rekey --path STORE [--encryption-key-file PATH | --encryption-key-command COMMAND] [--new-key-file PATH | --new-key-command COMMAND]` wraps the data key of an encrypted store under a new wrapping key. The rules of this record hold: the store is `--path` (`ZOE_PATH`), the command parses all its arguments and reads both keys before it opens the store, a failure exits with 1 and a usage error with 2. It takes the lock of the store, so a store that another process holds fails with 1. Its report is one line with the key id of the new key, never a key.
2. **The key options.** `zoe verify`, `zoe pack`, `zoe convert`, `zoe restore`, `zoe export`, `zoe rename-class`, `zoe mcp`, `zoe fork`, `zoe rekey` and `zoe serve` take `--encryption-key-file PATH` and `--encryption-key-command COMMAND`. Both together are a usage error. `zoe scrub`, `zoe migrate`, `zoe backup` and `zoe catalog rebuild-text` take none. In `zoe serve`, the two options name the source of the store of `--path` and need `--path`, as `--blob-dir` and `--quota` do. A `[storages.NAME]` table takes the keys `encryption-key-file` and `encryption-key-command`, one of them at most.
3. **Their twins.** The twins `ZOE_ENCRYPTION_KEY_FILE` and `ZOE_ENCRYPTION_KEY_COMMAND` follow the rule of the names, but clap does not read them. The core reads them, and the key text in `ZOE_ENCRYPTION_KEY`, when the store names no source (`zoe_core::crypt::resolve`). So every skin and every tool reads them the same way, and two variables fail the command with 1. The command line still wins over the twins. A source that the configuration file of `zoe serve` names wins over them too: there the file comes before the twins, because it names the source of one store. The help of each option names its twins in its text, since it has no `[env: ...]` line.
4. **Two exceptions to the names of the twins.** The twins of `--new-key-file` and `--new-key-command` of `zoe rekey` are `ZOE_NEW_ENCRYPTION_KEY_FILE` and `ZOE_NEW_ENCRYPTION_KEY_COMMAND`, and the new key text is `ZOE_NEW_ENCRYPTION_KEY`, as ADR 0065 names them. The core reads them as it reads the twins of the current key.
5. **No key in an argument.** No option and no key of a file takes the key text. `python -m zoe.serve` puts the path or the command in the configuration file, and keeps the variables of the key sources in the environment of the server.

## Amendment (ZOE-338): the key options of `zoe backup`

Status: accepted. ADR 0065, sections 11 and 12, decides it. `zoe backup` writes the sealed dumps of an encrypted store, so it needs the key. It takes `--encryption-key-file PATH` and `--encryption-key-command COMMAND`, with the rules and the twins of items 2 and 3 of the amendment above. Without a key, a backup of an encrypted store fails with 1 and writes nothing. `zoe scrub`, `zoe migrate` and `zoe catalog rebuild-text` still take none; `zoe catalog rebuild-text` fails with 1 on an encrypted store, which has no text index.

## Amendment (ZOE-405): the principal of `zoe mcp` and of the MCP listener

Status: accepted. ADR 0074, sections 1, 2 and 14, decides it. It adds options, their twins and keys of the configuration file and of `<zoe-server>`. It changes no exit code, no report and no other option.

1. **`zoe mcp`.** `--principal TOKENS` (`ZOE_PRINCIPAL`) gives the tokens of `allowedRolesAndUsers` of the principal of the session, separated by commas. It needs `--server`, and with `--path` it is a usage error. `--principal-inactive` (`ZOE_PRINCIPAL_INACTIVE`) and `--principal-history` (`ZOE_PRINCIPAL_HISTORY`) are booleans, false by default, and each needs `--principal`. An empty list, an empty token, a token of more than 256 bytes and a token with a control character are usage errors.
2. **`zoe serve`.** `--mcp-principal TOKENS` (`ZOE_MCP_PRINCIPAL`, the key `mcp-principal`) gives the principal of each session of the MCP listener, and needs `--mcp-listen`. `--mcp-principal-inactive` (`ZOE_MCP_PRINCIPAL_INACTIVE`, `mcp-principal-inactive`) and `--mcp-principal-history` (`ZOE_MCP_PRINCIPAL_HISTORY`, `mcp-principal-history`) are booleans, false by default, and each needs `--mcp-principal`. The rule of a listener that is not on the loopback stays: TLS with a client CA.
3. **The roles.** A session with a principal gets only the content tools `search`, `get_document`, `list_children` and `similar`. A session without one keeps the ops tools, the prompts and the tail, and gets the content tools as Anonymous when a storage has a registered catalog. `zoe mcp --path` gives no content tool.
4. **The invariant.** "Every tool is read-only" of `zoe-mcp` becomes "no tool writes the store".

## Amendment (ZOE-407): the bound of the answer cache

Status: accepted. ADR 0074, sections 11 and 14, decides it. It adds one option of `zoe serve`, its twin and its key of the configuration file and of `<zoe-server>`. It changes no exit code, no report and no other option.

1. **`zoe serve`.** `--mcp-answers-memory BYTES` (`ZOE_MCP_ANSWERS_MEMORY`, the key `mcp-answers-memory`) bounds each answer cache of the MCP listener, with the units of `--cache-size`, 64 MiB by default. A listener with `--mcp-principal` has one cache for each storage with a catalog, and its sessions get the tools `answer_lookup` and `answer_store`. 0 turns the caches and their tools off. A value that is not a byte size is a usage error.
2. **The roles.** The ops role and `zoe mcp --server` have no cache, so their sessions list no tool of the cache.

## Amendment (ZOE-404): `zoe catalog rebuild-vectors`

Status: accepted. ADR 0071 and ADR 0073, section 3, decide it. It adds one command of `zoe catalog`, one option and its twin. It changes no exit code, no report and no other option.

1. **The command.** `zoe catalog rebuild-vectors STORE [--catalog OID] [--index-only]` embeds the live texts of each catalog with retrieval of a store that no process holds again, with the provider of its options, and puts their vectors. With `--index-only`, it makes the vector indexes of the backend of its options again from the vectors of the store, and calls no provider. `STORE` and `--catalog` are those of `zoe catalog rebuild-text`, with the twins `ZOE_PATH` and `ZOE_CATALOG`. `--index-only` is a boolean, false by default, with the twin `ZOE_INDEX_ONLY`.
2. **The keys of the provider and of the backend.** The command takes the `embed-*` options of `zoe serve` and the `vector-*` and `qdrant-*` options, with their twins, their syntax and their checks: one definition serves both commands. Without `--index-only`, the `vector-*` and `qdrant-*` options do not apply, and no `embed-*` option is a usage error. With `--index-only`, the `embed-*` options do not apply. Only the binary has the client of Qdrant: the console script fails with 1 on `--index-only --vector-backend qdrant`, before it opens the store, and the message names the binary.
3. **The opens.** The command takes no key. It opens the store read-only without a key first, as `zoe catalog rebuild-text` does, so a held store fails with 1 and an encrypted store fails with 1, and neither changes. Then it closes the store and opens it as its writer. The lock drops between the two opens: a process that takes the store then makes the writer open fail with 1, before any write.
4. **The report.** The tid and the model or the backend, then one line for each catalog with its counts and its time, and with `--index-only` one line for each index. It never holds a text or a vector.
