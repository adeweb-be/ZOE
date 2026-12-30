# Known issues

This page lists the limits of ZOE that a user meets, and the parts that a user can look for and that are [not built yet](#not-built-yet). The status table of the [technical specification](../spec/technical-specification.md#status) gives the state of each part of the design.

## Nothing is published

No release is on PyPI or on `ghcr.io`. Build the wheel, the binary and the image from the source (see [Install](install.md)). The version of each part is `0.0.0`.

## The free-threaded CPython 3.14t

The extension module of `zoedb` runs without the GIL. Three packages that ZODB needs do not declare this yet in their releases: `persistent`, `zodbpickle` and `BTrees`. With their stock releases on CPython 3.14t:

- the import of `zodbpickle` or of `BTrees` turns the GIL back on, with a `RuntimeWarning`. The code still runs, with the GIL;
- `persistent` can lose the state of an object when two threads load and invalidate it at the same time. The process can crash.

The repository uses forks of the three packages that fix these issues, at fixed commits. Its uv workspace installs them: see the sources in [`python/pyproject.toml`](https://github.com/adeweb-be/ZOE/blob/main/python/pyproject.toml). Install the same forks in an environment on 3.14t. The findings give the details:

- [persistent loses the state of an object on CPython 3.14t](../findings/persistent-inline-values.md)
- [zodbpickle turns the GIL on at `import ZODB` on CPython 3.14t](../findings/zodbpickle-free-threading.md)
- [BTrees turns the GIL on in a ZODB application on CPython 3.14t](../findings/btrees-free-threading.md)

In a Plone process, other C extensions, such as `ExtensionClass`, also turn the GIL back on. Plone 6.1 supports CPython up to 3.13, and Plone 6.2 also supports 3.14. The Plone suites of ZOE run on 3.13.

## macOS

- The static binary, the server image and Loupe build on Linux only. On macOS, the wheel builds and the tests run.
- On macOS, a sync of the store is `fsync(2)`, as FileStorage does. A commit survives a crash of the process and of the system. A loss of power can lose the commits that the cache of the drive held. On Linux, a sync is `fsync` or `fdatasync`.

## One process holds a store

A store has one lock. A Zope instance in-process, a server, `zoe pack`, `zoe verify`, `zoe backup`, `zoe mcp` and Loupe on a store folder each take it. So:

- the tools of the command line and Loupe on a store folder run only while the instance or the server is stopped, or on a copy of the store. Loupe can also connect to a running server, and then takes no lock;
- `zoe backup --path` needs the store free. Behind a server, `zoe backup --server` [reads the running server](backup-restore.md#back-up-a-running-server). In-process, stop the instance for a backup;
- `read-only true` in `<zoe>` does not let a second process open the store.

## A copy of the files of a store

A copy of the folder of a store has the identity of the original. ZOE does not see that it is a copy, so the copy opens with the blob directory of the original when an option names it, and can remove a blob file there. Run [`zoe new-identity`](../reference/cli.md#zoe-new-identity) on the copy first. A restore, a fork and a conversion need nothing: each makes a new identity.

## A slow first open after a crash

After a process ends without a close, the next open repairs the database file. The repair reads every page of the file, shows no progress and cannot stop. On a large store, it takes long. Give the startup probe of a server time.

## A stock ZEO client and a server host that dies

When the host of the server loses its power, a stock ZEO client waits about 15 minutes before it connects again. The native client of `<zoeclient>` needs at most 5 seconds. A setting of the operating system makes the time of the stock client shorter (see [Connect clients](clients.md#a-server-host-that-dies)).

## A pair of servers

- While the leader acknowledges alone, a loss of its host loses the commits that the standby does not hold (see [A commit waits for the standby](server.md#a-commit-waits-for-the-standby)).
- `zoe admin promote --leader-is-stopped` believes the person. When the other server still runs and nobody reaches it, both servers take commits. At the first contact, one of them stops, and its later commits do not come over.
- When the connection breaks in the middle of a switchover, both servers can be standbys. Run `zoe admin promote` again on one of them.
- A crash or a loss of the leader during a pack can cost a new copy: the old leader removed more than the new one, and copies the whole store when it comes back.
- A switchover fails while a pack runs on one of the two servers, and a standby packs again after each start. Run `zoe admin promote` again after the pack.
- On Kubernetes, a leader whose store takes no more commits, for example because its disk is full, keeps the Lease: no failover comes by itself. Its log has the line `the fold of the write-ahead log failed: the store halts`, or its clients get an error for each commit. [Move the leader](deploy-kubernetes.md#move-the-leader).
- A store whose copy, catch-up or return stopped in its middle cannot lead before it followed its leader to the end.
- A standby that starts without its leader serves no reads before the leader is back or somebody promotes it. It cannot know what the leader published last.
- When the leader dies right after a commit, the stock client can know a commit that the standby did not show yet. It then does not read from the standby before the promotion, and the native client tries it again.
- A leader confirms a new consumer of the outbox, or a new named consumer of the change feed, without its standby. When the standby takes the lead at that moment, it does not know the consumer. The next subscribe then starts at its last commit, and the consumer misses the messages between the two. The position that each subscribe returns tells it: it is after the one before. A consumer that got a message does not start again.
- The clients of the [read port](server.md#reads-from-both-servers) of a standby lose their connection for a moment when the standby takes what it missed.
- A server that was away when its leader wrote vectors for old texts embeds these texts again after its promotion.

## The KV namespaces outside ZOE

A `Data.fs` holds no KV namespace and no sequence. `zoe convert --to-data-fs`, `zodbconvert`, and a copy through the ZODB iterator leave them out: the queue of queued indexing, the locks of edit forms, and the records of a moved registry. See [Plone](plone.md#uninstall) before you leave ZOE.

## Not built yet

The store and the server:

- a backup of a store that a Zope instance holds in-process, a continuous backup, and dumps to a bucket;
- a failover without a person on a host: [a standby](server.md#a-leader-and-its-standby) takes the lead only after `zoe admin promote`. On Kubernetes, [the Lease](deploy-kubernetes.md#who-leads) decides;
- a backup from the standby of a pair, a second replica, and a backup job in the manifests for Kubernetes;
- blobs in an object store, such as S3;
- a fork of a store that a server holds;
- a converter from RelStorage;
- the reload of a TLS certificate without a restart.

MCP:

- tools that write, such as a pack or a backup;
- a login with the account and the permissions of a Plone user.

Loupe:

- the window takes no key, so it does not open the folder of an encrypted store. It can connect to a server that serves the store;
- the integrity check does not list the classes that the site does not provide: use `zoe verify --classes`;
- the live tail shows no lock waits, no conflicts and no sizes;
- the editor does not undo several transactions in one step, does not create or copy a blob, and does not offer the classes of the store for a create;
- on a server, Loupe shows no inbound references, does not run the dry run of a pack, and does not close one client;
- the dialogs list no lock of a transaction that did not vote yet, and no lock on a store folder. The lock table leaves out some locks of the server (see [The admin calls](../reference/protocol.md#the-admin-calls));
- on a classic ZEO server, Loupe only reads, and only the refusal of expert mode has a test.
