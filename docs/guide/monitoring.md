# Monitoring

`zoe serve` reports through four channels: the admin port, the metrics, the logs and the traces. The in-process storage has no admin port and no metrics, and its lines go to the `logging` module of Python (see [The logs of the in-process storage](#the-logs-of-the-in-process-storage)).

## The admin port

`--admin-listen HOST:PORT`, or the key `admin-listen` of the configuration file, opens the admin port: a small HTTP server for the probes of a supervisor, for Prometheus, for the change feed and for the admin calls. Without it, the server opens no admin port.

The admin port has no authentication, and it stays plain HTTP when the ZEO port speaks TLS. Anyone who reaches it can:

- drain a storage, which closes its clients and stops their site until a resume (`/admin/drain`, `/admin/resume`);
- read the user, the description and the classes of each transaction in the feed (`/feed`);
- read the clients and their locks, and add, move or remove a consumer of the feed (the other calls of `/admin/`).

So put it on the loopback address or on a private address, never on a public one. Let only the supervisor, Prometheus, and the hosts that run `zoe admin`, `zoe feed`, `zoe mcp --admin` or Loupe reach it. The manifests for Kubernetes put it on the pod network, behind a NetworkPolicy that names who reaches it (see [Deploy on Kubernetes](deploy-kubernetes.md#who-reaches-the-ports)). [Protocol](../reference/protocol.md#the-admin-calls) lists the calls.

The admin port takes no request of a web page, so that a page in the browser of an operator cannot drain a storage. It answers 403 in two cases:

- A request for `/feed` or under `/admin/` has the header `Origin`, which a browser sends for a page. The probes and `/metrics` do not check this header.
- The port listens on a loopback address, such as `127.0.0.1:8101`, and the header `Host` of a request, for any path, does not name one. `localhost`, an address of `127.0.0.0/8` and `[::1]` pass, with any port, so a tunnel and `kubectl port-forward` work. Give Prometheus and the command line one of these names, not a name of your own: `zoe admin` and `zoe feed` end with 1 and the message of the 403. Loupe takes any name of the address.

On an address that is not loopback, the port checks no `Host`, because it does not know its names there. A web page that gives its own name the address of the port (DNS rebinding) can then read `/metrics`, `/feed` and the lists under `/admin/`. Let only the hosts that need the port reach such an address.

| Path | 200 when | 503 when |
| --- | --- | --- |
| `/healthz` | every store is open; the server is one of [a pair](server.md#a-leader-and-its-standby), and waits, follows, or leads with closed ports | the stores still open |
| `/readyz` | every store is open and ready | the stores still open; the server stops; a storage drains or is drained; the lock table of a store held entries at the open; the server is [a standby](server.md#a-standby), or waits for its peer |
| `/metrics` | every store is open | the stores still open |

**`/readyz?standby=ok`** also gives 200 on a standby that can take the place of its leader now, with the line `1: standby`. Without an election, its stream is live. With [one](deploy-kubernetes.md#who-leads), the Lease names it as in sync, and it read the Lease in the last seconds. Use it where a ready server must be one that can serve soon, as the manifests of a pair do. Do not send clients to a server because of it: a standby refuses them.

The body of `/healthz` has one line for each storage, such as `1: open`, or the line `starting`. During a stop, `/healthz` still answers 200. The body of `/readyz` has one line for each storage, such as `1: ready`, or the line `starting` or `stopping`. A storage in [maintenance mode](server.md#maintenance-mode) answers `NAME: draining`, then `NAME: drained`. A store whose lock table held entries at the open answers `NAME: not ready: the lock table held entries at the open`; see [Troubleshooting](troubleshooting.md#readyz-answers-not-ready).

Use `/healthz` for a liveness probe and `/readyz` for a readiness probe. An open after a stop that was not clean repairs the database file, and takes longer on a large store: give the startup probe time.

## Metrics

`/metrics` gives the metrics in the Prometheus text format. Each metric but `zoe_mcp_sessions` has the label `storage`, the storage name. Some metrics to watch:

| Metric | Watch for |
| --- | --- |
| `zoe_finish_latency_seconds` | the time of a commit until it is durable. It follows the fsync latency of the disk. |
| `zoe_vote_latency_seconds`, `zoe_lock_wait_seconds` | votes that wait for the locks of hot objects |
| `zoe_conflicts_raised_total` | the conflicts that the clients see, which make Zope retry a request |
| `zoe_conflicts_resolved_total` | the conflicts that the store merged (`path="native"`) or that the client resolved (`path="python"`) |
| `zoe_structural_merges_total` | the results of the merges, by tier, mode and outcome, also in shadow mode |
| `zoe_writes_on_get_total` | the records that GET and HEAD requests wrote, by class. `zoe.plone` marks these requests. |
| `zoe_clients_connected` | the connected clients |
| `zoe_invalidation_queue_depth` | a client that reads its invalidations too slowly. Past `--client-queue-size`, the server closes its connection. |
| `zoe_replication_in_sync` | a 0 on the leader of a pair: the server acknowledges alone, or its standby is not whole (see [A leader and its standby](server.md#a-leader-and-its-standby)). Give this an alert. |
| `zoe_replication_confirm_seconds` | the part of a commit that waits for the standby: its network and its disk |

[Admin port, metrics and logs](../reference/metrics.md) lists every metric and the buckets of the histograms.

### The lag of a standby

A server with `--peer` gives these metrics (see [A standby](server.md#a-standby)):

| Metric | Watch for |
| --- | --- |
| `zoe_replication_role` | a pair with no server at 1, or with two. A server that waits for its peer gives no sample |
| `zoe_replication_last_message_seconds` | a time more than a few seconds ago: the standby lost its leader, which sends a message once a second |
| `zoe_replication_leader_tid`, `zoe_replication_applied_tid` | two tids that stay different: the standby does not hold the last commits. Prometheus keeps about 16 digits of a tid, so compare whether they differ for long, not by how much |
| `zoe_replication_lag_tids`, `zoe_replication_waiting_bytes` | a number that grows: the disk of the standby is slower than the commits |

## The Grafana dashboard

[`deploy/grafana/zoe.json`](https://github.com/adeweb-be/ZOE/blob/main/deploy/grafana/zoe.json) is a dashboard of these metrics. Import it in Grafana, and choose a Prometheus data source that scrapes the admin port. It plots, for each storage: the commit latency, the vote latency, the fsync batch size, the lock wait, the conflicts, the invalidation queue depth, the commits and loads per second, the load latency and the connected clients.

## Logs

The logs go to stderr, from the level INFO on. `--log-format json` writes one JSON object on each line, for a log collector. Each line of a connection names the client: the label that the client set, or its address. A log line holds no pickle bytes, no user and no description of a transaction.

Lines to look for:

| Message | Means |
| --- | --- |
| `lock held past lock-warn` | a commit held the lock of an object longer than `--lock-warn`. The line names the oid. |
| `transaction open past transaction-warn` | a transaction stayed open longer than `--transaction-warn` |
| `repaired the store` | the store was not closed cleanly, and the open repaired it |
| `transaction timeout after the vote: closing the connection` | a client voted and then did not finish within `--transaction-timeout` |
| `no frame within the idle timeout: closing the connection` | a client sent nothing for `--idle-timeout` |
| `accept failed` | the server cannot take a new connection, most often because it reached its limit of open files (see [Troubleshooting](troubleshooting.md#accept-failed-too-many-open-files)) |
| `too many connections that did not register: closing the oldest` | many peers connect to the ZEO port and send no `register`: a port scan, a health check on the wrong port, or an attack |
| `the shutdown timeout ends: closing the connections that remain` | a stop reached `--shutdown-timeout` |
| `the server acknowledges the commits alone` | the leader of a pair waited `--replication-timeout` for its standby. The line gives the storage and the reason (see [A leader and its standby](server.md#a-leader-and-its-standby)) |
| `the standby is in sync: each commit waits for its confirmation` | the standby of a leader holds each commit again |
| `the standby holds the store of its leader, and follows its commits` | the copy or the catch-up of [a standby](server.md#a-standby) ended |
| `the standby does not follow its leader, and tries again` | the line gives the reason, such as a refused connection or another store at the address of the peer. The line comes once for each reason |
| `the server waits, and serves no client` | a server with a peer cannot know if it may lead. The line gives the reason (see [Who leads after a start](server.md#who-leads-after-a-start)) |
| `a person promoted the server` | `zoe admin promote` made the server lead |
| `the server is a standby now, and gives the lead away` | the old leader of a switchover ended its work |
| `another server leads in a higher term` | the server was replaced: it closed its clients, and follows its peer |
| `the store led before its peer` | an old leader came back, and removed the commits after `cut_after`, which no client saw |
| `the read port is open`, `the read port is closed` | the clients that only read come and go: the port closes when a standby takes what it missed (see [Reads from both servers](server.md#reads-from-both-servers)) |
| `the peer leads too, in the same term` | two servers lead one store. Stop one of them (see [Change the leader](server.md#change-the-leader)) |
| `the store cannot go on after a pack of the leader or of its own: a new copy replaces the store` | the standby was away during a pack, or an old leader packed more than the new one. It copies the whole store again |

`--lock-warn` and `--transaction-warn` are off by default. Turn them on to find slow commits.

### The logs of the in-process storage

In-process, the lines go to the `logging` module of Python, from the level INFO on. So they are in the event log of the Zope instance, and the level of its loggers filters them:

| Logger | Its lines are about |
| --- | --- |
| `zoe.storage` | the storage: the commits that an open lost, the errors of the sweep, a consumer of the outbox that the sweep dropped, a conflict log that does not write |
| `zoe.core` | the store: its write-ahead log, its merge policy |
| `zoe.catalog` | the catalog mirrors and the text indexes |
| `zoe.vectors` | the vectors and their indexes |

A line of `zoe.core`, of `zoe.catalog` or of `zoe.vectors` does not name its store. The lines hold no pickle bytes, no text of a document, no user and no description of a transaction.

Lines to look for:

| Message | Means |
| --- | --- |
| `the open cut the damaged last entry of the write-ahead log` | the open lost the commits that the line names (see [Troubleshooting](troubleshooting.md#the-open-cut-the-damaged-last-entry-of-the-write-ahead-log)) |
| `the fold of the write-ahead log failed: the store halts` | the store refuses every later commit, for example because the disk is full. Correct the cause, then restart the instance. |
| `a sweep step failed` | the expired keys and the read messages of the outbox stay until a later step passes. The storage runs a step once a minute. |
| `the queue of the log was full` | the process gave lines faster than its handlers wrote them, and the oldest lines are lost |

## Traces

`zoe serve` exports OpenTelemetry spans over OTLP when the variable `ZOE_OTLP_ENDPOINT` names a collector, such as `http://127.0.0.1:4318`. Each call of a client is a span, and so are each lock wait, each fsync and each batch of a pack. `zoe.zeo.ClientStorage` sends its trace context when the package `opentelemetry` is installed in the instance, so a slow Plone request and the work of the server show in one trace. [Traces](../reference/metrics.md#traces) gives the variables.
