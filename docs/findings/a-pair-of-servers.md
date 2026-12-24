# Finding: a pair of servers loses no acknowledged commit, and a commit then waits for a second sync

Card ZOE-613. Gate of phase 5. ADR 0075.

**Verdict.** The gate is met. On a cluster of `kind`, each of the five scenarios of `just deploy kind` ran three times under clients that commit: no acknowledged commit was missing, and no client waited longer than 7.3 s for a reply, under the bound of 10 s. The price is the commit: with both servers on one disk, the median commit takes 2.0 to 2.4 times as long as on a server alone, and the pair commits about half as much. Without Kubernetes, a person promotes the standby: after the command, the native client commits again in about one second.

All the runs were on one machine (Intel Core Ultra 7 155H, one NVMe disk with encryption, Linux), with other programs beside them. Read the ratios, not the times.

## The gate: the five scenarios on a cluster

The Helm chart as a pair on two workers, with the defaults of the chart and four native clients. "Without a leader" is the longest time in which no client got a reply. "Slowest client" is the longest wait of one client for a reply.

| Scenario | What happens | Without a leader | Slowest client | Missing commits |
| --- | --- | ---: | ---: | ---: |
| `kill` | the leader is killed twice, so its standby leads | 6.0, 7.1, 6.0 s | 6.1, 7.1, 6.0 s | 0 |
| `node` | the node of the leader stops, as in a loss of power | 7.1, 7.0, 6.3 s | 7.1, 7.1, 6.4 s | 0 |
| `partition` | the leader loses its standby and the API server, and its clients still reach it | 7.2, 7.1, 6.3 s | 7.3, 7.1, 6.3 s | 0 |
| `rolling` | both pods restart, one after the other | 7.1, 4.1, 7.0 s | 7.1, 4.1, 7.1 s | 0 |
| `api` | the API server stops for a time | 0.2, 0.0, 0.0 s | 0.3, 0.1, 0.0 s | 0 |

The same servers ran all the scenarios, one after the other, so the lead changed nine times. After each one, one server had led in each term, and the pair was in sync again. The clients got a reply for 48,139 commits in all, and the last leader held each of them.

- **`kill`, `node` and `partition` wait for the Lease.** The standby takes the lead when the Lease of the leader ends, so these times come from the settings of the Lease and not from the work.
- **`rolling`** restarts the two pods one after the other. A clean stop does not give the lead away. In each of these runs the pod of the leader was back before its Lease ended, and led again in the same term. So this time is the stop and the start of one pod.
- **`api`** moves nothing: the leader goes on while its standby confirms.

**A first run was over the bound.** In two of its three rounds, `node` took 12.0 and 12.1 s, with no commit missing. The servers were not the cause: the standby led after about 7 s. The native client tried both servers at once, and tried again only after both attempts ended. The attempt at the dead host took 5 s to end. The client now tries the server that refused it again in the meantime. The table gives the run with that client.

## Without an election: a person promotes

`just bench failover`, five rounds of each end of a leader, medians. The harness sends `zoe admin promote` at once, so the time that a person needs comes on top.

| End | To the promotion | First commit, native client | First commit, stock client of ZEO | Old leader in sync again |
| --- | ---: | ---: | ---: | ---: |
| `kill` | 0.01 s | 1.02 s | 1.74 s | 0.15 s |
| `gone` | 3.22 s | 3.64 s | none in 30 s | 0.13 s |
| `switchover` | 0.04 s | 1.05 s | 1.31 s | 0.21 s |

No acknowledged commit was missing. The second after a promotion is the pause of the clients between two tries, not the work of the new leader. A host that is gone answers nothing, so the promotion asks it for about three seconds before it goes on. The stock client keeps its dead connection until the operating system gives up ([the settings](../guide/clients.md#the-settings-for-the-stock-client)).

## What 1,000 seeds of the simulator found

Each pull request runs 50 seeds of the simulated pair, with a person who promotes and with an election. At the end of the phase, each of the two ran with 1,000 seeds. No acknowledged commit was missing in any of them. Three things showed that 50 seeds did not:

- **Blob files of the old store stayed after a new copy** (18 seeds). A server that starts a new copy removes its old blob files. A loss of power in that removal left some of them, and nothing removed them later. The store was right, and only the disk space was lost. The next open now removes them.
- **A consumer started again at a later message** (1 seed). It subscribed for the first time on a leader that the standby had just replaced, and the new leader did not know it. A first subscribe needs no confirmation, so this is a [known limit](../guide/known-issues.md).
- **Both servers led in one term** (1 seed). The new leader was killed before the old one heard of its term, and a person then promoted the old one with `--leader-is-stopped`. ADR 0075 names this limit. The server that came back waited for a person, as it must, and kept its commits.

The simulator now knows the two limits, each with its exact conditions, and all the seeds pass. The process kill loop of `just crash` passed too: 200 rounds against a real server, and 1,000 seeds for each of its three simulated parts.

## What a confirmed commit costs

`just bench pair --rounds 8`. `single` is a server without a peer, `solo` a leader whose standby is away, `pair` a leader with its standby. Each number is the median of the rounds; the ratio is taken inside each round.

| Clients | p50 `single` | p50 `pair` | Ratio of p50 | Commits/s `single` | Commits/s `pair` | Ratio of commits/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2.1 ms | 4.6 ms | 2.05 | 288 | 146 | 0.52 |
| 4 | 3.9 ms | 8.3 ms | 2.10 | 681 | 313 | 0.42 |
| 16 | 4.3 ms | 9.6 ms | 2.39 | 2,491 | 1,310 | 0.50 |
| 50 | 10.7 ms | 20.3 ms | 1.98 | 4,057 | 1,920 | 0.53 |
| 4, a blob of 100 KB in each | 43.4 ms | 186.3 ms | 3.36 | 92 | 21 | 0.35 |

- **The wait is one more sync.** The leader sends a commit after its own sync, and the standby confirms it after a sync of its own. The mean time to the confirmation (3.3 ms with one client) is close to the mean time of the finish on the leader (2.9 ms).
- **Two hosts do better than this.** Both servers synced to one disk, so their syncs waited for each other. Two hosts have two disks, and add the round trip of the network instead.
- **A sync carries fewer commits in a pair**: 1.4 against 2.0 with 4 clients, 4.4 against 8.0 with 16, 13.8 against 24.4 with 50. The clients of a batch get their replies later, so fewer of them are back for the next batch.
- **Blobs cost the most.** The standby writes and syncs the whole file before it confirms.
- **`solo` costs nothing that shows**: its p50 is 0.92 to 1.03 times that of `single`. So a leader whose standby is away is as fast as a server alone.
- **The noise.** The ratios of single rounds go from 0.5 to 7.2, because the disk had other work. The medians of this run agree with those of a first run with four rounds (2.3 to 2.8), and `solo` near `single` says that they can be read. A p99 of this run cannot.

## How long a standby needs to come back

`just bench catch-up`, a leader with 100,000 rows of a namespace, three rounds, medians: 1.0 s after a pause without commits, 1.3 s after 10,000 missed transactions, 1.2 s for a new copy of the whole store. A pause without commits takes about as long as a whole copy, so on stores of this size a fixed second of the protocol counts, and not the work.

## What the checks of a dead host cost

The native client and `zoe serve` end a connection whose peer went silent: TCP keepalive when it is idle, and a look at the unanswered bytes every 500 ms when it is busy. `zoe-bench load`, only reads, the release build with the checks against the one before them, ten alternating pairs: the loads per second are 0.998 times those before with 8 clients (0.983 to 1.022) and 0.973 times with one client (0.884 to 1.053), and the p50 of a load does not change. No cost shows above the noise.

## Limits

- No run used two hosts, two disks or a real network. `kind` runs its nodes as containers of one machine, so a "lost node" is a container that stops.
- The stores were small. A large store takes longer to open and to copy.
- The clients on the cluster were native ones. The stock client has numbers from two servers on a host only. When a host is gone, it needs the settings of the operating system to be under the bound.
- The runs do not cover a disk that fails or fills. A leader whose store stops on an error keeps the Lease until its pod restarts ([known issues](../guide/known-issues.md)).
