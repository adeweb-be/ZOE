# Deployment

This directory holds the files that run `zoe serve`: the Tier 1 and Tier 2 manifests for Kubernetes, a Helm chart with the same objects, the units for a host, and the Grafana dashboard of the metrics. `just deploy check` checks them, and `just deploy kind` runs a pair on a cluster. [Known issues](../docs/guide/known-issues.md#not-built-yet) lists what is not built.

The user guide gives the steps for a user: [Deploy on a host](../docs/guide/deploy-host.md), [Deploy on Kubernetes](../docs/guide/deploy-kubernetes.md) and [Monitoring](../docs/guide/monitoring.md).

| Path | Holds |
| --- | --- |
| `tier1/` | the Tier 1 manifests: one server as a StatefulSet |
| `tier2/` | the Tier 2 manifests: a leader and a standby as a StatefulSet of two |
| `helm/` | the Helm chart, with the values for Tier 1 and Tier 2 |
| `systemd/zoe.service` | the systemd unit of `zoe serve` on a host |
| `supervisor/zoe.conf` | the supervisor program of `zoe serve` on a host |
| `zoe.toml` | an example of the configuration file on a host |
| `grafana/zoe.json` | the Grafana dashboard |
| `kind/` | the scenarios of a pair on a cluster in Docker, which `just deploy kind` runs |
| `tests/` | the tests that `just deploy check` runs |

## Tier 1 on Kubernetes

Tier 1 is one `zoe serve` as a StatefulSet with one replica, and one volume for the store and its blobs. The Plone instances are ZEO clients of the Service `zoe` on port 8100, under the storage name `1`.

| File | Object |
| --- | --- |
| `tier1/configmap.yaml` | the ConfigMap `zoe` with the configuration file `zoe.toml` |
| `tier1/statefulset.yaml` | the StatefulSet `zoe`, with the volume claim template `data` |
| `tier1/services.yaml` | the Service `zoe` on the ZEO port, and the headless Service `zoe-admin` on the admin port |
| `tier1/servicemonitor.yaml` | the ServiceMonitor `zoe`, which scrapes `/metrics` on the admin port |
| `tier1/poddisruptionbudget.yaml` | the PodDisruptionBudget `zoe` with `maxUnavailable: 0` |
| `tier1/networkpolicy.yaml` | the NetworkPolicy `zoe`, which opens the ZEO port to every client and the admin port only to Prometheus and to the pods with the label `zoe.dev/admin: "true"` |

Every object has the label `app.kubernetes.io/name: zoe`. Before you apply them, set:

- the image of the StatefulSet, to the image that you built and pushed to your registry (see [Install](../docs/guide/install.md#push-the-image-to-your-registry)). The file names `ghcr.io/adeweb-be/zoe:latest`, which is not published yet;
- the storage class of the volume claim template, to an SSD class of the cluster. The fsync latency of the class sets the write throughput: benchmark the class before you choose it;
- the size of the volume claim and the resources of the container;
- the labels of the ServiceMonitor that the `serviceMonitorSelector` of your Prometheus selects. The ServiceMonitor needs the CRDs of the Prometheus Operator; without them, do not apply `servicemonitor.yaml`;
- the source of Prometheus in the NetworkPolicy: the namespace of your Prometheus, `monitoring` in the file, and the labels of its pods. The policy needs a network plugin that enforces NetworkPolicy.

Then apply the directory in a namespace:

    kubectl apply -n <namespace> -f deploy/tier1/

The probes use the admin port. It has no authentication: a pod that reaches it can drain the server and read the feed of the commits (see [The admin port](../docs/guide/monitoring.md#the-admin-port)). The startup probe waits for `/healthz` while the stores open: an open can take long, for example when it rebuilds the free-space map after a stop that was not clean, and `/healthz` gives 503 until the end of the open. The liveness probe on `/healthz` starts after it. The readiness probe on `/readyz` keeps clients away until the stores are ready, and from SIGTERM on.

On SIGTERM, the server completes the `tpc_finish` calls that it received, aborts the other transactions and closes the stores. `shutdown-timeout` (30 seconds) bounds its wait for the calls and the connections, not the close of the stores after it. `terminationGracePeriodSeconds` is 45, above it. If you change `shutdown-timeout` in the ConfigMap, keep the grace period above it.

The PodDisruptionBudget stops a node drain from evicting the server, because one replica means that an eviction stops all writes. Move the pod in a manual window: delete it, and the StatefulSet starts it again.

The manifests hold no backup job and open no replication port. `zoe backup --server` backs up a running server through that port (see [Back up and restore](../docs/guide/backup-restore.md) in the user guide).

## Tier 2 on Kubernetes

Tier 2 is a pair of `zoe serve`, a leader and a standby (ADR 0075). It has the objects, the names and the labels of Tier 1, and `tier2/rbac.yaml` with the right on the Lease `zoe`, which decides who leads. [The guide](../docs/guide/deploy-kubernetes.md#a-pair-of-servers) gives the steps, the clients and the failover. The manifests differ from Tier 1 where the pair needs it:

- **A configuration file for each pod.** The two pods share one template, and each one needs the address of the other. `ZOE_CONFIG` holds `$(POD_NAME)`, which Kubernetes replaces, so each pod reads its own file, and a third pod finds none. The image needs no shell.
- **A ready pod can serve now.** The readiness probe asks `/readyz?standby=ok`, which gives 200 on the leader, and on the standby that the Lease names as in sync. `/readyz` alone gives 503 on each standby. The next two points follow from it.
- **`updateStrategy: RollingUpdate`.** Kubernetes replaces `zoe-1`, and replaces `zoe-0` only when `zoe-1` is ready. No `minReadySeconds`: the leader waits for the confirmations of its standby before it names it in the Lease. Kubernetes 1.36 and older do not look at `zoe-0` before they replace `zoe-1`, so the guide checks both pods first.
- **`minAvailable: 1`.** A drain evicts the leader only while its standby is in sync. `maxUnavailable: 1` gives the same with two replicas, but with `replicas: 1`, a step on the way from Tier 1, it lets a drain evict the only server.
- **`podManagementPolicy: Parallel`.** With `OrderedReady`, `zoe-1` does not start before `zoe-0` is ready, and `zoe-0` can need `zoe-1` to get ready.
- **The headless Service publishes the pods that are not ready.** Two servers that start look for each other before one of them is ready.
- **The Lease is not in the manifests.** The servers make it, because it must live as long as the volumes. A delete of the manifests that removes it lets an old leader come back with an old state. So the Role gives `create`, in a rule of its own: Kubernetes cannot limit it to a name.
- **No TLS on the replication port.** The certificates come from the site, and the ZEO port takes them too. The NetworkPolicy lets only the pair reach the port. The ConfigMap holds the keys as comments.
- **No rule for the traffic that the pods send.** A wrong address of the API server in such a rule stops the election without a word.

## The Helm chart

`helm/` gives the objects of `tier1/` by default, and those of `tier2/` with the value `tier: 2`. [The guide](../docs/guide/deploy-helm.md) lists the values.

- **The plain manifests come first.** They hold the comments that explain each field. A change of a manifest needs the same change in the template: `tests/test_helm.py` compares the two.
- **A value is there only when a site must set it.** Another field needs the plain manifests.
- **The release gives the names.** Its name is the name of the objects and the label `app.kubernetes.io/name`, so two releases can share a namespace.
- **The volume of the certificate is in `templates/_helpers.tpl`.** `tests/test_tier1.py` refuses its key in each YAML file here.

## The scenarios on a cluster

`just deploy kind` starts a cluster of [kind](https://kind.sigs.k8s.io/) in Docker, with a control plane and two workers, and puts the chart on it as a pair. Then it runs each scenario while four native clients commit:

| Scenario | What stops |
| --- | --- |
| `kill` | the process of the leader, with SIGKILL, two times |
| `node` | the node of the leader, as a loss of power does; it starts again after the failover |
| `partition` | the network between the leader and the rest: its standby and the API server. The clients still reach it |
| `rolling` | each server, one after the other, with `kubectl rollout restart` |
| `api` | the API server; the lead must not move |

After each one, it checks that the leader holds every commit of the run that a client got a reply for, that one server led in each term, and that the pair is in sync again. It prints the time without a leader: the longest time in which no client got a reply. It fails when a client waited more than 10 seconds.

    devenv --profile kind shell -- just deploy kind

- **The binary.** The run builds the static binary of the checkout and puts it into an image with the user and the settings of the release image. `--binary FILE` takes the file of `just release binary DIR` or another static binary, and `--image NAME` takes an image that Docker holds, by its name or its id, such as the one of `just release` after `docker load`. The clients are the ones of the checkout, so uv builds the package `zoedb` too.
- **What it needs.** Linux and Docker, because the run reaches the nodes on the network of Docker. The first run fetches the image of the nodes, and Docker keeps it.
- **What it leaves.** The cluster, its network, its image and its kubeconfig have a name of their own, `zoe-kind-` and eight hexadecimal digits. The run removes them at the end, also after a failure or Ctrl-C, and touches nothing else. After a failure, the logs of the cluster are in `target/deploy/kind/`. A run that gets SIGKILL cleans nothing: `kind delete cluster --name NAME`, `docker network rm NAME` and `docker image rm NAME:run` do.
- **A pod of the cluster that ends with `too many open files`** hits the limit of the host. `sudo sysctl fs.inotify.max_user_instances=512` raises it until the next start.

## A host with systemd or supervisor

The server is one static binary, with no Python on the host. Install it as `/usr/local/bin/zoe`, create the user `zoe`, and install `zoe.toml` as `/etc/zoe/zoe.toml`. Set the addresses in it: the ZEO port on the private address that the clients reach, and the admin port, which has no authentication, on the loopback address or a private one, never on a public one.

- systemd: copy `systemd/zoe.service` to `/etc/systemd/system/`, then run `systemctl daemon-reload` and `systemctl enable --now zoe`. systemd creates `/var/lib/zoe` for the user `zoe`.
- supervisor: create `/var/lib/zoe` and `/var/log/zoe`, owned by `zoe`, copy `supervisor/zoe.conf` into the include directory of supervisord, then run `supervisorctl update`.

The server needs a hard limit of 65,536 open files or more, and raises its soft limit to it at its start. The systemd unit sets it. With supervisor, set `minfds` in the section `[supervisord]` of the main configuration file. In Tier 1, the container runtime of the node sets it.

Both stop the server with SIGTERM and wait 45 seconds, above `shutdown-timeout`, before they send SIGKILL. Both restart the server when it fails; a stop on SIGTERM exits with 0, and is not a failure.

## The Grafana dashboard

Import `grafana/zoe.json` in Grafana and choose a Prometheus data source that scrapes the admin port. The dashboard plots, for each storage: the commit latency (`zoe_finish_latency_seconds`), the vote latency, the fsync batch size (`zoe_fsync_batch_size`), the lock wait (`zoe_lock_wait_seconds`), the conflicts resolved by path (`zoe_conflicts_resolved_total`) and raised, the invalidation queue depth (`zoe_invalidation_queue_depth`), the commits and loads per second, the load latency and the connected clients.
