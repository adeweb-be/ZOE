# Deploy on Kubernetes

Tier 1 is one `zoe serve` as a StatefulSet with one replica, and one volume for the store and its blobs. The Plone instances are ZEO clients of the Service `zoe` on port 8100, with the storage name `1`. The manifests are in [`deploy/tier1/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/tier1) of the repository. `just deploy check` tests them.

Tier 1 has one writer. A reschedule of the pod stops the server for some seconds, and the clients reconnect. There is no Helm chart and no tier with replicas (see [Known issues](known-issues.md#not-built-yet)).

## The objects

| File | Object |
| --- | --- |
| `configmap.yaml` | the ConfigMap `zoe`, with the configuration file `zoe.toml` |
| `statefulset.yaml` | the StatefulSet `zoe`, with the volume claim template `data` |
| `services.yaml` | the Service `zoe` on the ZEO port, and the headless Service `zoe-admin` on the admin port |
| `servicemonitor.yaml` | the ServiceMonitor `zoe`, which scrapes `/metrics` on the admin port |
| `poddisruptionbudget.yaml` | the PodDisruptionBudget `zoe`, with `maxUnavailable: 0` |
| `networkpolicy.yaml` | the NetworkPolicy `zoe`, which opens the ZEO port to every client and the admin port only to Prometheus and to the pods that you label |

Every object has the label `app.kubernetes.io/name: zoe`.

## Before you apply them

Set these values in the files:

- the image of the StatefulSet: the image that you pushed to your registry, with a release tag (see [Install](install.md#push-the-image-to-your-registry)). The file names `ghcr.io/adeweb-be/zoe:latest`, which is not published yet;
- the storage class of the volume claim template, to an SSD class of your cluster. The fsync latency of the class sets the write throughput, so measure the class before you choose it;
- the size of the volume claim, 20 GiB in the file, and the resources of the container. [The memory of the server](deploy-host.md#the-memory-of-the-server) gives the parts of its memory limit, 2 GiB in the file;
- the labels of the ServiceMonitor that the `serviceMonitorSelector` of your Prometheus selects. The ServiceMonitor needs the CRDs of the Prometheus Operator. Without them, do not apply `servicemonitor.yaml`;
- the source of Prometheus in the NetworkPolicy: the namespace of your Prometheus, `monitoring` in the file, and the labels of its pods. With other values, Prometheus cannot read the metrics.

Then apply the directory in a namespace:

```sh
kubectl apply -n NAMESPACE -f deploy/tier1/
```

## How the pod runs

- The image sets `ZOE_PATH=/var/lib/zoe` and `ZOE_LISTEN=0.0.0.0:8100`. The volume `data` mounts at `/var/lib/zoe`. The ConfigMap gives the other settings, in `ZOE_CONFIG=/etc/zoe/zoe.toml`. An environment variable wins over a key of the file.
- The container runs as the user 65532, with a read-only root file system and no capability.
- The startup probe waits for `/healthz` while the store opens, up to one hour. An open after a stop that was not clean repairs the database file, and takes longer on a large store. The liveness probe on `/healthz` starts after it.
- Kubernetes has no field for the limit of open files: the container runtime of the node sets it. At its start, the server raises its soft limit to the hard limit and logs it as `the limit of open files`. Check that line: the limit must be 65,536 or more when many instances connect. If it is lower, raise it in the configuration of the container runtime.
- The readiness probe on `/readyz` keeps the clients away until the store is ready, and from SIGTERM on. The manifests run one server: a [standby](server.md#a-standby) never gets ready.
- The admin port 8101 has no authentication and listens on the pod network. The NetworkPolicy guards it, see below.

## Who reaches the ports

The NetworkPolicy selects the pod of the server, so it closes each port that it does not name to the other pods:

| Port | Who reaches it |
| --- | --- |
| 8100, ZEO | every client, as without the policy. To let only the Plone instances through, add the labels of their pods as a source. |
| 8101, admin | Prometheus, and the pods of the same namespace with the label `zoe.dev/admin: "true"`. Give this label to a pod that runs `zoe admin`, `zoe feed` or `zoe mcp --admin`. |
| another port | nobody. The manifests open no MCP listener, no replication port and no read port: when you set `mcp-listen`, `replication-listen` or `read-listen`, add its port to the policy, for the pods that need it only. |

- The policy needs a network plugin that enforces NetworkPolicy. Without one, the cluster accepts the object and each pod still reaches the admin port. To check it, call `/readyz` on the Service `zoe-admin` from a pod without the label: the call must time out or fail.
- The probes come from the kubelet, on the node of the pod, and the plugin must let that node through. So the policy does not stop a process of that node, and with most plugins it does not stop a pod with `hostNetwork` there.
- Whoever may create a pod in the namespace can give it the label, and so reaches the admin port.

## Stop and move the pod

On SIGTERM, the server completes the commits that it received, aborts the other transactions and closes the store. `shutdown-timeout`, 30 seconds, bounds its wait for the calls and the connections, not the close of the store after it. `terminationGracePeriodSeconds` is 45, above it. If you raise `shutdown-timeout` in the ConfigMap, raise the grace period above it.

The PodDisruptionBudget stops a node drain from evicting the server: one replica means that an eviction stops all writes. Move the pod in a planned window: delete it, and the StatefulSet starts it again, on the same volume.

## Back up

The manifests hold no backup job. To back up while the server runs, set `replication-listen` in the ConfigMap, add its port to the container, to a Service and to the policy, and run `zoe backup --server` in a job of your own, with a volume for the dumps. See [Back up a running server](backup-restore.md#back-up-a-running-server). The port gives the whole store: use TLS with a client CA, or let only the pod of the job through the policy.
