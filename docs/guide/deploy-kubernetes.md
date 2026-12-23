# Deploy on Kubernetes

The repository holds manifests for two shapes of a server. `just deploy check` tests them.

| | Tier 1: one server | Tier 2: a pair of servers |
| --- | --- | --- |
| Manifests | [`deploy/tier1/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/tier1) | [`deploy/tier2/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/tier2) |
| The server stops or crashes | the site waits until the pod runs again | the site waits for some seconds, then the other server leads |
| The node of the server is lost | the site waits until the pod runs on another node, with the same volume | as above, and the volume can be lost too |
| A commit | waits for the disk of one server | waits for the disks of both servers and the network between them |
| It needs | one volume | two nodes, two volumes, the memory twice, and a right on one Lease |

Choose Tier 1 when the site can wait for a pod that starts again. Choose Tier 2 when it cannot, or when the loss of a volume must lose no commit. You can start with Tier 1 and [go to Tier 2](#from-tier-1-to-tier-2) later, with the same store. A pair replaces no backup: it copies a wrong change too.

[The Helm chart](deploy-helm.md) gives the same objects for both tiers. The next parts are about Tier 1. [A pair of servers](#a-pair-of-servers) is about Tier 2.

## One server

Tier 1 is one `zoe serve` as a StatefulSet with one replica, and one volume for the store and its blobs. The Plone instances are ZEO clients of the Service `zoe` on port 8100, with the storage name `1`. A reschedule of the pod stops the server for some seconds, and the clients reconnect.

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

## A pair of servers

Tier 2 is a pair of `zoe serve`: a leader, which takes the clients, and a standby, which holds a second copy of the stores and confirms each commit. When the leader is gone, the standby takes its place. [Run a server](server.md) tells how a leader and its standby work together. This part tells what is special on Kubernetes. The manifests are in [`deploy/tier2/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/tier2).

### The objects of the pair

| File | Object |
| --- | --- |
| `configmap.yaml` | the ConfigMap `zoe`, with a configuration file for each pod: `zoe-0.toml` and `zoe-1.toml` |
| `statefulset.yaml` | the StatefulSet `zoe` of two pods on two nodes, each with its own volume `data` |
| `services.yaml` | the headless Service `zoe`, whose DNS gives the address of both pods, and the headless Service `zoe-admin` on the admin port |
| `rbac.yaml` | the ServiceAccount `zoe`, the Role `zoe` with its rights on the Lease `zoe`, and their RoleBinding |
| `servicemonitor.yaml` | the ServiceMonitor `zoe`, which scrapes `/metrics` of both servers |
| `poddisruptionbudget.yaml` | the PodDisruptionBudget `zoe`, with `minAvailable: 1`: one ready server stays |
| `networkpolicy.yaml` | the NetworkPolicy `zoe`, which opens the ZEO port to every client, the replication port to the pair, and the admin port as in Tier 1 |

Before you apply them, set the same values as [for one server](#before-you-apply-them). Then:

- Write each setting of the server in both configuration files. They differ in `peer` only, which names the other server. The roles change at a failover, so a setting in one file only is there on some days and not on others.
- Give both pods the memory of the leader: the standby keeps the catalog mirrors and the indexes too.
- With Qdrant, two servers with the same `qdrant-prefix` write the same collections. Give each file its own prefix. This is the one other key that differs.
- The pair needs two nodes. A rule of the StatefulSet keeps the pods apart, so on one node the second pod waits.
- Leave `replicas` at 2. A leader has one standby, and a third pod has no configuration file.

After `kubectl apply -n NAMESPACE -f deploy/tier2/`, one pod leads and gets ready. The other one copies the stores, then it is ready too:

```text
NAME    READY   STATUS
zoe-0   1/1     Running
zoe-1   1/1     Running
```

**A ready pod leads, or can take the place of the leader now.** The readiness probe asks `/readyz?standby=ok` for this. [The Lease](#who-leads) tells which pod leads. A pod that runs and stays at `0/1` starts, copies the stores, catches up, or cannot follow the leader, and its log says which. Meanwhile, nobody can take the place of the other one.

### The two addresses in `zope.conf`

Give both servers to each client. The stock client:

```xml
<zodb_db main>
  cache-size 30000
  <zeoclient>
    server zoe-0.zoe:8100
    server zoe-1.zoe:8100
    storage 1
    name zeostorage
    var var
    blob-dir var/blobcache
    shared-blob-dir off
  </zeoclient>
  mount-point /
</zodb_db>
```

With plone.recipe.zope2instance, `zeo-address` takes both, separated by a space:

```ini
zeo-address = zoe-0.zoe:8100 zoe-1.zoe:8100
```

The native client takes the same two lines `server`, in a section `<zoeclient>` (see [Connect Plone to a server](clients.md)).

`zoe-0.zoe` is the name of the pod in the Service `zoe`, for a client in the same namespace. From another namespace, it is `zoe-0.zoe.NAMESPACE`.

The standby keeps its ZEO port closed. So a client that tries it goes on to the leader, and after a failover it finds the new leader by itself. No Service and no label moves.

### Who leads

One Lease of the namespace, with the name of the StatefulSet, holds the leader, its term and the standby that is in sync. Read it:

```sh
kubectl get lease zoe -n NAMESPACE \
  -o jsonpath='{.spec.holderIdentity} {.metadata.annotations.zoe\.dev/in-sync}{"\n"}'
```

`zoe-0 zoe-1` says that `zoe-0` leads and that `zoe-1` can take its place. `zoe-0` alone says that **the leader runs alone**: nobody can take its place now.

| Field of the Lease | Holds |
| --- | --- |
| `spec.holderIdentity` | the pod that leads |
| `metadata.annotations["zoe.dev/term"]` | the term: the number of the leadership, which goes up by one at each promotion |
| `metadata.annotations["zoe.dev/in-sync"]` | the standby that holds each commit that a client saw. It is absent while the leader runs alone |
| `spec.renewTime` | the time of the last renewal, on the clock of the leader. It is for people: a server looks only if the Lease changes, so the clocks of the nodes can differ |
| `spec.leaseTransitions` | how many times the leader changed |

- The first server that writes the Lease leads. An empty server does so only when the other one answers that it is empty too. The leader renews it every 2 seconds.
- A standby takes the Lease when it did not change for 5 seconds, when it names this standby as in sync, and when the standby lost its leader too.
- When the standby confirms nothing for `replication-timeout`, 5 seconds by default, the leader removes its name from the Lease, and only then goes on alone. When the standby holds each commit that a client saw, the leader waits for it again, and then names it.
- A leader that loses both its standby and the API server acknowledges nothing from then on: the standby can lead now. After `replication-timeout`, it closes its clients, also when no commit waits. It takes them again when the standby or the API server is back and nobody took its place.
- **While the API server is away**, the pair goes on, and so does a leader that runs alone. But no standby takes the place of a leader, and a server that starts waits for the API server before it leads.

**Do not delete the Lease** while the volumes of the pair exist. It says which server led last. Without it, an old leader that comes back can lead with an old state. For this reason, the manifests do not hold it, and `kubectl delete -f deploy/tier2/` leaves it.

### What a failover looks like

The leader ends: its process crashes, its pod is deleted, or its node dies.

1. The clients lose their connection. A request that reads or starts to write waits for a server, for `wait-timeout` at most, 30 seconds by default. A commit that was not acknowledged fails, or is there after the failover: its user looks and tries again. Each acknowledged commit is there.
2. The standby takes the Lease about 6 seconds after the last renewal. Before that, it asks the old leader once more, which takes up to 3 seconds more when the host does not answer. It writes the new term into its stores and opens its ZEO port. It keeps its catalog mirrors and its indexes, so it answers the first query at once.
3. The clients connect to it within 1 to 2 seconds.
4. The new leader runs alone. Its log says so at ERROR, and `zoe_replication_in_sync` is 0.
5. Kubernetes starts the old pod again. It finds the higher term, gives up the commits that no client saw, and follows the new leader. Then the Lease names it as in sync.

A leader whose container starts again before the standby takes the Lease leads again.

**A node that dies** has two more effects:

- The stock client does not see that the host is gone, and waits for the limits of its operating system. [A server host that dies](clients.md#a-server-host-that-dies) gives the settings. The native client connects to the new leader within some seconds.
- Kubernetes does not start the pod of a StatefulSet on another node by itself, because the lost node can still run it. Make sure that the node is off, then mark it: `kubectl taint nodes NODE node.kubernetes.io/out-of-service=nodeshutdown:NoExecute`. Kubernetes then detaches the volume and starts the pod on another node. Remove the taint when the node is back.

**A leader that ran alone and is lost.** Nobody takes its place, because the standby lacks commits that clients saw. Bring the leader back, on its volume. Only when this volume is lost for good, name the standby yourself:

```sh
kubectl annotate lease zoe -n NAMESPACE zoe.dev/in-sync=zoe-1
```

The standby then takes the Lease within some seconds, when its copy is whole. **This loses the commits that the standby does not hold**: those since the old leader went on alone. [What is at stake](#what-is-at-stake) tells how to see them first. Start the clients again, without the files of their client caches: a client refuses a server that is behind it. When the old leader comes back after all, it changes nothing and opens no ZEO port, because its store holds the lost commits. Its log says so.

#### What is at stake

Compare two times before you name a standby that is not in sync. The commits between them are lost:

- **The last commit that the standby holds.** Its last tid holds the time of the commit, in UTC. Read the tid on the admin port of the standby, and give it to the Python of a Plone instance:

  ```sh
  kubectl port-forward pod/zoe-1 8101 -n NAMESPACE
  # In a second terminal:
  curl -s http://127.0.0.1:8101/metrics | grep zoe_replication_applied_tid
  python -c 'from persistent.TimeStamp import TimeStamp; print(TimeStamp((TID).to_bytes(8, "big")))'
  ```

- **The end of the old leader.** `spec.renewTime` of the Lease is its last sign of life there. It can have served longer when the API server was away: its log and its last metrics tell.

Prometheus tells how many commits these are, when it scraped the old leader: take the last value of its `zoe_commits_total`, less the value when its `zoe_replication_in_sync` became 0. The counter starts at 0 again with each start of the server, and the commits after the last scrape are not in it. What these commits changed is on the lost volume only. The access log of the site can tell who wrote in that time.

### Move the leader

Read the Lease first. When it names a standby, delete the pod of the leader:

```sh
kubectl delete pod zoe-0 -n NAMESPACE
```

The leader ends the commits that it received, for `shutdown-timeout` at most, then the failover above follows. The site waits for some seconds and loses no commit. The pod starts again as the standby. `zoe admin promote` does not work here: the Lease alone decides, and the command says so.

When the Lease names no standby, do not delete the pod. The site would stop until the same pod is back. Nothing refuses this command.

**A drain of a node** moves the leader by itself. The PodDisruptionBudget keeps one ready server, so it lets the drain evict the leader only while the standby is in sync. Until then, it refuses, and `kubectl drain` tries again. It refuses the second node in the same way until the first server is ready again. On a cluster with two nodes, this is after `kubectl uncordon` of the first one.

### Update the pair

Kubernetes replaces one pod at a time: `zoe-1` first, then `zoe-0` when `zoe-1` is ready. So an update takes one failover when `zoe-0` leads, and two when `zoe-1` leads. The site waits for some seconds at each one, and loses no commit.

1. Check that both servers are ready. When one is not, repair it first:

   ```sh
   kubectl rollout status statefulset/zoe -n NAMESPACE --timeout=10s
   ```

2. Change the image, or a setting in both files of the ConfigMap, and apply the directory. A change of the ConfigMap alone replaces no pod: `kubectl rollout restart statefulset/zoe -n NAMESPACE` does.
3. Wait for the end: `kubectl rollout status statefulset/zoe -n NAMESPACE`.

**Do not skip step 1.** Kubernetes 1.36 and older replace `zoe-1` without a look at `zoe-0`. When `zoe-1` leads alone, the site stops until this pod is back, and with an image that does not start, it stays down until you apply the old image.

When the new `zoe-1` does not get ready, the update stops, and `zoe-0` leads alone. Apply the old image again, and Kubernetes replaces `zoe-1` once more.

**The way back to an older version** can stop after `zoe-1`. A newer standby can follow an older leader, but a newer leader can refuse an older standby. The site then goes on with `zoe-0` alone. Apply the newer image again.

### From Tier 1 to Tier 2

The pod `zoe-0` of the pair takes the volume `data-zoe-0` of Tier 1, with the store in it. The site stops during the first five steps.

1. Update Tier 1 to the image that the pair runs, and take a [backup](backup-restore.md). A pair serves no fork and no read-only store, and refuses `shared-blob-dir`.
2. In `deploy/tier2/`, set the image, the storage class, the sizes and your settings as in Tier 1, and `replicas: 1`.
3. Stop Tier 1. Kubernetes cannot change some fields of the StatefulSet and of the Service `zoe` in place, so delete both. The volume stays:

   ```sh
   kubectl scale statefulset zoe -n NAMESPACE --replicas=0
   kubectl wait pod/zoe-0 -n NAMESPACE --for=delete --timeout=120s
   kubectl delete statefulset/zoe service/zoe -n NAMESPACE
   ```

4. Apply `deploy/tier2/`. Wait until the Lease names `zoe-0`.
5. Give both addresses to the clients, and start them again. The site works. The leader runs alone, as in Tier 1.
6. Set `replicas: 2` and apply `statefulset.yaml` again. The second server copies the stores, which takes the time and the network of the whole store. The site goes on meanwhile.
7. Wait until the Lease names `zoe-1` as in sync. From now on, the pair survives the loss of a server.

`replicas: 1` in step 2 lets the site work before the copy starts. An empty server never leads beside a server with a store: it waits until its peer answers. So a new pair starts with `replicas: 2` at once.

### Who reaches the ports of the pair

The table of [Tier 1](#who-reaches-the-ports) holds for the pair, with one more port:

| Port | Who reaches it |
| --- | --- |
| 8103, replication | the two pods of the pair. To back up the running pair, add the pod of your job as a source: `zoe backup --server zoe-0.zoe:8103` reads the leader. A standby refuses it, so the job tries both. |

**The replication port has no TLS in the manifests.** It takes the certificate of the ZEO port, so each ZEO client needs TLS too, and only you can make the certificates. The NetworkPolicy is then the one guard of the port. Whoever gets past it can read the stores, and can confirm a commit that no other server holds. So use TLS when your network plugin does not enforce NetworkPolicy, or when you do not trust the network between the nodes. The store of an encrypted leader needs it: without TLS, the leader refuses its standby.

1. Make a certificate for both servers, for the names `zoe-0.zoe` and `zoe-1.zoe` and for both uses, server and client: the standby shows it to its leader. Put it into a Secret with the keys `tls.crt`, `tls.key` and `ca.crt`.
2. Mount the Secret in `statefulset.yaml`:

   ```yaml
   # in the container
   volumeMounts:
     - name: tls
       mountPath: /etc/zoe-tls
       readOnly: true
   # in the pod
   volumes:
     - name: tls
       secret:
         secretName: zoe-tls
   ```

3. Remove the `#` before the four keys `tls-cert`, `tls-key`, `tls-client-ca` and `peer-tls-ca` in both configuration files.
4. Give each client a certificate that this CA signed, and an `<ssl>` section (see [TLS](clients.md#tls)).

**The pods must reach the API server**, the DNS and each other. The policy of the pair limits no traffic that the pods send. When your namespace denies this traffic by default, add a policy, with the address and the port of your API server. `kubectl get endpointslices -n default -l kubernetes.io/service-name=kubernetes` gives them:

```yaml
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: zoe-egress
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: zoe
      app.kubernetes.io/component: server
  policyTypes: ["Egress"]
  egress:
    - to:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: zoe
              app.kubernetes.io/component: server
      ports:
        - port: 8103
    - to:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: kube-system
      ports:
        - port: 53
          protocol: UDP
        - port: 53
    - to:
        - ipBlock:
            cidr: 192.0.2.10/32
      ports:
        - port: 6443
```

Add a rule for each other service that the server calls, such as an OTLP endpoint or Qdrant.

**The rights on the Lease.** The Role gives the pods `get` and `update` on the Lease `zoe` only. Kubernetes cannot limit `create` to a name, so a pod can also create a Lease with another name in the namespace, when none has this name. It cannot read, change or delete one. When another program elects a leader with a Lease, put the pair in a namespace of its own.
