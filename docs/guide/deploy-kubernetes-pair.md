# Deploy a pair on Kubernetes

> **Not built yet.** `zoe serve` does not have the options `peer`, `replication-listen` and `election` yet, so it refuses the configuration files of these manifests. Do not apply them to a site. This page describes the deployment that ADR 0075 decides. To run one server today, see [Deploy on Kubernetes](deploy-kubernetes.md).

Tier 2 is a pair of `zoe serve`: a leader, which takes the clients, and a standby, which holds a second copy of the stores and confirms each commit. When the leader dies, the standby takes its place. The manifests are in [`deploy/tier2/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/tier2) of the repository. `just deploy check` tests them.

## The objects

| File | Object |
| --- | --- |
| `configmap.yaml` | the ConfigMap `zoe`, with a configuration file for each pod: `zoe-0.toml` and `zoe-1.toml` |
| `statefulset.yaml` | the StatefulSet `zoe` of two pods on two nodes, each with its own volume `data` |
| `services.yaml` | the headless Service `zoe`, whose DNS gives the address of both pods, and the headless Service `zoe-admin` on the admin port |
| `rbac.yaml` | the ServiceAccount `zoe`, and the Role `zoe` with its rights on the Lease `zoe` |
| `servicemonitor.yaml` | the ServiceMonitor `zoe`, which scrapes `/metrics` of both servers |
| `poddisruptionbudget.yaml` | the PodDisruptionBudget `zoe`, with `maxUnavailable: 1` |
| `networkpolicy.yaml` | the NetworkPolicy `zoe`, which opens the ZEO port to every client, the replication port to the pair, and the admin port only to Prometheus and to the pods that you label |

The two configuration files differ in the key `peer` only: each one names the other server. The roles change at a failover, so change each other setting in both files.

Set the image, the storage class, the sizes and the source of Prometheus as for [one server](deploy-kubernetes.md#before-you-apply-them). The standby keeps the catalog mirrors and the indexes too, so both pods need the memory of the leader. The pair needs two nodes: a rule of the StatefulSet keeps the pods apart, so on one node the second pod waits.

## The clients

Give both servers to each client:

```xml
<zeoclient>
  server zoe-0.zoe:8100
  server zoe-1.zoe:8100
  storage 1
</zeoclient>
```

The standby keeps its ZEO port closed. So a client that tries it goes on to the leader, and after a failover each client finds the new leader by itself. No Service changes its target.

## Who leads

One Lease of the namespace, with the name of the StatefulSet, holds the leader, its term and the standby that is in sync:

```sh
kubectl get lease zoe -n NAMESPACE -o yaml
```

| Field of the Lease | Holds |
| --- | --- |
| `spec.holderIdentity` | the pod that leads |
| `metadata.annotations["zoe.dev/term"]` | the term: the number of the leadership, which goes up at each promotion |
| `metadata.annotations["zoe.dev/in-sync"]` | the standby that holds each commit that a client saw. Only this pod can take the place of the leader. Without this annotation, the leader runs alone |
| `spec.renewTime` | the time of the last renewal, on the clock of the leader. People read it. The servers only look if it changes, so their clocks can differ |

- The first server that writes the Lease leads.
- The leader renews the Lease every 2 seconds. A standby takes it when the Lease did not change for 5 seconds, and only when the Lease says that it is in sync and it lost its leader too.
- When the standby does not confirm for 5 seconds (`replication-timeout`), the leader writes in the Lease that no standby is in sync, then goes on alone. While it runs alone, nobody can take its place: a failure of the leader stops the site until it comes back.
- A leader that has neither its standby nor the Lease closes its clients, because the standby can lead now.
- A leader that was paused, and wakes after a promotion, acknowledges nothing: its standby does not confirm, and its write of the Lease fails.

**Do not delete or change the Lease** while the pair has stores. It tells a server that comes back that the other one took its place. A leader writes a deleted Lease again only when its standby confirms or when it runs alone.

**When the API server is away**, the pair goes on, and a leader that runs alone goes on too. But no standby takes the place of the leader during this time, and a server that starts waits for the API server before it leads.

## The rights of the pods

The Role gives the pods `get` and `update` on the Lease `zoe` only. Kubernetes cannot limit the right `create` to a name, so a pod can also create a Lease with another name in the namespace, when none has this name. It cannot read, change or delete one. When another program elects a leader with a Lease in the same namespace, put the pair in a namespace of its own.

The replication port, 8103, gives the whole content of the stores. The NetworkPolicy lets only the two servers reach it. It needs a network plugin that enforces NetworkPolicy (see [Who reaches the ports](deploy-kubernetes.md#who-reaches-the-ports)).

## From one server to a pair

The pod `zoe-0` of the pair takes the volume of the pod `zoe-0` of Tier 1. The second server starts empty, and must not be the first one that writes the Lease. So start `zoe-0` alone:

1. Stop the clients, or accept that they wait. Delete the StatefulSet `zoe` and the Service `zoe` of Tier 1: Kubernetes does not change their fields in place. The volume claim `data-zoe-0` stays.
2. Copy your settings of Tier 1 to both configuration files. Set `replicas: 1` in `statefulset.yaml`, and apply the directory `deploy/tier2/`.
3. Wait until the Lease names `zoe-0` in `spec.holderIdentity`.
4. Set `replicas: 2` and apply the file again. The second server copies the stores, then the Lease names it as in sync.

A new pair without a store needs no such order: one of the two servers leads.

## Updates, drains and lost nodes

- An update of the StatefulSet replaces one pod, waits until it is ready, then replaces the other one. A standby is ready when it caught up with its leader.
- The PodDisruptionBudget lets a node drain evict one server at a time, and only while the other one is ready.
- When a node is lost, Kubernetes does not start its pod on another node by itself. The other server leads alone. Delete the pod by hand, or mark the node as out of service, once the node is really off.
- Never scale the StatefulSet above 2: a leader has one standby.
