# The Helm chart

The chart in [`deploy/helm/`](https://github.com/adeweb-be/ZOE/tree/main/deploy/helm) gives the objects of [Deploy on Kubernetes](deploy-kubernetes.md): one server by default, or a pair of servers. It adds nothing to the manifests, so that page also explains how the servers run. The chart needs Helm 3.17 or later. It is not published: install it from a checkout of the repository.

## Install

Put your values in a file, for example `values.yaml`:

```yaml
tier: 2
image: registry.example/zoe:1.0.0
storage:
  className: fast-ssd
  size: 100Gi
```

```sh
helm install zoe deploy/helm -n NAMESPACE -f values.yaml
```

The objects have the name of the release. With `zoe`, the commands and the addresses of [Deploy on Kubernetes](deploy-kubernetes.md) hold as they are. Another name takes the place of `zoe` in the names of the objects and of the pods, so a pair `blue` has the servers `blue-0.blue:8100` and `blue-1.blue:8100`, and the Lease `blue`.

## The values

| Value | Default | Holds |
| --- | --- | --- |
| `tier` | `1` | `1` for one server, `2` for a pair |
| `image` | `ghcr.io/adeweb-be/zoe:latest` | the image that you [pushed to your registry](install.md#push-the-image-to-your-registry), with the tag of a release |
| `storage.className` | `ssd` | the storage class of the volume of each server |
| `storage.size` | `20Gi` | the size of the volume. Kubernetes refuses a change of the class and the size after the install |
| `resources` | 1 CPU, 1 GiB, and a limit of 2 GiB | the resources of each server (see [The memory of the server](deploy-host.md#the-memory-of-the-server)) |
| `tls.secretName` | none: no TLS | a Secret with the keys `tls.crt`, `tls.key` and `ca.crt` |
| `shutdownTimeout` | `30` | `shutdown-timeout` in seconds. The grace period of the pod is 15 seconds longer |
| `config` | JSON logs | more options of `zoe serve`, as text of its [configuration file](../reference/config-file.md) |
| `prometheus.serviceMonitor` | `true` | set `false` on a cluster without the Prometheus Operator. Else the install fails there |
| `prometheus.serviceMonitorLabels` | none | the labels that the `serviceMonitorSelector` of your Prometheus selects |
| `prometheus.namespace`, `prometheus.podLabels` | `monitoring`, `app.kubernetes.io/name: prometheus` | the pods that the NetworkPolicy lets reach the admin port |

Helm refuses a value with another name, and a `config` that is not valid TOML. The chart writes `admin-listen`, `shutdown-timeout`, the options of the pair and those of TLS itself, so `config` cannot set them again:

```yaml
config: |
  log-format = "json"
  catalog-memory = "2GB"
```

Your text replaces the default text, so keep `log-format`. The two servers of a pair get the same text.

**TLS.** With `tls.secretName`, the ZEO port and the replication port speak TLS, and each client shows a certificate that `ca.crt` signed (see [TLS](clients.md#tls)). [Who reaches the ports of the pair](deploy-kubernetes.md#who-reaches-the-ports-of-the-pair) gives the names that the certificate of a pair needs.

**Another port.** For an MCP listener, or for a backup job that reads the replication port, add a NetworkPolicy of your own that selects the pods of the server. Kubernetes adds up the policies. To change another field, use the plain manifests.

## Update

For a pair, check first that both servers are ready. [Update the pair](deploy-kubernetes.md#update-the-pair) tells why:

```sh
kubectl rollout status statefulset/zoe -n NAMESPACE --timeout=10s
helm upgrade zoe deploy/helm -n NAMESPACE -f values.yaml
```

A change of `config` alone replaces no pod: run `kubectl rollout restart statefulset/zoe -n NAMESPACE` after it.

`helm uninstall` leaves the volumes, and the Lease of a pair. Keep the Lease as long as the volumes (see [Who leads](deploy-kubernetes.md#who-leads)).

## From Tier 1 to Tier 2

Follow [the steps for the manifests](deploy-kubernetes.md#from-tier-1-to-tier-2), with these changes:

- Step 2 is `tier: 2` in your values.
- Step 4 is `helm upgrade`, with these values. The chart starts both servers at once. The empty one waits for the one that holds the store, then copies it while the site works.
- Leave out step 6.
