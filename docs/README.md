# ZOE

ZOE, the Zope Object Engine, is a ZODB storage written in Rust. It takes the place of FileStorage and of the ZEO server under a Zope or Plone site, and the application does not change. Plone 6.1 and later run on it in two modes:

- **in-process**: one Zope instance opens the store with the `<zoe>` section of `zope.conf`, as it opens a `Data.fs` with `<filestorage>`;
- **server**: `zoe serve` serves the store to the ZEO clients of several instances. It speaks the ZEO 6 protocol, so a stock `ZEO.ClientStorage` connects.

Both modes use one format of the store. A store changes its mode without a conversion, and `zoe convert` copies a `Data.fs` into a store and back.

ZOE works against `ConflictError`. A commit locks each object that it writes, not the whole store, and the store merges more kinds of concurrent changes at the vote. With `zoe.plone`, a Plone site gives the store a merge policy for its content types.

## What works today

- **In-process**: `zoe.Storage` in the `zoedb` wheel, with the `<zoe>` section of `zope.conf` and the `zoe://` URI.
- **Server**: `zoe serve`, with named stores, TLS, quotas, a scheduled scrub, a maintenance mode, and an admin port with health, metrics and a feed of the commits.
- **Clients**: the stock ZEO client, and `zoe.zeo.ClientStorage`, a client in Rust with the ZOE extensions.
- **Plone**: `zoe.plone`, with the ids of `portal_uidgenerator` from the store, a merge policy, an append-only workflow history, a text index and a vector search. Its opt-in backends move work of Plone into the store: the locks of edit forms, queued indexing, the registry, the catalog searches, the security of a folder, the scales of images and the versions.
- **Tools**: `zoe` converts a `Data.fs` to a store and back, checks, scrubs, packs, backs up, restores, migrates and exports a store. It also encrypts a store at rest and makes a fork of it.
- **AI agents**: `zoe mcp` and `zoe serve --mcp-listen` give an agent read-only tools on a store and on the content of its sites.
- **Loupe**: a desktop window that inspects a store folder or a running server: its objects, their history and its space. In expert mode, it edits the objects.
- **Deployment**: a systemd unit, a supervisor program, Kubernetes manifests for one server, and a Grafana dashboard.

No release exists yet: you build ZOE from the source (see [Install](guide/install.md)). [Known issues](guide/known-issues.md) lists the limits and the parts that are not built.

## Where to start

- **The user guide** tells how to install, run and operate ZOE. Start with [Install](guide/install.md), then [Run in-process](guide/in-process.md) or [Run a server](guide/server.md). To move an existing site, read [Convert](guide/convert.md).
- **The reference** lists every setting: [the zoe command](reference/cli.md), [the sections of zope.conf](reference/zope-conf.md), [the configuration file](reference/config-file.md), [the environment variables](reference/environment.md), [the metrics](reference/metrics.md) and more, from the [settings reference](reference/README.md).
- **The design** tells how ZOE works and why: the [technical specification](spec/technical-specification.md), the [architecture decision records](adr/README.md), and the [working methods and roadmap](spec/working-methods.md). The [glossary](glossary.md) gives the vocabulary.

The source is at [github.com/adeweb-be/ZOE](https://github.com/adeweb-be/ZOE), under the Apache-2.0 licence.
