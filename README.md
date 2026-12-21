# ZOE

ZOE, the Zope Object Engine, is a ZODB storage written in Rust. Plone 6.1 and later use it unchanged: in-process for one Zope instance (`<zoe>` in `zope.conf`), or behind `zoe serve`, a server that speaks the ZEO 6 protocol, for several instances.

No release exists yet: you build ZOE from the source (see [Install](docs/guide/install.md)).

What works today:

- **In-process**: `zoe.Storage` in the `zoedb` wheel, with the `<zoe>` section of `zope.conf` and the `zoe://` URI.
- **Server**: `zoe serve`, for stock ZEO clients and for `zoe.zeo.ClientStorage`, a client in Rust with the ZOE extensions.
- **Plone**: `zoe.plone`, with a merge policy, a text index, a vector search, and opt-in backends that move work of Plone into the store.
- **Tools**: `zoe` converts a `Data.fs` to a store and back, checks, packs, backs up, restores, encrypts and forks a store. `zoe mcp` gives an AI agent read-only tools.
- **Loupe**: a desktop window that inspects a store folder or a running server, and in expert mode edits its objects.

[Known issues](docs/guide/known-issues.md) lists the limits and the parts that are not built.

- [Documentation](https://adeweb-be.github.io/ZOE/): the user guide, the settings reference, the technical specification and the architecture decision records.
- [CONTEXT.md](CONTEXT.md): the glossary.
- [CLAUDE.md](CLAUDE.md): how to build and test, for humans and agents.

## Build and test

```console
$ devenv shell
$ just check
$ just test
$ just docs
```

`just` lists every recipe.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
