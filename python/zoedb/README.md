# zoedb

ZOE, the Zope Object Engine: a ZODB storage written in Rust, for Plone 6.1
and later. The import name is `zoe`. The `plone` extra adds `zoe.plone`,
and `msgpack` for a ZEO client of `zoe serve`.

No release exists yet: you build the wheel from the source (see
[Install](https://adeweb-be.github.io/ZOE/guide/install.html)).

What works today:

- **In-process**: `zoe.Storage`, with the `<zoe>` section of `zope.conf`
  and the `zoe://` URI.
- **Client**: `zoe.zeo.ClientStorage`, a client of `zoe serve` in Rust with
  the ZOE extensions. It takes the place of `ZEO.ClientStorage`.
- **Plone**: `zoe.plone`, with a merge policy, a text index, a vector
  search, and opt-in backends that move work of Plone into the store.
- **Tools**: the console script `zoe` converts a `Data.fs` to a store and
  back, checks, packs, backs up, restores, encrypts and forks a store.
  `zoe serve`, `zoe mcp`, `zoe feed`, `zoe admin` and `zoe export` need the
  `zoe` binary.

[Known issues](https://adeweb-be.github.io/ZOE/guide/known-issues.html)
lists the limits and the parts that are not built. The
[documentation](https://adeweb-be.github.io/ZOE/) holds the user guide and
the settings reference.
