# Forks

A fork is a new store that reads another store, its base, as of one transaction, the fork tid. The fork writes only in its own folder: a commit on the fork lands there, and the base does not change. A fork copies no record of its base, so it takes the same short time on a small store and on a large one. To discard a fork, delete its folder.

Use a fork to try a change on real data: an upgrade, a migration script or a large edit. It does the work of ZODB's `DemoStorage`, but its folder stays on disk, so you can close it and open it again. A fork never merges back into its base. To keep a change, make it again on the base.

## Make a fork of a closed store

`zoe fork` opens the base for reads only, writes the new folder of the fork and prints the fork tid. No writer may hold the base: stop the Zope instance or the server of the base first.

```sh
zoe fork var/zoe var/sandbox
```

```text
0x040c7f8a35ed8685
```

By default, the fork reads the base as of its last transaction. `--at TID` reads it as of an older transaction: the fork tid is the newest tid of the base at or before TID. Give the tid in ZODB form, as `zoe fork` prints it.

```sh
zoe fork var/zoe var/before-the-upgrade --at 0x040c7f8a35ed8685
```

The folder of the fork must be missing or empty. It must also be outside the folder and the blob directory of the base: a store removes the files that it finds in its `staging` folder. `zoe fork` refuses a folder in the base, and in a base of the base, with exit code 1. `zoe.fork` and `Storage.fork` raise `StorageError`. When the blobs of the base are not in `blobs` in the folder of the base, give their directory with `--base-blob-dir`. The fork records it.

The same call in Python returns the fork tid as 8 bytes:

```python
import zoe

tid = zoe.fork("var/zoe", "var/sandbox")
```

## Make a fork of an open storage

`Storage.fork` makes a fork of an open `zoe.Storage` at its last transaction and returns the storage of the fork. The base stays open and can go on with its commits: the fork does not see them.

```python
import zoe
from ZODB import DB

base = zoe.Storage("var/zoe")
sandbox = base.fork("var/sandbox")
db = DB(sandbox)
```

While the fork is open, a pack of the base stops at the fork tid. A pack of the base that already runs when you make the fork can still pass the fork tid: the fork then refuses its next open. Make the fork when no pack of the base runs. A test that throws the fork away can give `durable=False`: the fork then syncs no file, and a crash can leave its folder in any state.

## Open a fork

A fork folder opens as any store folder: `zoe.Storage(path)`, read-only too, the `path` of a `<zoe>` section, a `zoe://` URI, and `zoe serve --path`. No setting is new: the fork finds its base from its own folder.

Each open of the fork opens the base for reads only, with a shared lock. So many forks read one base at the same time, and no writer can open the base while a fork is open. A Zope instance or a server of the base must stop while you use a fork of it, or the fork must read a copy of the base.

The fork records the absolute path of its base. When you move the base, the fork does not open until the base is back at that path.

## What a fork reads and writes

- A load, the history of an object, the undo log, the iterator and the blobs read the fork first, then the base as of the fork tid. A commit of the base after the fork tid never shows through the fork.
- A commit on the fork writes into the folder of the fork. Its tid comes after the fork tid.
- A deletion on the fork hides the object of the base.
- An undo on the fork can undo a transaction of the base. It writes into the fork. A blob of the base becomes a copy in the fork.
- A sequence of the fork never gives a value that the base gave before the fork opened.
- A KV namespace reads from the base until the first commit of the fork that writes it. That commit copies the namespace into the fork.
- A derivation, such as a scale of `zoe.plone`, reads from the base when the fork has no value under its key. A put, a delete and a drop write into the fork, so a delete or a drop on the fork does not hide a value of the base. The vectors of a text follow the same rules. The fork reads both as the base has them now: when the base writes or removes a derivation or a vector of old data after the fork tid, the fork sees that change.
- A catalog query and a text query on the fork give the answers of the base at the fork tid, then follow the commits of the fork. The fork reads the text index of its base, read-only, when that index holds the texts up to the fork tid or before it: a fork of a store that a server closed cleanly answers its first text query with no rebuild. The first commit of the fork that writes a text starts the build of an index of its own in its folder, and its queries read the index of the base until that index is ready; until then each text query also reads the texts that the fork wrote, and gets slower as they grow. The base commits its text index every half second: a fork made less than half a second after a text commit on its base starts that build at its first commit of any kind. A fork whose base has no such index builds its own when it opens. For a large catalog this takes the time of a rebuild.

## Pack a fork

A pack of a fork packs only what the fork wrote: `db.pack()` on a fork, and `zoe pack --path` on the folder of a fork. It never removes a record of the base. An object of the base keeps the newest revision that the fork wrote, also when nothing reaches it any more. A pack at a time before the fork tid removes nothing. `zoe pack --dry-run` reports what the pack of the fork removes.

## Tools on a fork

- `zoe verify --path FORK` checks the fork through its base and reports its fork tid. It does not check the base: run it on the base for that.
- `zoe scrub --path FORK` checks the bytes that the fork wrote. It does not read the base.
- `zoe backup` refuses a fork, because a dump of the fork alone does not restore. To keep a fork whole, write it to a `Data.fs` with `zoe convert --to-data-fs FILE --path FORK`: the file holds the history of the base up to the fork tid and the history of the fork.
- `zoe migrate FORK` moves a fork of an older format after its base, and changes nothing in a fork of the current format. When the base has an older format, it stops and names the base. Migrate the base first: `zoe migrate` never writes the base of a fork.
- Loupe opens the folder of a fork as it opens a store. The window names the base and the fork tid.

## Rehearse an upgrade

`just plone zoe rehearsal BASE` rehearses the upgrade of the Plone sites of the store BASE on a fork of it, and reports numbers only. It runs in a checkout of the repository, in `devenv shell`, with the instance of the Plone scenario `zoe` (`plone/README.md`). BASE is a ZOE store folder that no process holds. The recipe never writes it:

1. It records the SHA-256 hash of every file of BASE.
2. It makes a fork of BASE in `target/plone/zoe/var/rehearsal/fork`.
3. In each Plone site of the fork, it runs `portal_migration.upgrade()` as the admin user of the instance, and commits.
4. It starts the instance on the fork and reads each site over HTTP.
5. It runs `zoe verify` on the fork.
6. It records the hashes of BASE again and deletes the fork.

The last line of stdout is a JSON report:

```json
{"stand_in": false, "sites": 1, "sites_read": 1, "sites_current": 1, "sites_failed": 0, "upgrade_steps": 82, "transactions": 1, "records": 477, "verify": {"ran": true, "checksums": 0, "blobs": 0, "references": 0, "pickles": 0, "unknown_classes": 0, "log": 0, "count": 0, "findings": 0}, "fork_removed": true, "base_unchanged": true}
```

| Key | Gives |
| --- | --- |
| `sites` | the Plone sites of the store |
| `sites_read` | the sites whose page and management page answered over HTTP |
| `sites_current` | the sites at the profile version of the installed Plone after the upgrade |
| `sites_failed` | the sites whose upgrade raised an error; their changes are not kept |
| `upgrade_steps` | the upgrade steps that ran and committed |
| `transactions`, `records` | what the upgrades wrote on the fork |
| `verify` | the findings of `zoe verify` on the fork, by kind, and their sum `findings` |
| `base_unchanged` | true when every file of BASE has the hash that it had before the fork |

The command exits with 1 when the store holds no Plone site, when a site failed, did not reach the version or did not answer, when `zoe verify` found something, or when a file of BASE changed. Then `target/plone/zoe/var/rehearsal/upgrade.log` holds the output of each upgrade.

When the blobs of BASE are not in `blobs` in its folder, give their directory in `ZOE_BASE_BLOB_DIR`: the fork records it, and the recipe hashes its files too. For an encrypted BASE, give its key as for any `zoe` command, through `ZOE_ENCRYPTION_KEY_FILE` or `ZOE_ENCRYPTION_KEY_COMMAND`. A site that runs on `FileStorage` converts its copy first, with `zoe convert --from-data-fs`.

Without BASE, `just plone zoe rehearsal` runs on the synthetic stand-in: a copy of the store of the fixture `small` of the Plone benchmark, with the recorded version of the profile of Plone lowered, so that the upgrade steps of the installed plone.app.upgrade run again. The repository gates the rehearsal on this run.

### The rehearsal of an adopting site

A production store never leaves its site, and neither does a report that names its content. An adopting site runs the rehearsal on its private runner:

1. Make a copy of the production store while no writer holds it, or restore a backup with `zoe restore`. The rehearsal never writes the copy, so one copy serves many rehearsals.
2. Run `just plone zoe rehearsal COPY` in a checkout of the repository on the runner.
3. Post the last line of stdout, the report, and nothing else.

The other lines of the run, `target/plone/zoe/var/rehearsal/sites` and `target/plone/zoe/var/rehearsal/upgrade.log` can name the content of the sites. They stay on the runner. Only the user of the run can read the two files, and the next run removes them.

The instance has the eggs of the scenario `zoe` only: the Plone release that `plone/versions.cfg` pins, and `zoedb`. An object of a class that comes from an add-on of the site loads as a broken object. The upgrade can then fail where the production upgrade, with the add-on, passes.

## When a fork does not open

Each refusal raises `StorageError` in Python and exits with 1 from `zoe`. The text of a refusal of the base names the base, and most of them name the fork too.

| The text says | Cause | What to do |
| --- | --- | --- |
| `the base ... is missing` | No store is at the path of the base. | Put the base back at its path. |
| `the base ... was not closed cleanly` | A writer of the base stopped without a clean close. | Open the base once with a writer, then close it. |
| `the base ... was packed at ..., after the fork tid` | A pack of the base removed revisions that the fork reads. | Revert that pack while its [retention window](pack.md#the-retention-window) is open. Else the fork is lost: make a new fork. |
| `... is not the base of the fork` | The store at the path of the base does not hold the transaction of the fork tid. | Put the right base at the path. |
| `the base wrote the durable namespace ...` | The base wrote a namespace after the fork tid, and the fork has no copy of it. | Make a new fork. |
| ``the base ...: ZOE format ...: run `zoe migrate STORE` ...`` | The base has an older format. | Migrate the base with `zoe migrate`, then the fork. |
| `the store or its blob directory is locked by another open store` | A writer holds the base. | Stop the writer. |

## What a fork cannot do yet

- Do not pack the base after the fork tid while you need the fork: the fork then refuses to open. This holds also for a pack that already runs when `Storage.fork` makes the fork.
- The first commit of a fork that writes a KV namespace copies that namespace of the base. When the base wrote a durable namespace after the fork tid, that commit fails, and the other commits of the fork go on. When a row of the base namespace does not read, or the base writes a durable namespace during the copy, the commit fails and the storage of the fork stops all commits until you open it again. No commit that succeeded is lost.
- `zoe serve` does not make a fork. Make it with `zoe fork`, then serve its folder.
