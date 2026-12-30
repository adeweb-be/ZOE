# ZOE benchmark results

This repository holds the published benchmark results of [ZOE](https://github.com/adeweb-be/ZOE), the Zope Object Engine. The results are numbers from a synthetic corpus, never data. The dashboard is the GitHub Pages site of this repository: <https://adeweb-be.github.io/zoe-bench-results/>.

Do not edit the page or this README here. Their source is [`bench/dashboard/`](https://github.com/adeweb-be/ZOE/tree/main/bench/dashboard) in the ZOE repository, and `just bench publish` copies the files that git tracks there into a checkout of this repository.

## Layout

One layout holds every family of results (ADR 0054 of the ZOE repository):

```text
index.json
index.html, data.js, README.md          the page: the tracked files of bench/dashboard/
results/shootout/<machine>/<python>/<storage>/<started>-<commit>.json
results/native/<machine>/<python>/<started>-<commit>.json
results/client/<machine>/<python>/<started>-<commit>.json
results/plone/<machine>/<python>/<fixture>/<started>-<commit>.json
results/catalog/<machine>/<fixture>/<started>-<commit>.json
results/vectors/<machine>/<fixture>/<started>-<commit>.json
results/versus/<machine>/<python>/<rival>/<started>-<commit>.json
```

| Family | What it measures | Command | Schema |
| --- | --- | --- | --- |
| `shootout` | zodbshootout against each storage (B1) | `just bench` | [`results.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/results.schema.json) |
| `native` | the native gate: `zoe serve` through the native client against ZEO 6 | `just bench native` | [`native.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/native.schema.json) |
| `versus` | ZOE against one rival, `FileStorage` or RelStorage on PostgreSQL, with the method of the native gate | `just bench versus` | [`versus.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/versus.schema.json) |
| `client` | the client benchmark: `ZEO.ClientStorage` against the native client (B7) | `just bench client` | [`client.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/client.schema.json) |
| `plone` | the Plone end-to-end benchmark, one summary per campaign and fixture (B5) | `just bench plone report --json` | [`plone.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/plone.schema.json) |
| `catalog` | the catalog mirror and the text index of `zoe serve` on a catalog fixture, through the protocol (`zoe-bench catalog`) | `just bench catalog` | [`catalog.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/catalog.schema.json) |
| `vectors` | the vectors of `zoe serve`: one scenario per document, `agree`, `quality`, `lag` or `asof` | `just bench vectors` | [`vectors.schema.json`](https://github.com/adeweb-be/ZOE/blob/main/bench/schema/vectors.schema.json) |

- `<machine>` is the name of the machine. `<python>` is a short name for the Python build: `cp313`, or `cp314t` for a free-threaded 3.14. For `plone` it is the Python of the Plone instances.
- `<started>` is the UTC start of the run, `YYYYMMDDTHHMMSSZ`. `<commit>` is the first 12 characters of the ZOE commit. `<fixture>` is the name of the fixture of the campaign, such as `small-ba01ff255313`, or of the catalog fixture of the run, such as `catalog-1m-0c51e2a4f7d9`.
- A `catalog` path has no `<python>` part: no Python runs on the measured path of `zoe-bench catalog`. Nor has a `vectors` path: its numbers are of `zoe serve`, and the Zope instances of `quality`, `lag` and `asof` run the Python of the zoeclient scenario.
- `<fixture>` of a `vectors` document is the fixture of its run: the stand-in set, such as `standin-onnx`, or the copy of the B5 fixture `<name>` with the vectors, `<name>-vectors-onnx`.
- A result in the layout of version 1, `results/<machine>/<python>/<storage>/<started>-<commit>.json`, is a `shootout` document. It keeps its path.

## `index.json`

`index.json` of version 2 lists every document, oldest first (by `started`, then by `path`). Each entry holds:

| Key | Holds |
| --- | --- |
| `family` | `shootout`, `native`, `client`, `plone`, `catalog`, `vectors` or `versus` |
| `path` | the path of the document under the root of this repository |
| `machine` | the name of the machine |
| `python` | the short name of the Python build; null for `catalog` and `vectors` |
| `stacks` | what the document compares: the storage (`shootout`), the storages of its cells (`native`), the rival and the storage of ZOE (`versus`), the clients of its rows (`client`), its stacks (`plone`), `zoe` (`catalog` and `vectors`) |
| `fixture` | the name of the fixture for `plone`, `catalog` and `vectors`, else null |
| `scenarios` | its scenarios, or the workloads of the client benchmark |
| `started` | the start of the run, ISO 8601 in UTC |
| `commit` | the ZOE commit of the run |

`just bench index CHECKOUT` writes the index again from each `*.json` file under `results/`. An index of version 1 has no family: its documents are `shootout`.

## Publish

In the ZOE repository, inside `devenv shell`:

```sh
just bench showcase --plan                                  # the set and its estimate; runs nothing
just bench showcase                                         # B5, the native gate, the client benchmark
just bench publish target/bench/showcase/<started> CHECKOUT
just bench publish target/bench/results/results/<machine>/<python>/<storage> CHECKOUT
just bench versus                                           # writes target/bench/versus/<started>-<rival>.json
just bench publish target/bench/versus CHECKOUT
just bench catalog                                          # writes target/bench/catalog/<started>.json
just bench publish target/bench/catalog/<started>.json CHECKOUT
just bench vectors                                          # writes target/bench/vectors/results/<started>-<scenario>.json
just bench publish target/bench/vectors/results CHECKOUT
```

`just bench publish [--main REF] SRC... CHECKOUT` checks each document first. It takes a document only when it is valid against the schema of its family, is not a quick run, has its commit on `origin/main` (or on REF), comes from a tree with no change beside its commit, for B5 has every run verified, for `catalog` is a full run: the preset `catalog-1m` with the scenarios `intersect`, `text`, `mix` and `cold`, and for `vectors` is a run on a public fixture and labelled set: not the preset `custom`, and no `quality` on a labelled set that the run took by path. When it refuses one, it names the document and the reason, and changes nothing. Else it copies the documents into the layout, copies the files that git tracks in `bench/dashboard/`, and writes `index.json` of version 2, last. It warns when a file of the page differs from the commit, because it copies the file of the working tree. When a write fails after the checks, it names the files that it wrote and exits with 3. It never commits and never pushes. Review the change of the checkout, then commit it. A push to this repository needs the approval of the maintainer. GitHub Pages serves the dashboard from `main`.

## The dashboard

`index.html` is one static page with no build step. `data.js` reads `index.json`, then each document that it lists, and gives the page its data. The page loads Chart.js from cdnjs at a pinned version, and nothing else from outside this repository.

- A selector of the machine and of the Python build applies to every section. The catalog and retrieval sections take only the machine.
- For each family of tables, the page shows the latest document (for B5, the latest of each fixture for the storages behind a server and for those in the process of Zope; for the catalog, the latest of each fixture; for the retrieval benchmark, the latest of each fixture and scenario), and a selector gives the earlier ones. zodbshootout shows every run.
- **Plone end-to-end (B5).** Each stack with what it turns on: the server, the client, the backends of `zoe.plone`, the switches and the merge policy. One table per scenario, with one group of rows per step and one row per stack: the ok operations per second, p50, p95 and p99, the `ConflictError`s per 1,000 operations, the first-attempt successes, the exhausted retries, the CPU per operation of Zope and of the server, the store KB written per operation, the objects loaded and stored per second, and the verdict of the verification. Below each number of a stack other than the baseline: its ratio, the number of the stack divided by the number of the baseline in the same step. The baseline of a document is `zeo`, or `filestorage` when the document does not hold `zeo`. For `edit` and `create-spread`, a chart of the users against the operations per second and against the `ConflictError`s per 1,000 operations.
- **Limits of these results.** What the B5 numbers do not show. The text is part of the page and names the ZOE commits that it is about.
- **Native gate.** Each cell and scenario with its ratio `t(zeo) / t(zoe-native)` (above 1, zoe-native is faster), its interval and its verdict, as the document holds them. A dash marks a result that the document does not hold.
- **FileStorage and RelStorage.** One table for each rival, with the columns of the native gate. The latest document of each rival.
- **Client benchmark.** Each row of the document.
- **Catalog.** Each scenario of the run with its numbers, and one table for each set of cells: the connections, the queries, the answered queries, p50, p99 and the longest latency of the answered queries, the answered queries per second, and the replies `f` (refusals) and `e` (errors) by reason. Below each scenario, the memory of `zoe serve` and the gauges of the mirror after it.
- **Retrieval.** For each fixture and scenario of `just bench vectors`, the numbers of the latest document: for `agree`, the measures of each prefilter; for `quality`, the nDCG at 10, the recall at 100 and the errors of each mode, the difference of `hybrid` and `bm25` with its interval and its verdict, the counts and the hit rate of the answer cache, and the nearest questions; for `lag` and `asof`, their numbers and their B5 load.
- **zodbshootout.** For each cell and metric, one chart per scenario over every run, with one line per storage. A point links to its ZOE commit.
- **The method** of each document: the machine, Python, the software, the commit, for B5 the fixture with its object counts, the settings and the scenarios, for the catalog the fixture with its counts, the settings, `zoe serve` and the scrapes of its metrics, and for the retrieval benchmark the fixture and the provider.

The page computes no number that a document does not hold, except the ratio of a number of a B5 step to the number of the baseline in the same step. It rounds the numbers to three significant digits and scales their units (seconds to milliseconds, shares to percent).

## License

Apache-2.0. See [LICENSE](LICENSE).
