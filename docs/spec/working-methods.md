# ZOE — working methods and roadmap

@Antoine Duchêne

How ZOE gets built: one human, a team of AI agents, cards gated by tests, worked in interactive sessions. The technical design lives in Doc.

## Way of working

ZOE is built by AI agents with one human as product owner and architect. The human owns the technical specification and takes the big design decisions: a change to the on-disk format, the wire protocol or a public Python API, and a new ADR. The agents build and merge the rest. Nothing is a task until a test decides it.

- A card is a GitHub issue: one mechanism, one pull request (see "Cards" below).
- A builder works on the branch `card/<id>` in its own git worktree and opens the pull request. The pull request merges by squash when CI is green. Trunk-based: short-lived branches, no force pushes.
- The red zones need care: the on-disk format, pack, and the process files (`.github/` and `loops/`). `CODEOWNERS` lists them (ADR 0018). A change to them merges on green CI unless it carries a design decision; the process files stay human-only.
- CI runs `check`, `test` and `docs` on each pull request. The conformance and Plone suites, the crash loop, the benchmarks and `just tsan` run when the human asks, as a rule at the end of a phase.
- The root `CLAUDE.md` gives the recipes, the hard constraints and the stop-and-ask rules. Each crate has a `CLAUDE.md` with its invariants in plain sentences. `docs/adr/` holds one record per decision. `CONTEXT.md` is the glossary.

**Tooling**

Two loops. The inner loop, on a laptop or in an agent session, is `devenv shell` plus `just`, running `cargo`, `uv`, `pytest` and `buildout` natively. CI is Dagger, triggered by GitHub Actions. They meet in one recipe, `just ci`, which runs the Dagger pipeline locally to reproduce a CI result before pushing.

| Tool | Role | Rule |
| --- | --- | --- |
| devenv | `devenv.nix` at the root pins the Rust toolchain, CPython 3.12, 3.13, 3.14 and 3.14t, Node for Loupe and every CLI below; `devenv shell` gives a laptop, a runner and an agent session the same environment | a tool that is not in `devenv.nix` does not exist for the project; the file changes through cards, reviewed like code |
| just | the `justfile` is the single entry point: `just check` (fmt, clippy, lints), `just test`, `just test-python` (the whole Python suite on the four interpreters), `just conformance`, `just plone` (builds the Plone instances), `just crash` (the process kill loop, then the kill loop under the simulator), `just deploy` (the checks of the deployment files, and a pair on a `kind` cluster), `just bench`, `just loupe`, `just ci`, `just release`; recipes wrap `cargo`, `uv`, `pytest`, `buildout` and `dagger` | `CLAUDE.md` files name recipes, never raw commands; a command an agent needs and cannot find becomes a recipe in the same PR |
| uv | packaging for what the project ships, under `python/`: a uv workspace holding `zoedb` and `zoe.plone`, a committed `uv.lock`, `uv python install 3.14t` for the free-threaded interpreter, the wheel built with maturin through `uv build` | no pip, no hand-made virtualenvs; a dependency change ships with its lock file in the same commit |
| zc.buildout | the Plone instances the suites and benchmarks run against, under `plone/`: one `buildout.cfg` per scenario (in-process `<zoe>`, `<zeoclient>` against `zoe serve`, `FileStorage` and ZEO as baselines), `versions.cfg` pinned to a Plone release, `zoedb` from the wheel `uv build` just produced, installed into `target/plone/zoedb` and linked as a develop egg so that each build takes the current code, `plone.recipe.zope2instance` writing `zope.conf` and `bin/test`; no mxdev | buildout owns Plone, uv owns the project's own packages, nothing crosses that line; the Plone suites run from `bin/test` (zope.testrunner); the eggs and download caches are Dagger cache volumes |
| pytest | the runner for the project's own Python tests: `zoedb`, `zoe.plone` and the ZODB and ZEO conformance suites (unittest-based, collected unchanged); `pytest-xdist` where the suites allow; each pull request runs the whole suite on 3.13 and 3.14t and a smoke set on 3.12 and 3.14, and `just test-python` runs the whole suite on the four (ADR 0006), Linux x86-64 | new Python tests are plain pytest; a card's Python-side acceptance tests are pytest files named on the card; the Plone suites are the one exception and stay on `bin/test` |
| Dagger | CI as code in `ci/`: a Dagger module written in Python with the functions `check`, `test`, `docs`, `tsan`, `fuzz`, `conformance`, `plone`, `bench`, `crash`, `loupe-e2e`, `zoe-binary`, `server-image` and `release`, each running in containers built from the same `devenv` definition; one cache shared by the runners | CI logic lives here and nowhere else; reviewed like code; `just ci` runs it locally when a CI failure needs reproducing, never for the edit-test loop |
| GitHub Actions | thin workflows, one per event (pull request, push to `main`, release), each a few lines that call the Dagger module; no workflow calls the long suites and the baseline: a person starts them | a workflow holds no logic; one exception: a first step frees the disk of a hosted runner before Dagger runs; a workflow change is a human-only change |
| GitHub | the repository, Issues as cards, the Projects board, pull requests, Releases, Pages for the dashboard, `CODEOWNERS`, branch protection, secret scanning, Dependabot | the board holds the state of every card |

Inner loop: `devenv shell`, then `just <recipe>`, which runs `cargo`, `uv run pytest` or `bin/buildout` natively, incremental, seconds per run (minutes for a fresh Plone instance, cached after). CI: a workflow calls `dagger call <function>`, containerised, reproducible, cached. An agent session lives in the inner loop and runs recipes only; it reaches Dagger through `just ci` and `just release` and nothing else.

## Cards

A card carries everything a builder needs without the conversation that produced it. It holds one whole mechanism: the core, the server, the client, `zoe.plone`, the tests and the change of the specification or of an ADR that the mechanism needs. Cut a mechanism into two cards only when each part ships on its own.

```markdown
# ZOE-142 — group commit: coalesce concurrent tpc_finish into one fsync
Phase 2 · crate zoe-core · red zone: no

Requirement: N5
Goal: 50 concurrent writers on a 10 ms fsync device reach ≥ 1,000 commits/s.
Steps: 1. the batch and its leader; 2. one fsync for each batch, and a failed fsync fails every member; 3. the metrics of the batches
Acceptance tests (do not edit): tests/commit/group_commit.rs
Scope fence: crates/zoe-core/src/commit/**, crates/zoe-core/tests/commit/**
Invariants: locks held by members stay held until the batch is durable; a failed fsync fails every member
Done when: the acceptance test is green in CI
```

Every card cites a requirement id of the specification.

- **Stop and ask.** A builder stops and writes a question on the card, instead of guessing, before a change to the on-disk format, the wire protocol, a public Python API, a trait signature that another crate uses or an acceptance test, and when the only way to make a test green is to weaken it. A change of that kind starts with its ADR.
- **Spikes.** A spike ends in a written finding in `docs/spikes/` and no merged code.
- **Handoffs.** A card that stops unfinished leaves `docs/handoffs/<card>.md`: the state and the next step. The next session starts from that file and the branch.

## Roadmap

Eleven phases, each closed by a measurable gate from the [test plan](testing.md); the in-process storage ships first because it needs no server and already proves the core. There are no durations: the work is done by agents, and a phase starts as soon as the gates it needs are green, so phases 3 to 7 run in parallel once the server gate is passed. Phase 7 has three slices, 7a, 7b and 7c: its gate closes on 7a, and the cards of 7b and 7c close on their own acceptance tests.

&#91;embedded content: roadmap · eleven phases and their gates\]

Each diamond is a gate from the test plan; nothing moves to the next band until its gate is green.

| Phase | Scope | Gate | Needs |
| --- | --- | --- | --- |
| 0 Groundwork | `Py_mod_gil_not_used` and thread-safety audit upstream in `persistent`, `BTrees`, `zodbpickle`; ConflictError ranking from production logs; reference machine and `zodbshootout` baseline for `FileStorage`, ZEO 6 and RelStorage; repository scaffold for agentic work (devenv, justfile, uv workspace, buildout for the Plone instances, Dagger pipeline, Actions workflows, CLAUDE.md files, ADRs, CONTEXT.md, the board) and the walking-skeleton card | baseline published; upstream PRs opened; top-ten conflict classes known | nothing; starts first |
| 1 Core and in-process | `zoe-core` with redb backend, 2PC, per-OID locks, pack, blobs, `Vfs` crash simulation; PyO3 `Storage`; `zope.conf` stanza; `zodbconvert` round trip; conformance suites; Loupe v0 (folder mode, browser, time travel); `Data.fs` converter in Rust; record and blob checksums and zstd compression in the on-disk format, size guardrails, pack dry-run; the sequences primitive; clock and I/O traits for deterministic simulation; a codec byte, a branch id and typed field slots reserved per record | `ZODB.tests` green; crash simulation 0 losses; every injected bit flip detected; in-process beats `FileStorage` on `zodbshootout` | phase 0 baseline |
| 2 Server | tokio server, full protocol matrix, invalidations, blob streaming and shared blob directories, health and metrics, graceful shutdown, `zoe-bench`, ZEO and Plone suites, Tier 1 manifests, named storages for mount points, read-only mode, repozo-style backup and zoe verify, OpenTelemetry traces; the Loupe space screen in folder mode; MCP ops tools and prompts, read-only, on a store folder over stdio; sequences over the protocol with zoe.plone wiring for the history ids of `portal_uidgenerator`; the deterministic simulator over clock and network, with the kill loop run under it | a Plone 6 site runs on `<zeoclient>`; ZEO tests green; at least parity with ZEO on `zodbshootout` in every cell that reaches the server (all but `read_hot`), both through `ZEO.ClientStorage`; a site with a mount point runs on one server; kill loop 0 losses; 0 conflicts on id allocation with 50 concurrent creators | phase 1 gate |
| 3 Native client | the native Rust client with a persistent cache as a `ZEO.ClientStorage` drop-in, `zoe.zeo.ClientStorage` on `zoe-client`; one shared host cache per node for that client | `zoe serve` through the native client faster than ZEO through `ZEO.ClientStorage` in every cell of the native gate (ADR 0039); ZEO client tests green against the native client; the native client beats `ZEO.ClientStorage` on the client benchmark | phase 2 gate; parallel with 4, 5, 6 and 7 |
| 4 Conflicts | structural and field-level merges, the merge policy derived from Dexterity schemas, shadow mode, early write-intent locks with the client hook, log-replay harness, undo on top of the merge tiers; append-only fields, CRDT sets and registers, the ephemeral TTL namespace and the registry as durable KV, each with a zoe.plone behaviour; the writes-on-GET report, then incidental writes | differential tests green; ZODB and ZEO undo suites green; ≤ 10% of ZEO's ConflictErrors in B5 (`edit` and `create-spread`, 4 and 16 users, `zoe-native-qi` against `zeo`, in each scenario); 0 on a hot `Length` with early locks; 0 conflicts on workflow\_history and session writes on replay | phase 2 gate; parallel with 3, 5, 6 and 7 |
| 5 High availability | Tier 2 (ADR 0075): `ZOE format 7` with the identity of a store and the terms; the copy and the backup of a running store; a standby that confirms each commit; promotion by command on a host, by the Lease on Kubernetes; reads from the standby during a failover; `kind` cluster tests, Helm chart | failover under 10 s with no acknowledged loss | phase 2 gate; parallel with 3, 4, 6 and 7 |
| 6 Catalog | `zoe-catalog` mirror (bitmaps, sort arrays, path trie, metadata table, per-tid versions), `catalog_query` protocol extension, `zoe.plone.catalog` hook on `Catalog.search`, native BM25 text index on tantivy with `ZoeTextIndex` and the delta record type, query translator and compatibility switch, `zoe-bench` catalog scenarios; the incremental security index, the reference index, the order index for ordered folders and shadow rebuilds | differential suite identical on the Plone test suites and a production query log; 5-index intersection with sort on 1M objects under 5 ms p99 warm; mirror ready within 60 s cold; text query under 20 ms p99; security bitmaps identical to reindexObjectSecurity on the corpus; a shadow rebuild with no query downtime | phase 2 gate; the field-store spike verdict; parallel with 3, 4, 5 and 7 |
| 7a Operations: the gate mechanisms | copy-on-write forks (zoe fork: a native DemoStorage for test layers and upgrade rehearsals), zoe.testing layers on forks, the change feed (a resumable stream of commits from any tid on the admin port), the transactional outbox feeding the feed, derivations keyed (oid, tid, kind) with plone.scale as first consumer, encryption at rest with keys from file, environment or KMS, scheduled scrub, zoe replay with sampled read sets; `ZOE format 5`, which declares the rows and the key spaces of the three slices at once | a rehearsal upgrade runs on a fork of a production copy; an external indexer driven by the feed misses no commit through the kill loop; scrub finds every injected fault; conformance green on an encrypted store; plone.scale writes nothing on GET once on derivations; a production conflict replays on a fork. A synthetic stand-in gates the two items that name production data; an adopting site runs the same recipes on a copy on its private runner and posts counts. For the rehearsal, the repository runs `just plone zoe rehearsal` on the B5 fixture `small` with its recorded Plone profile version lowered, and the private runner runs `just plone zoe rehearsal COPY` on its copy and posts the report | phase 2 gate; parallel with 3, 4, 5 and 6 |
| 7b Pack safety, versions and data tools | a pack that keeps marked revisions, the pack retention window and incremental pack, the versioning behaviour backed by history and the marked revisions, zoe rename-class, Parquet export, maintenance mode and per-storage quotas | no gate of its own: the acceptance tests of its cards, then conformance on incremental pack and the Plone versioning suite on the versioning backend | phase 2 gate; `ZOE format 5` and the feed of 7a; a card starts when its inputs are merged, beside 7a |
| 7c Loupe and the MCP server | Loupe server mode, the live tail, the operations screen with a Loupe screen for each feature, full CRUD and undo-a-transaction, the optional `zoe.plone` reindex hook, and the writes-on-GET report in Loupe; `zoe mcp` inside `zoe serve` and against a server, with the `tail` resource and streamable HTTP | no gate of its own: the acceptance tests of its cards, then the end-to-end tests of Loupe | phase 2 gate; the feed of 7a; the operations screens need the features of 7a and 7b; Loupe's undo-a-transaction and its writes-on-GET report build on the undo and the report of phase 4; a card starts when its inputs are merged, beside 7a |
| 8 AI-native | MCP content tools, chunking with per-type policies, local ONNX embedding provider behind a build flag plus remote opt-ins, `VectorIndex` trait with the builtin in-store backend and the Qdrant backend, hybrid search through `catalog_query`, `@search` and MCP, security pre-filtering by the roles bitmap, rebuild-vectors; embeddings as a derivation; the tid-stamped answer cache invalidated by the feed | security suite green on every mode and backend; builtin and qdrant agree on top-k; hybrid beats BM25 alone on the labelled query set; lag under 30 s at p99 under write load; reads as of a tid correct under write load; no cached answer served after a cited object changes, with the hit rate reported; MCP conformance with the reference client, the content tools included; no embedding lost through the kill loop. A public labelled set under an open licence stands in for the labelled query set of a site; an adopting site runs the same recipe on its own set on its private runner and posts the measures only | phase 6 gate; the change feed and the derivations of phase 7a |
| 9 Scale-out and fast paths | Tier 3 backend on FoundationDB or TiKV, S3 blob store, append-only log backend if phase 2 numbers demand it; signed blob URLs and blob dedup by hash on the S3 store | conformance green on FDB; stateless fronts serve a cluster; log backend wins its benchmark or is dropped | phase 5 gate |
| 10 Catalog projection | delta records for every index type, persisted delta log with snapshots, proxy index classes in `zoe.plone`, one-time rebuild migration, catalog BTrees and `Length` counters leave the store | a production site runs on the projection with zero bucket conflicts and identical query results over a full release cycle; started only after the mirror has answered production queries identically for a full release cycle | phase 6 gate plus production use of the mirror |
| Later | the RelStorage converter, `IMVCCStorage` fast path, async Python client, Rust `persistent` and `BTrees` sharing the merge code; macOS and Windows for the wheels, the server binary and Loupe | — | — |

First usable release: the server gate; the in-process storage is usable from the core gate.

## Feature triage

58 candidate features were triaged against the phase 2 gate: 1 Must, 23 Should, 17 Could, 17 Won't. Must = needed for the phase 2 gate. Should = inside the eleven phases, in the phase named. Could = after the roadmap. Won't = out of scope. `zoe.plone` may ship opt-in behaviours that change how Plone stores things; stock Plone keeps working unchanged. The on-disk format reserves room from phase 1 for Should features not yet built: typed field slots, a branch id, a codec byte and a blob hash per record.

| Feature | Verdict | Lands in | Note |
| --- | --- | --- | --- |
| Server-side sequences | Must | phase 1 primitive, phase 2 protocol | replaces the shared id counter `portal_uidgenerator`; `zoe.plone` wires it |
| Field-addressable objects | Could | when a reader of fields needs it, with an ADR of its own | the spike before phase 6 (`docs/spikes/field-addressable-objects.md`): no slots in phase 6; slots derived from the record later; field writes Won't |
| Deterministic simulation testing | Should | phase 1 traits, phase 2 simulator | clock and I/O traits in `zoe-core` from the walking skeleton |
| Compression, zstd now, deltas and dictionaries later | Should | phase 1 zstd; deltas after the bench | codec byte per record |
| Blob content hashes, dedup later | Should | phase 1 hash; phase 9 dedup | BLAKE3 per blob record |
| Append-only fields | Should | phase 4 | `workflow_history` first; the tier 2 strategy `append` (ADR 0046); a stored primitive in the protocol only if B5 shows that rewriting the history costs too much |
| CRDT sets and registers | Should | phase 4 | shipped with append-only fields as the tier 2 strategies `union` and `lww`; counters are sequences |
| Ephemeral namespace with TTL | Should | phase 4 | sessions, CSRF keys, locks; `zoe.plone` session data manager and locking backend |
| Registry as durable KV | Should | phase 4 | same primitive, durable flavour; `plone.app.registry` storage swap |
| Incidental writes | Should | phase 4 report; async path after the outbox | writes-on-GET report first |
| Incremental security index | Should | phase 6 | inherited bitmap pointers; equality with `reindexObjectSecurity` is the test |
| Reference index | Should | phase 6 | back-references from the mirror's decode pass; link integrity and relations |
| Ordered folders | Should | phase 6 | order index in the mirror for a listing of one folder, from the order of `DefaultOrdering` (ADR 0059), with no ordering adapter; several folders take the Python path |
| Shadow indexes | Should | phase 6 | background rebuild, atomic swap |
| Branches (forks) | Should | phase 7a | branch id reserved in the key layout from phase 1 |
| Snapshot test fixtures | Should | phase 7a | `zoe.testing` layer on forks; first fork consumer |
| Commit forensics | Should | phase 7a | `zoe replay`; read sets behind a sampling flag |
| Transactional outbox | Should | phase 7a | at-least-once post-commit delivery; the feed becomes a consumer |
| Derivations | Should | phase 7a | keyed (oid, tid, kind); `plone.scale` first, embeddings in phase 8 |
| Retention rules | Should | phase 7b | a pack keeps marked revisions in `pack_kept`, where `loadSerial` and `loadBlob` still read them, until the mark is cleared (ADR 0066, section 7); `zoe pack --keep=false` drops every mark; versioning's prerequisite |
| Versioning from history | Should | phase 7b | `zoe.plone` behaviour replacing CMFEditions storage; CMFEditions stays available |
| RAG answer cache | Should | phase 8 | tid-stamped, cited oids, invalidated by the feed |
| In-process embeddings | Should | phase 8 | the ONNX provider (tract) behind the build flag `onnx`, which `just release binary` and `just release wheel` take as an argument; default build calls an endpoint |
| Shared host cache | Should | phase 3 | one mmap per node for the native client |
| Signed blob URLs | Should | phase 9 | `blob_url(oid, ttl)`; `zoe.plone` redirects downloads on the S3 store |
| Time travel: open at a tid, object diff | Could |  | retention stays in phase 7 |
| Live queries | Could |  | incremental view maintenance; simple queries first |
| Write-stream anomaly rules | Could |  | thresholds on the feed, auto-fork, alert |
| Zope-less anonymous read path | Could |  | needs derivations and the security index proven |
| Learned co-access prefetch | Could |  |  |
| Admission control and QoS | Could |  | interactive and batch classes |
| Hot-set snapshots | Could |  | warm a cold client from the server's working set |
| Containment-clustered layout | Could |  | only with the log backend |
| Generational pack | Could |  | incremental pack in phase 7 stays single-generation |
| Continuous backup and point-in-time restore | Could |  | removed from phase 5; repozo-style backup from phase 2 is the roadmap answer |
| Hash-chained log, TSA anchoring, legal hold | Could |  |  |
| Crypto-shredding | Could |  | encryption at rest in phase 7 stays |
| Public anchoring | Could |  | inherits the chain |
| Inclusion proofs | Could |  | inherits anchoring |
| Signed commits | Could |  | optional per-connection key |
| SQL façade | Could |  | waits on the field-store spike; Parquet export in phase 7 stays |
| Traversal pushdown | Won't |  | a prefetch of the chain of a path saves 2.5 to 5 % of a cold request and nothing on a warm one (`docs/findings/path-prefetch.md`) |
| Native multi-tenancy | Won't |  | isolation by process and named storages; per-storage quotas stay |
| Anonymising clone | Won't |  |  |
| Agent branches with merge-back | Won't |  | agents commit to main |
| Permission explainer in Loupe | Won't |  |  |
| Read replicas with session tokens | Won't |  | plain reads from the standby stay in phase 5 |
| Online backend swap | Won't |  | `zoe convert` with a maintenance window |
| EUDI wallet attestations | Won't |  |  |
| Actor-tagged transactions | Won't |  |  |
| Semantic transaction notes | Won't |  |  |
| Conflict-resolver synthesis | Won't |  | merge policies are hand-written |
| Index advisor | Won't |  |  |
| WASM plugins | Won't |  | embedded Python and Rust are the two extension paths |
| Server-side subtree clone and move | Won't |  |  |
| Class rename maps on read | Won't |  | `zoe rename-class` stays a one-shot conversion tool |
| Portable subtree bundles | Won't |  |  |
| Blocks as CRDT documents | Won't |  |  |

## Project organisation

ZOE is adeweb's project, built on its owner's own time, hardware and accounts; the first production site is a user, not an owner.

| Thing | Decision | Rule |
| --- | --- | --- |
| owner | adeweb; the GitHub organisation is `adeweb-be` | nothing from an adopting site (data, credentials, code) enters the repositories; contributions from adopters or anyone else arrive as pull requests under the repository licence |
| repositories | `adeweb-be/ZOE`, the monorepo: `crates/`, `python/zoedb/`, `apps/loupe/`, `deploy/`, `docs/`, `bench/`, `loops/`; `adeweb-be/zoe-bench-results` for the published results of every benchmark family, which `just bench publish` copies into a checkout of it (ADR 0054), and the dashboard on GitHub Pages | Loupe stays in the monorepo through phase 7, which holds its last planned screens, and splits after it only if frontend contributors need their own cadence; the phase 0 patches to `persistent`, `BTrees` and `zodbpickle` go upstream to zopefoundation from forks in the `adeweb-be` organisation |
| tags and versions | `v0.3.0` for the Cargo workspace and the `zoedb` wheel together. A tag `v*` starts the release workflow: it builds the static `zoe` binary and the server image. Loupe has no tag, because the workflow does not build it | semantic versioning; the on-disk format version is independent of the release version |
| licences | Apache-2.0 for everything, the Plone extra included | the Rust ecosystem's norm; keeps the door open to the Plone Foundation and to any adopter |
| documentation site | GitHub Pages of `adeweb-be/ZOE`, built with mdBook from `docs/` by the Dagger `docs` function on every merge to trunk; the bench dashboard is the Pages site of `adeweb-be/zoe-bench-results` | `docs/` in git is the source of truth: the technical specification, this document and the ADRs are exported there once and maintained in git from then on, kept current by the pull requests that change behaviour; nothing is hosted on a private domain |
| data hygiene | test corpora in public CI come from a synthetic Plone site generator; production copies from an adopting site run only on that site's private runner, whose results are posted as numbers, never as data; secret scanning on every push; builders never hold production data | the one rule that never changes |

## Process risks and open questions

| Risk | Impact | Mitigation |
| --- | --- | --- |
| The human becomes the bottleneck: batches and red-zone reviews wait | the project slows to the approver's pace | red zones are narrow and listed; the planner batches by dependency so one approval unlocks many cards |
| Agents optimise for the test, not the goal | green acceptance tests on code that misses the point | acceptance tests written before the build and never editable by the builder; shadow runs and differential suites judge behaviour, not coverage |
| Invariants nobody wrote down | a change breaks an unstated rule | per-crate invariants files, grown by every incident |
| Cost drift | token spend grows faster than merged work | lean cards and lean CI: the suites beyond `check` and `test` run only when the human asks |
| Production data or credentials leak into a public repository or a CI log | a data breach, and the adopting site's trust | synthetic corpora in public CI; private runner for production copies; secret scanning; builders have no access to production data at all |
| Single owner | bus factor | the specification, the harness, the ADRs and the role briefs are the handover; anyone with the repository can continue the work |

**Open questions**

- [x] Which conflict classes dominate the production logs of a real site? The synthetic logs of B5 and B6 replace the one-week log sample (step 0 of the ConflictError strategy in the specification). B5 ranks the posting dicts of ZCTextIndex first, then the shared `BTrees.Length` counters.
- [ ] Is the reference machine a developer workstation, an on-premise server or a cloud VM? The benchmark numbers only mean something on one fixed box.
- [ ] Should the async Python client ship with the server in phase 2 for collective.starlette, or later?
- [x] How are the three field-store spike criteria weighted (conflicts and write amplification, throughput, ergonomics)? The numbers of the spike (`docs/spikes/field-addressable-objects.md`) gave the verdict with no weighting: no slots in phase 6, slots derived from the record later, no field writes.
