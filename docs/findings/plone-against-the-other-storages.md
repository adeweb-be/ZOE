# Finding: a Plone site saves faster on ZOE with several users, and shows its pages as fast as on the other storages

Card ZOE-638. Goal 2 of the [specification](../spec/technical-specification.md).

**Verdict.** Two Plone 6.1 sites ran on ZOE and on each rival: `medium` with 4,865 items and `xlarge` with 249,988.

- **With 4 or 16 users that save, ZOE finishes more saves for each second than each rival**, when it runs with the backends `indexing` and `locking` of `zoe.plone`: 1.04 to 1.17 times as many as `FileStorage`, 1.04 to 1.31 times as many as RelStorage, and 1.10 to 1.26 times as many as ZEO. No save fails on ZOE with these backends. On the rivals, 0.8 to 8.2 % fail.
- **The pages are a tie**, 0.98 to 1.02, on both sites and against each rival: the storage takes a small part of the time of a page.
- **With one user that saves, ZOE does not win.** With the backends it is 2 to 5 % behind `FileStorage`. On `zoe serve` it is 4 to 9 % behind RelStorage and ZEO on `xlarge`, and between 3 % behind and 6 % ahead on `medium`. [What we know of the causes](#where-zoe-is-behind).
- **Without the backends, `zoe` in the process of Zope is a tie with `FileStorage`** on `medium`. On `xlarge` it is ahead with 16 users: 1.07 for `edit` and 1.17 for `mixed`.

## How the runs compare

`just bench plone campaign` ([the method](https://github.com/adeweb-be/ZOE/blob/main/bench/README.md#the-plone-end-to-end-benchmark)): simulated users drive a real site over HTTP, and each user sends the next request when the response is there. Each scenario ran with 1, 4 and 16 users, in three repetitions in random order. After each run the harness read the site again and found each change that a user got an answer for: all 144 runs passed.

| Site | Items | `FileStorage` | The store of ZOE |
| --- | ---: | ---: | ---: |
| `medium` | 4,865 | 408 MB | 702 MB |
| `xlarge` | 249,988 | 5.8 GB | 8.8 GB |

The sizes hold the blobs.

| Rival and ZOE | Where the storage runs | Zope |
| --- | --- | --- |
| `filestorage` and `zoe` or `zoe-qi-kv` | in the process of Zope | 1 instance with 4 threads |
| `relstorage` or `zeo` and `zoe-native-qi-kv` | in a server on the same machine | 2 instances with 2 threads each |

`zoe-native-qi-kv` is `zoe serve` with the native client. In both names, `qi-kv` stands for the backends `indexing` and `locking` of `zoe.plone`: a save puts its catalog work in a queue, and a second commit does it after the answer. `zoe` runs without them. RelStorage runs with history on PostgreSQL 17.

Three settings keep a pair equal:

- The stacks of one repetition share the hash seed of Python. The order of a set changes the time of a page by about as much as two storages do.
- `--keep-awake` keeps the disk out of its power saving states.
- On `xlarge`, the navigation shows one level of folders. The default of Plone shows three, which are 8,190 folders there. Each page then holds them all, and the storage does not show in its time. So the numbers of `xlarge` hold for a site with a flat menu.

The stacks of one half of the table, in the process or with a server, ran at one commit of `main`. The two halves of a site ran at different commits, so compare a stack with its rival only.

In the tables, a ratio above 1 means that ZOE is better: the rate of ZOE divided by that of the rival, or the time of the rival divided by that of ZOE. An entry is the geometric mean of the three repetitions, for 1, 4 and 16 users. `browse` shows pages, files and folders, `edit` saves a page, `create-spread` makes new pages, and `mixed` does all of them, mostly reads.

## Operations that succeed for each second

`medium`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 0.99 / 1.00 / 0.99 | 0.99 / 0.98 / 0.98 | 1.01 / 1.00 / 1.00 | 1.00 / 0.99 / 0.99 |
| `edit` | 1.01 / 1.02 / 1.00 | 0.98 / 1.07 / 1.04 | 1.04 / 1.04 / 1.06 | 1.00 / 1.10 / 1.11 |
| `create-spread` | 1.01 / 1.03 / 1.00 | 0.97 / 1.13 / 1.09 | 1.06 / 1.19 / 1.13 | 0.97 / 1.25 / 1.20 |
| `mixed` | 0.98 / 1.02 / 1.01 | 0.97 / 1.00 / 0.98 | 1.02 / 0.99 / 1.00 | 1.01 / 1.00 / 1.01 |
| the writes of `mixed`, 16 users | 1.04 | 1.07 | 1.06 | 1.08 |

`xlarge`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 1.00 / 1.01 / 1.01 | 1.01 / 1.00 / 1.00 | 0.98 / 0.98 / 1.01 | 0.98 / 1.00 / 1.02 |
| `edit` | 1.03 / 1.02 / 1.07 | 0.98 / 1.07 / 1.12 | 0.91 / 1.07 / 1.10 | 0.93 / 1.10 / 1.10 |
| `create-spread` | 0.99 / 1.01 / 1.03 | 0.95 / 1.13 / 1.17 | 0.96 / 1.27 / 1.31 | 0.95 / 1.26 / 1.24 |
| `mixed` | 1.00 / 1.04 / 1.17 | 1.00 / 1.03 / 1.12 | 0.99 / 0.99 / 1.00 | 0.99 / 1.04 / 1.13 |
| the writes of `mixed`, 16 users | 1.19 | 1.24 | 1.11 | 1.23 |

## The time of an operation

These times hold the operations that succeed.

The median on `medium`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 0.99 / 0.99 / 0.98 | 0.99 / 0.99 / 0.98 | 1.01 / 1.00 / 1.00 | 0.99 / 1.00 / 0.99 |
| `edit` | 1.01 / 1.00 / 0.99 | 0.98 / 0.86 / 1.01 | 1.01 / 0.88 / 1.01 | 1.00 / 0.87 / 1.06 |
| `create-spread` | 1.01 / 0.95 / 0.98 | 0.97 / 0.79 / 0.99 | 1.01 / 0.69 / 1.07 | 0.98 / 0.71 / 1.07 |
| `mixed` | 0.98 / 1.00 / 0.99 | 0.97 / 0.98 / 0.95 | 1.01 / 0.99 / 0.97 | 1.00 / 1.00 / 0.98 |

The median on `xlarge`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 0.98 / 1.01 / 1.00 | 1.00 / 0.99 / 1.00 | 0.97 / 1.01 / 1.01 | 0.97 / 1.03 / 1.04 |
| `edit` | 1.03 / 1.02 / 1.04 | 1.00 / 0.85 / 1.04 | 0.95 / 0.73 / 0.99 | 0.96 / 0.90 / 1.04 |
| `create-spread` | 0.99 / 0.91 / 0.99 | 0.97 / 0.74 / 1.04 | 0.97 / 0.64 / 1.10 | 0.96 / 0.66 / 1.11 |
| `mixed` | 0.99 / 1.03 / 1.15 | 0.99 / 1.01 / 1.11 | 0.97 / 1.02 / 1.04 | 0.98 / 1.06 / 1.16 |

The 95th percentile on `medium`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 0.99 / 1.00 / 0.99 | 1.00 / 0.99 / 0.99 | 1.01 / 1.01 / 0.99 | 1.02 / 1.01 / 0.99 |
| `edit` | 1.02 / 1.15 / 0.95 | 0.98 / 1.85 / 1.10 | 1.01 / 1.76 / 1.15 | 1.00 / 1.89 / 1.18 |
| `create-spread` | 1.00 / 0.92 / 1.05 | 0.97 / 1.64 / 1.25 | 1.01 / 2.22 / 1.19 | 0.97 / 2.14 / 1.29 |
| `mixed` | 0.98 / 1.01 / 1.02 | 0.96 / 0.99 / 1.03 | 1.02 / 1.01 / 1.03 | 1.02 / 0.99 / 1.05 |

The 95th percentile on `xlarge`:

| | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: |
| `browse` | 1.08 / 1.01 / 0.99 | 1.04 / 0.98 / 1.00 | 1.02 / 1.05 / 1.04 | 1.01 / 1.04 / 1.03 |
| `edit` | 1.04 / 1.02 / 1.08 | 0.97 / 1.59 / 1.21 | 0.83 / 2.09 / 1.29 | 0.85 / 1.87 / 1.20 |
| `create-spread` | 0.99 / 0.94 / 0.93 | 0.97 / 1.59 / 1.27 | 0.97 / 1.92 / 1.49 | 0.95 / 2.16 / 1.48 |
| `mixed` | 1.02 / 1.22 / 1.14 | 1.03 / 1.23 / 1.15 | 1.01 / 1.02 / 1.09 | 1.02 / 1.08 / 1.23 |

## The saves that fail

Zope repeats a request that meets a conflict, three times. After that the user gets an error and the change is lost. The part of the saves that fail, in percent, the rival and then ZOE. No save failed with one user.

`medium`:

| | Users | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `edit` | 4 | 0.77, 1.23 | 0.77, 0.00 | 0.91, 0.00 | 1.70, 0.00 |
| `edit` | 16 | 1.46, 0.49 | 1.46, 0.00 | 1.12, 0.00 | 1.85, 0.00 |
| `create-spread` | 4 | 4.61, 1.79 | 4.61, 0.00 | 4.71, 0.00 | 3.92, 0.00 |
| `create-spread` | 16 | 3.70, 3.46 | 3.70, 0.00 | 3.70, 0.00 | 5.08, 0.00 |

`xlarge`:

| | Users | `FileStorage`, `zoe` | `FileStorage`, `zoe-qi-kv` | RelStorage, `zoe-native-qi-kv` | ZEO, `zoe-native-qi-kv` |
| --- | ---: | ---: | ---: | ---: | ---: |
| `edit` | 4 | 1.51, 1.00 | 1.51, 0.00 | 1.63, 0.00 | 1.19, 0.00 |
| `edit` | 16 | 1.64, 1.02 | 1.64, 0.00 | 2.61, 0.00 | 1.22, 0.00 |
| `create-spread` | 4 | 4.77, 3.17 | 4.77, 0.00 | 8.16, 0.00 | 5.48, 0.00 |
| `create-spread` | 16 | 5.06, 3.19 | 5.06, 0.00 | 7.20, 0.00 | 3.78, 0.00 |

## Where ZOE is behind

- **One user that saves, with the backends.** The storage alone is not the cause: `zoe` without the backends is between 1 % behind `FileStorage` and 3 % ahead. With them, a request of about 120 ms uses 3 to 5 ms less CPU, because it does not update the catalog, but it takes 2 to 5 ms longer: the second commit runs in the same process, and the next request of the user waits for it. With several users the second commit pays for itself, because the saves meet no conflict in the catalog.
- **One user that saves on `xlarge`, against the servers.** One of the three repetitions of `edit` was 17 to 18 % behind, the other two 1 to 6 %. One part of the gap is a walk of the whole store, which counts its bytes. The first read of `/metrics` after a start of the server starts it, and the benchmark reads `/metrics` before the measure. In each run of `zoe serve` on `xlarge` the walk read about 8 GB, and it kept the disk busy for 40 to 80 s, during the step with one user. A direct comparison, seven pairs of runs with and without the walk, gives its cost while it runs: 2 % of the time of an edit (95 % interval: 1 to 3 %) and 5 % of that of a page (4 to 6 %). In those pairs one process without HTTP did the work of one user against `zoe serve`. The cost is CPU time of Zope, not a wait for the disk. In the slow repetition the system also moved a part of the memory of Zope to the swap during the walk, and three saves took about 2 s. The repetition stays in the tables. The walk does not explain the rest of the gap ([#1398](https://github.com/adeweb-be/ZOE/issues/1398)).
- **The median of a save with 4 users** (0.64 to 0.90, with the backends). On the rivals, a part of the saves meets no conflict and is quick, and the other part waits, runs again and sometimes fails. On ZOE all the saves take about the same time, so the middle one is slower, and the 95th percentile is 1.6 to 2.2 times better. The mean of all the saves, the failed ones included, is better on ZOE. For `create-spread` on `xlarge` it is 1.36 s, against 1.60 s on RelStorage and 1.62 s on ZEO, and 1.52 s against 1.67 s on `FileStorage`.
- **The 95th percentile of `create-spread` on `zoe` without the backends** (0.92 to 0.94 with 4 users on both sites, and with 16 on `xlarge`). It holds the saves that succeed only, and more of them fail on `FileStorage`. The means of all the saves are equal within 1 %.
- **`browse` and `mixed` by 1 to 3 %.** With one user, a page takes about 90 ms of the CPU of Zope on `medium` and 120 ms on `xlarge`, and the loads take at most 1 ms and 6 ms of it. The repetitions of one pair differ by as much as these gaps.

The native client first loaded the nodes of an index ahead of their use. On `xlarge` this gave 13 times as many loads in an `edit` run, and one user was about 20 % behind. The client that ran here does not do it ([#1394](https://github.com/adeweb-be/ZOE/pull/1394)).

## Limits

- One machine, one disk, two sites of the same generator. Both stores are smaller than the memory of the machine.
- The users have no pause between two operations, so 4 users keep all the threads of Zope busy, and with 16 users a part of each time is the wait for a thread.
- With one user, the clock of the processor differs between the stacks: a server keeps a second CPU busy, and the processor then runs faster.
- The site needs 1.5 to 1.7 times as much disk on ZOE as on `FileStorage`.
- PostgreSQL ran with its default settings.
- These runs are not in the published set.
