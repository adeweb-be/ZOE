# Finding: with the backends of zoe.plone, a Plone site is faster on ZOE than on FileStorage, RelStorage and ZEO

Cards ZOE-638 and ZOE-655. Goal 2 of the [specification](../spec/technical-specification.md).

**Verdict.** Two Plone 6.1 sites ran on ZOE and on each rival, with 1, 4 and 16 users: `medium` with 4,865 items and `xlarge` with 249,988. That gives 72 comparisons for each way to run ZOE.

| ZOE runs with | Faster | Undecided | Slower |
| --- | ---: | ---: | ---: |
| the storage alone | 33 | 38 | 1 |
| the backends `indexing` and `locking` | 37 | 33 | 2 |
| the backends `indexing`, `locking` and `catalog` | 71 | 1 | 0 |

- **With the three backends, ZOE finishes more operations for each second than each rival.** On `xlarge` it shows 1.23 to 1.30 times as many pages. One user saves 1.06 to 1.12 times as often, and 4 or 16 users 1.24 to 1.58 times. On `medium` it is 1.11 to 1.14 times for pages, 1.05 to 1.09 times for one user who saves, and 1.13 to 1.33 times for 4 or 16.
- **The storage alone is mostly level with the rivals on `medium`, and level or ahead on `xlarge`.** On `xlarge` it is ahead of RelStorage and ZEO in 20 of 24 comparisons, most by 1 to 10 %, and of `FileStorage` in 4 of 12. The storage takes a small part of the time of a page, so a change of the storage alone changes little.
- **No save fails on ZOE with these backends.** On the rivals, 0.5 to 9.1 % of the saves of 4 or 16 users fail.

So most of the gain on a Plone site comes from the backends: `catalog` for the pages and for one user who saves, `indexing` for several users who save. Each one is an option, off by default, and [has a cost](#what-the-backends-cost).

## How the runs compare

`just bench plone campaign` ([the method](https://github.com/adeweb-be/ZOE/blob/main/bench/README.md#the-plone-end-to-end-benchmark)): simulated users drive a real site over HTTP, and each user sends the next request when the response is there. Each scenario ran with 1, 4 and 16 users, in three repetitions. The order of the storages changes from one repetition to the next. After each run the harness read the site again and found each change that a user got an answer for: all 216 runs passed. They ran at one commit, `67572de23`.

| Site | Items | `FileStorage` | The store of ZOE |
| --- | ---: | ---: | ---: |
| `medium` | 4,865 | 408 MB | 702 MB |
| `xlarge` | 249,988 | 5.8 GB | 8.8 GB |

The sizes hold the blobs.

| Rival and ZOE | Where the storage runs | Zope |
| --- | --- | --- |
| `filestorage` and `zoe` | in the process of Zope | 1 instance with 4 threads |
| `relstorage` or `zeo`, and `zoe-native` | in a server on the same machine | 2 instances with 2 threads each |

`zoe-native` is `zoe serve` with the native client. RelStorage runs with history on PostgreSQL 17. The [backends](../guide/plone.md) are options of `zoe.plone`:

- `indexing`: a save puts its catalog work in a queue, and a second commit does it after the answer.
- `locking`: the locks of the edit forms write no object.
- `catalog`: a mirror of the catalog in the memory of the store answers the searches.

Three settings keep the storages of a repetition equal: they share the hash seed of Python, `--keep-awake` keeps the disk out of its power saving states, and the files of the site from which a run copies its store leave the file cache before the run. No server and no Zope read its store from the disk during a measure. On `xlarge`, the navigation shows one level of folders. The default of Plone shows three, which are 8,190 folders there, and each page then holds them all. So the numbers of `xlarge` hold for a site with a flat menu.

In the tables, a ratio above 1 means that ZOE is better: the rate of ZOE divided by that of the rival, or the time of the rival divided by that of ZOE. An entry is the geometric mean of the three repetitions, for 1, 4 and 16 users. **Bold**: the 95 % interval of the ratio lies above 1. *Italic*: it lies below 1. `browse` shows pages, files and folders, `edit` saves a page, `create-spread` makes new pages, and `mixed` does all of them, mostly reads.

## Operations that succeed for each second

With `indexing`, `locking` and `catalog`, on `medium`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | **1.11** / **1.11** / **1.12** | **1.14** / **1.13** / **1.13** | **1.13** / **1.13** / **1.13** |
| `edit` | **1.06** / **1.14** / **1.13** | **1.09** / **1.16** / **1.17** | **1.07** / **1.20** / **1.22** |
| `create-spread` | **1.05** / **1.22** / **1.19** | **1.08** / **1.33** / **1.26** | 1.05 / **1.33** / **1.28** |
| `mixed` | **1.14** / **1.13** / **1.11** | **1.14** / **1.14** / **1.11** | **1.13** / **1.14** / **1.14** |

On `xlarge`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | **1.28** / **1.27** / **1.30** | **1.24** / **1.23** / **1.26** | **1.25** / **1.27** / **1.29** |
| `edit` | **1.12** / **1.25** / **1.30** | **1.08** / **1.24** / **1.31** | **1.09** / **1.28** / **1.29** |
| `create-spread` | **1.08** / **1.36** / **1.39** | **1.07** / **1.52** / **1.58** | **1.06** / **1.45** / **1.47** |
| `mixed` | **1.28** / **1.28** / **1.44** | **1.26** / **1.25** / **1.39** | **1.27** / **1.32** / **1.53** |

The storage alone, on `medium`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 0.99 / 0.97 / 1.00 | 1.02 / 1.00 / 1.00 | 1.01 / 1.00 / 1.00 |
| `edit` | **1.01** / 1.05 / 1.03 | **1.04** / 1.02 / 1.02 | 1.02 / **1.05** / **1.06** |
| `create-spread` | 1.00 / 1.04 / **1.05** | **1.05** / **1.09** / 1.05 | 1.03 / **1.09** / 1.07 |
| `mixed` | 0.97 / *0.95* / 0.99 | **1.01** / 1.00 / 0.98 | 1.00 / 1.00 / 1.01 |

On `xlarge`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 1.02 / 1.00 / 1.02 | 1.00 / 1.00 / 1.03 | **1.01** / **1.04** / **1.05** |
| `edit` | **1.01** / 1.01 / **1.06** | **1.02** / **1.04** / **1.12** | **1.03** / **1.08** / **1.10** |
| `create-spread` | **1.01** / 1.01 / 1.03 | **1.04** / **1.15** / **1.20** | **1.03** / **1.10** / **1.11** |
| `mixed` | 1.00 / 1.03 / **1.13** | **1.01** / 1.02 / **1.08** | **1.02** / **1.07** / **1.20** |

With `indexing` and `locking`, without `catalog`, on `medium`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 0.98 / 0.97 / 0.97 | 1.01 / 0.99 / 1.00 | 1.00 / 1.00 / 1.00 |
| `edit` | 0.98 / **1.10** / **1.09** | 1.04 / **1.08** / **1.07** | **1.01** / **1.11** / **1.11** |
| `create-spread` | 0.99 / 1.14 / **1.14** | **1.04** / **1.26** / **1.16** | 1.02 / **1.26** / **1.18** |
| `mixed` | 0.99 / *0.99* / 1.00 | 1.00 / 0.99 / 0.99 | 1.00 / 0.99 / **1.02** |

On `xlarge`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | **1.01** / 1.00 / 1.02 | 1.00 / 1.00 / 1.01 | **1.01** / 1.03 / **1.03** |
| `edit` | 1.00 / **1.11** / **1.17** | 1.00 / **1.12** / **1.17** | 1.00 / **1.16** / **1.15** |
| `create-spread` | *0.98* / **1.21** / **1.23** | **1.01** / **1.38** / **1.43** | 1.00 / **1.32** / **1.33** |
| `mixed` | 1.00 / **1.05** / **1.17** | **1.01** / 1.01 / **1.10** | **1.02** / **1.07** / **1.22** |

## The time of an operation

These times hold the operations that succeed, with the three backends. The median on `medium`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 1.12 / 1.11 / 1.12 | 1.13 / 1.14 / 1.14 | 1.13 / 1.14 / 1.14 |
| `edit` | 1.06 / 0.97 / 1.07 | 1.08 / 0.95 / 1.10 | 1.06 / 1.00 / 1.14 |
| `create-spread` | 1.05 / 0.85 / 1.08 | 1.08 / 0.71 / 1.15 | 1.06 / 0.78 / 1.17 |
| `mixed` | 1.14 / 1.13 / 1.08 | 1.14 / 1.13 / 1.10 | 1.13 / 1.14 / 1.13 |

The median on `xlarge`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 1.28 / 1.30 / 1.32 | 1.24 / 1.25 / 1.32 | 1.25 / 1.31 / 1.34 |
| `edit` | 1.12 / 0.96 / 1.21 | 1.09 / 0.92 / 1.19 | 1.10 / 1.04 / 1.20 |
| `create-spread` | 1.09 / 0.83 / 1.20 | 1.08 / 0.72 / 1.28 | 1.08 / 0.73 / 1.32 |
| `mixed` | 1.28 / 1.28 / 1.37 | 1.26 / 1.17 / 1.35 | 1.26 / 1.22 / 1.51 |

The 95th percentile on `medium`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 1.11 / 1.12 / 1.11 | 1.13 / 1.12 / 1.12 | 1.15 / 1.11 / 1.12 |
| `edit` | 1.06 / 1.63 / 1.36 | 1.09 / 2.04 / 1.34 | 1.07 / 2.02 / 1.33 |
| `create-spread` | 1.05 / 2.08 / 1.34 | 1.06 / 2.32 / 1.40 | 1.04 / 2.33 / 1.32 |
| `mixed` | 1.13 / 1.12 / 1.18 | 1.14 / 1.12 / 1.17 | 1.14 / 1.12 / 1.19 |

The 95th percentile on `xlarge`:

| | `FileStorage` | RelStorage | ZEO |
| --- | ---: | ---: | ---: |
| `browse` | 1.31 / 1.31 / 1.10 | 1.28 / 1.26 / 1.23 | 1.31 / 1.28 / 1.25 |
| `edit` | 1.12 / 1.96 / 1.41 | 1.05 / 2.29 / 1.48 | 1.07 / 2.48 / 1.36 |
| `create-spread` | 1.09 / 1.73 / 1.51 | 1.08 / 2.04 / 1.77 | 1.07 / 1.98 / 1.58 |
| `mixed` | 1.35 / 1.21 / 1.46 | 1.29 / 1.44 / 1.44 | 1.31 / 1.49 / 1.53 |

With one user, the median page takes 90 to 94 ms on `xlarge` with the three backends, and 115 to 118 ms on the rivals.

## The saves that fail

Zope repeats a request that meets a conflict, three times. After that the user gets an error and the change is lost. The part of the saves that fail, in percent, with the storage alone. No save failed with one user, and none on ZOE with `indexing` and `locking`.

| | Users | `FileStorage` | `zoe` | RelStorage | ZEO | `zoe-native` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `medium`, `edit` | 4 | 0.7 | 0.7 | 1.0 | 1.5 | 0.7 |
| `medium`, `edit` | 16 | 0.7 | 0.7 | 0.7 | 0.5 | 1.1 |
| `medium`, `create-spread` | 4 | 4.6 | 2.8 | 5.0 | 3.5 | 2.0 |
| `medium`, `create-spread` | 16 | 3.7 | 1.7 | 3.5 | 4.1 | 2.1 |
| `xlarge`, `edit` | 4 | 1.7 | 0.7 | 1.2 | 1.0 | 0.7 |
| `xlarge`, `edit` | 16 | 1.9 | 0.8 | 2.2 | 1.7 | 0.2 |
| `xlarge`, `create-spread` | 4 | 4.5 | 3.7 | 8.7 | 7.4 | 4.4 |
| `xlarge`, `create-spread` | 16 | 5.8 | 4.1 | 9.1 | 4.9 | 2.2 |

## Where ZOE is not faster

- **The storage alone, `mixed` on `medium` with 4 users: 0.95 of the rate of `FileStorage`.** Six more repetitions gave 0.970 (95 % interval: 0.945 to 0.995), and 0.969 with 16 users (0.942 to 0.996). A finer test does not show this gap. Three live sites, one on ZOE and two on `FileStorage`, did the same operations in turns of about 6 s, in a changing order, after six fresh starts. ZOE took 1.002 times the time of `FileStorage` for the mix of these 4 users (0.998 to 1.007), and as much for pages alone (0.997 to 1.008). The two sites on `FileStorage` differed by up to 0.4 %. So the gap most likely comes from the machine. In the six repetitions its processor went through the same cycle of speed every four runs, and the order of the runs put ZOE at the same two places in it. The mix with 16 users did not run in turns.
- **One user, with `indexing` and without `catalog`.** ZOE is level with the rivals, and 2 % behind `FileStorage` when the user creates pages on `xlarge`. The second commit runs in the same process, and the next request of the user waits for it. With several users it pays for itself, because the saves meet no conflict in the catalog. With `catalog`, one user is ahead too.
- **`mixed` on `medium` with 4 users, with `indexing` and without `catalog`: 0.99 of the rate of `FileStorage`** (0.982 to 0.992). These users save nothing, so the queue has no work, and the gap is of the size that the machine makes.
- **One user who creates pages on `medium`, with the three backends, against ZEO.** The mean is 1.05, and the interval touches 1 (1.00 to 1.11).
- **The median of a save with 4 users** (0.71 to 1.04, with the three backends). On the rivals, a part of the saves meets no conflict and is quick, and the other part waits, runs again and sometimes fails. On ZOE all the saves take about the same time. So the middle one is slower, and the 95th percentile is 1.6 to 2.5 times better.

## What the backends cost

- **Memory.** The mirror of `catalog` takes 349 MB on `xlarge` and 5 MB on `medium`, in the process that holds the store.
- **A start.** The mirror of `xlarge` builds in 21 s after the server starts, and ZCatalog answers until then. The runs measure after a warm-up of 60 s, so they do not show this time.
- **A delay.** With `indexing`, a save shows in the searches and the listings after its batch, not in its own commit. The next request of the user who saved waits for it.
- **Not every search.** ZCatalog still answers 23 to 25 % of the searches of these runs. Most of them are those of the events portlet: they use an index of recurring dates, which the mirror does not hold.

## What was wrong in the first version of this finding

It said that one user who saves on `xlarge` is 4 to 9 % behind RelStorage and ZEO on `zoe serve`. That was a fault of the runs. Each run had a limit of 14 GB of memory, which also counts the file cache, and the files of the site from which it copied its store stayed in that cache beside the copy. The store of ZOE is 1.5 times as large as that of ZEO, so only ZOE read a part of its store from the disk: 5 to 7 GB in the step with one user. The harness now drops those files from the cache ([#1400](https://github.com/adeweb-be/ZOE/pull/1400)), and the runs here have a limit of 26 GB.

The first version also blamed the walk that counts the bytes of the store for a part of that gap. The walk exists ([#1398](https://github.com/adeweb-be/ZOE/issues/1398)), but on a store in the file cache it lasts less than 10 s. And it said that the repetitions ran in random order. The order alternates.

The fault shows a limit that stays: **with little memory for the file cache, ZOE reads from the disk sooner than ZEO**, because its store is larger.

## Limits

- One machine, a laptop, with one disk, and two sites of the same generator. Both stores fit in the memory of the machine.
- **A gap of a few percent can come from the processor and not from the storage.** With 4 or 16 users its mean clock differs between two storages by up to 6 %, in either direction. For the pages it is 2 to 4 % higher with RelStorage than with ZOE. For the saves it is 3 % higher on average with ZOE and the three backends than with `FileStorage`. Many of the wins of the storage alone are of that size, and only the comparison [above](#where-zoe-is-not-faster) ran again in short turns.
- Of 72 comparisons at 95 %, a few can leave the interval by chance.
- The users have no pause between two operations, so 4 users keep all the threads of Zope busy, and with 16 users a part of each time is the wait for a thread.
- The gain of `catalog` is larger on the larger site. It also depends on the searches of the pages, and these sites have the pages of stock Plone.
- PostgreSQL ran with its default settings.
- These runs are not in the published set.
