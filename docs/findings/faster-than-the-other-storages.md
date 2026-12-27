# Finding: ZOE is faster than ZEO and RelStorage, and than FileStorage except for some commits of one thread

Card ZOE-593. Goal 2 of the [specification](../spec/technical-specification.md).

**Verdict.** Goal 2 asks for a storage that is faster than `FileStorage`, ZEO and RelStorage in `zodbshootout`, cold, warm and hot. When the storages take turns, it holds against ZEO and against RelStorage, with history and without. When each one runs alone, some commits are a tie with RelStorage. Against `FileStorage` it holds in 17 of the 20 cells. The other three are the scenarios that commit records of 100 KB with one thread: there ZOE takes 1.04 to 1.14 times as long when the storages take turns. [Changes after these runs](#after-the-runs) make these commits faster after a pause and a tie without one. Commits like those of a Plone site, with a pause after each one, [win all 40 cells](#commits-like-those-of-a-plone-site) against the four rivals, and [a real Plone site](plone-against-the-other-storages.md) saves faster with several users. Two things stay open: the commits of 1 MB back to back with one thread are a tie with `FileStorage`, and the slowest commits of one thread can take longer on ZOE than on `FileStorage` or ZEO.

| Rival | Cells in all the rounds | Won | Undecided | Lost |
| --- | ---: | ---: | ---: | ---: |
| ZEO | 180 | 180 | 0 | 0 |
| RelStorage, with history | 180 | 178 | 2 | 0 |
| RelStorage, without history | 180 | 176 | 4 | 0 |
| `FileStorage` | 120 | 100 | 13 | 7 |

The 7 lost ones and 11 of the 13 undecided ones of `FileStorage` are the three cells above. In each undecided one of RelStorage, ZOE was ahead, by 1.12 times or more.

All the runs were on one machine (Intel Core Ultra 7 155H, one NVMe disk with encryption, Linux), at one commit of `main`, with CPython 3.13 and 3.14t. Read the ratios, not the times.

## How the runs compare

`just bench versus` and `just bench native`, three rounds of each on each interpreter. A round compares two storages in pairs of short batches that take turns. A cell is won when the 99 % confidence interval of the ratio is above 1 ([the rule](https://github.com/adeweb-be/ZOE/blob/main/bench/README.md#the-gate)). In the tables, a ratio is the time of the rival divided by the time of ZOE, so more than 1 is faster. Each entry is the geometric mean of the three rounds, on 3.13 and then on 3.14t. A star marks a cell that one round or more did not win.

`add` puts new objects and commits. `update` changes each object and commits. `read_cold` reads with no cache. `read_warm` changes the objects, commits and reads them back, so it is mostly a commit. `read_hot` reads from the cache of the storage.

A transaction holds 100 objects of 1 KB or 10 objects of 100 KB.

## Against FileStorage

ZOE in the process of the application, as `FileStorage` is.

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB |
| --- | ---: | ---: | ---: | ---: |
| `add` | 1.68 / 1.74 | 2.88 / 3.23 | 0.89\* / 0.90\* | 1.70 / 1.31 |
| `update` | 1.75 / 1.49 | 2.66 / 3.24\* | 0.88\* / 0.89\* | 1.62\* / 1.39 |
| `read_cold` | 2.43 / 2.08 | 3.60 / 2.99 | 1.31 / 1.32 | 1.77 / 1.30 |
| `read_warm` | 2.10 / 1.81 | 2.69 / 2.83 | 0.96\* / 0.95\* | 1.66 / 1.32 |
| `read_hot` | 2.73 / 2.83 | 2.15 / 2.78 | 1.53 / 1.58 | 1.58 / 1.72 |

- **The reads win everywhere**, by 1.3 to 3.6 times.
- **The commits of 1 KB records win**, by 1.5 to 3.2 times, and those of 100 KB win with 16 threads, by 1.3 to 1.7 times. Two of these cells have one undecided round of three.
- **The commits of 100 KB records with one thread lose.** See [after the runs](#after-the-runs).

## Against RelStorage

The native client of `zoe serve` against RelStorage on PostgreSQL 17, both servers on the same machine and disk.

With history:

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 16 processes, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB | 16 processes, 100 KB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `add` | 1.52 / 1.69 | 2.80 / 5.18 | 4.48 / 3.69 | 2.55 / 1.97 | 1.87 / 1.65 | 1.45 / 1.46 |
| `update` | 1.75 / 1.76 | 2.57 / 4.56 | 4.62 / 3.72 | 2.50 / 2.85 | 1.74 / 1.70 | 1.69 / 1.62 |
| `read_cold` | 1.68 / 1.75 | 3.76 / 10.02 | 1.75 / 1.82 | 1.76 / 1.70 | 4.52 / 7.74 | 2.89 / 2.82 |
| `read_warm` | 2.82 / 3.62 | 3.38 / 4.71 | 3.38 / 2.98 | 2.35 / 2.37 | 1.78 / 1.93 | 1.34\* / 1.39\* |
| `read_hot` | 2.23 / 2.11 | 1.80 / 9.66 | 1.99 / 2.02 | 1.14 / 1.20 | 1.09 / 7.17 | 1.13 / 1.22 |

Without history:

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 16 processes, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB | 16 processes, 100 KB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `add` | 1.47 / 1.64 | 2.41 / 3.94 | 3.20 / 3.90 | 2.70 / 2.11 | 1.32\* / 1.67 | 1.61 / 1.44 |
| `update` | 1.33 / 1.54 | 2.02 / 4.99 | 3.85 / 3.93 | 3.13 / 2.74 | 1.25 / 2.00 | 1.58 / 1.55 |
| `read_cold` | 1.94 / 1.74 | 3.78 / 9.83 | 1.66 / 1.65 | 1.72 / 1.70 | 4.44 / 7.59 | 2.89 / 2.98 |
| `read_warm` | 2.98 / 2.86 | 2.36 / 4.93 | 2.77 / 2.61 | 2.64 / 2.72 | 1.65 / 1.68 | 1.20\* / 1.28\* |
| `read_hot` | 2.09 / 2.22 | 1.65 / 10.95 | 1.98 / 1.99 | 1.15 / 1.13 | 1.13 / 6.21 | 1.14 / 1.16 |

- **The smallest leads are the hot reads of 100 KB**, 1.09 to 1.22 times where the threads do not wait for the GIL. Both storages then read a large record from a cache on the same machine.
- **The largest leads are the reads of 16 threads on 3.14t.** The driver `psycopg2` turns the GIL on there, so the threads of RelStorage wait for each other. ZOE runs without it.

## Against ZEO

The native client against `ZEO.ClientStorage`, each with its own server: the gate of phase 3 again. All 30 cells pass in each of the 6 runs.

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 16 processes, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB | 16 processes, 100 KB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `add` | 1.73 / 1.68 | 3.39 / 4.77 | 5.05 / 4.91 | 1.35 / 1.38 | 2.36 / 2.96 | 2.42 / 2.95 |
| `update` | 1.91 / 1.66 | 3.20 / 5.55 | 5.17 / 5.65 | 1.36 / 1.53 | 2.46 / 2.87 | 2.78 / 2.74 |
| `read_cold` | 4.00 / 4.16 | 3.33 / 8.58 | 4.37 / 4.40 | 1.43 / 1.27 | 3.40 / 3.80 | 2.14 / 2.42 |
| `read_warm` | 3.23 / 3.14 | 3.21 / 4.90 | 4.96 / 4.66 | 1.20 / 1.29 | 2.45 / 2.41 | 2.26 / 2.13 |
| `read_hot` | 1.87 / 2.27 | 21.88 / 20.05 | 1.74 / 2.57 | 2.48 / 1.69 | 22.74 / 9.10 | 2.02 / 1.78 |

## After the runs

Three changes came after the runs of the tables above: a large record takes no disk space for the unused end of its page, a large commit after a pause goes through the log, and the fold waits for a pause of the commits ([ADR 0056](../adr/0056-the-write-ahead-log.md)). These measures have the three changes and compare the commits of one thread with `FileStorage`. A ratio above 1 means that ZOE is faster, and the brackets hold the 95 % interval of a bootstrap.

With a pause of 50 ms between the commits, in turns:

| Commit | 3.13 | 3.14t |
| --- | ---: | ---: |
| 10 records of 100 KB | 1.31 [1.27 1.34] | 1.34 [1.31 1.37] |
| 1 record of 100 KB | 1.49 [1.46 1.58] | 1.52 [1.45 1.61] |

Without a pause, each storage alone in its process, in pairs of runs that follow each other. The runs of small commits start after the log has its full size:

| Commit | Time | 3.13 | 3.14t |
| --- | --- | ---: | ---: |
| 100 records of 1 KB | median | 1.40 [1.02 1.88] | 1.73 [1.29 2.50] |
| | mean | 1.04 [0.76 1.81] | 1.22 [0.97 2.44] |
| 10 records of 100 KB | median | 1.05 [0.92 1.19] | 0.93 [0.79 1.09] |
| | mean | 1.30 [0.86 1.87] | 0.89 [0.71 1.22] |

- **The commits of 1 MB back to back are a tie.** The page of 128 KiB of a record of 100 KB is not the cause of what they lost: a replay of the writes of 598 commits takes the same time in each layout, 0.97 to 1.02 of one append. The best layout can gain 1.03 to 1.10 times, so no change of the format is proposed ([#1341](https://github.com/adeweb-be/ZOE/issues/1341)). ZOE itself takes 1.3 to 1.5 ms for such a commit, mostly for the memory of new pages.
- **A large commit after a pause writes more**: 2.3 to 3.0 MB for 1 MB of records, first into the log and later into the tables, against 1.2 MB without a pause.
- **A typical small commit is faster, and the mean is not proven faster.** The interval of the mean holds 1 on both interpreters, and on 3.13 the ratio itself is close to 1. Some commits take more than five times as long as the others, mostly because they meet the sync of a slice of the fold. In a burst that the log can hold, the wait of the fold for a pause removes most of them: 5 in each 400 commits in the place of 32, measured on 3.13 only. Under a load that never pauses, they come back.
- **ZOE writes each small record twice**, into the log and into the tables: 386 to 408 KB for a commit of 100 KB of records, against 143 to 144 KB. With the time that the fold needs after a series counted too, ZOE and `FileStorage` take the same time (0.96). Only a store that keeps its records in the log for good would change this, and that is another format.

## Commits like those of a Plone site

`just bench save` changes the objects that a save of a page in Plone changes: about 135 objects of 1 KB at random places when the save updates the catalog itself (`save`), and about 30 when the catalog waits in a queue (`save-queued`). The store holds 100,000 objects. A random pause of 50 to 150 ms follows each commit. Each storage runs alone in its process, in 10 pairs of runs that follow each other. A cell is won when the 95 % interval of the ratio is above 1 for the median and for the mean.

The disk goes into its power saving state in the pauses, and a small write then takes three times as long. So each comparison with `FileStorage` ran twice: with the disk kept awake by small reads, and with the disk as it is.

`FileStorage` divided by `zoe`, median and then mean:

| Commit | Threads | Disk | 3.13 | 3.14t |
| --- | ---: | --- | ---: | ---: |
| `save` | 1 | awake | 1.60 / 1.57 | 1.77 / 1.53 |
| `save-queued` | 1 | awake | 1.92 / 1.75 | 2.19 / 2.02 |
| `save` | 16 | awake | 2.30 / 2.10 | 1.88 / 1.64 |
| `save-queued` | 16 | awake | 7.80 / 3.51 | 4.43 / 2.31 |
| `save` | 1 | as it is | 1.22† / 1.10† | 1.27 / 1.17 |
| `save-queued` | 1 | as it is | 1.34 / 1.32 | 1.43 / 1.39 |
| `save` | 16 | as it is | 2.39 / 1.92 | 2.01 / 1.62 |
| `save-queued` | 16 | as it is | 4.01† / 2.56† | 1.80† / 1.28† |

The slow commits of one thread, `FileStorage` divided by `zoe`, 95th and then 99th percentile:

| Commit | Disk | 3.13 | 3.14t |
| --- | --- | ---: | ---: |
| `save` | awake | 1.62 / 1.39 | 0.95 / 0.73 |
| `save-queued` | awake | 1.80 / 0.49 | 2.11 / 0.93 |
| `save` | as it is | 0.88 / 0.84 | 0.91 / 0.88 |
| `save-queued` | as it is | 1.23 / 1.35 | 1.25 / 1.34 |

RelStorage and ZEO divided by `zoe-native`, the disk awake, median and then mean:

| Commit | Threads | Python | RelStorage, with history | RelStorage, without history | ZEO |
| --- | ---: | --- | ---: | ---: | ---: |
| `save` | 1 | 3.13 | 2.22 / 1.99 | 1.47 / 1.49 | 1.98 / 1.56 |
| | | 3.14t | 2.06 / 1.76 | 1.43 / 1.32 | 2.12 / 1.82 |
| `save-queued` | 1 | 3.13 | 2.44 / 2.23 | 1.33 / 1.38 | 1.97 / 1.82 |
| | | 3.14t | 2.39 / 2.26 | 1.30 / 1.28 | 1.98 / 1.88 |
| `save` | 16 | 3.13 | 1.84 / 2.21 | 1.29† / 1.42† | 3.00 / 2.71 |
| | | 3.14t | 2.78 / 2.45 | 1.90 / 1.86 | 5.02 / 4.25 |
| `save-queued` | 16 | 3.13 | 2.89 / 2.32 | 2.06† / 1.71† | 7.96 / 3.93 |
| | | 3.14t | 3.46 / 2.43 | 2.35 / 1.59 | 6.64 / 3.88 |

A dagger marks a cell that ran again. Five of the 40 cells were undecided after 10 pairs, so each of them ran once more with 30 pairs. The rule was set before that run: its result stands and takes the place of the first one.

**ZOE wins the 40 cells.** The closest ones are `save` with one thread on 3.13 against `FileStorage` with the disk as it is (1.22 and 1.10), and `save-queued` with one thread on 3.14t against RelStorage without history (1.30 and 1.28).

The two servers were first compared with a client that sent each object of a commit to the server on its own. One cell stayed undecided then, `save` with 16 threads on 3.13 against RelStorage without history. The client now sends the small objects of a commit together ([#1374](https://github.com/adeweb-be/ZOE/pull/1374)), and the 24 cells of the servers ran again with it, all at one commit. The table holds these runs.

- **The slowest commits of one thread are not faster.** For `save` against `FileStorage`, three of the four 99th percentiles are behind, two of them beyond the interval, and on 3.13 with the disk as it is the 95th is too. `zoe` writes 1,370 KB for such a `save` and `FileStorage` 190 KB, because each record goes into the log and later into the tables. The pages go to the disk in slices, and 4 to 6 % of the commits meet the sync of a slice ([#1365](https://github.com/adeweb-be/ZOE/issues/1365)). The same shows against ZEO: `save` on 3.13 is behind in the 95th percentile, 0.75 [0.58 0.96], and in the 99th, 0.52 [0.38 0.70]. On 3.14t its 95th percentile is ahead, 1.38, and its 99th is not decided, 0.78 [0.53 1.15]. Against RelStorage no 95th or 99th percentile is behind beyond the interval, and with 16 threads each one is ahead or a tie.
- **Equal pauses give a wrong result.** The fold runs a fixed time after a commit. With a pause of 100 ms each time, its slices met many commits of a run or none, and two runs of the same build differed. So the pauses are random, and the same for both storages of a pair.
- The cells of 1 KB in the other tables hold records of about 2.8 KB: `zodbshootout` makes its data in whole chunks of that size and cuts none. The objects of these two cells hold 1 KB.

## Each storage alone

The storages of a pair take turns with no pause, so the work that one does after its commits slows the next batch of the other. As a check, each storage also ran alone in its process, in random order, 6 rounds on each interpreter. The ratio is that of the medians of the rounds, on 3.13 and then on 3.14t.

`FileStorage` divided by `zoe`:

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB |
| --- | ---: | ---: | ---: | ---: |
| `add` | 1.62 / 2.20 | 2.08 / 1.29 | 0.47 / 0.79 | 0.70 / 1.36 |
| `update` | 1.49 / 1.71 | 1.57 / 1.18 | 0.53 / 0.83 | 0.99 / 1.15 |
| `read_cold` | 2.19 / 2.15 | 2.89 / 2.58 | 1.25 / 1.36 | 1.80 / 1.51 |
| `read_warm` | 2.29 / 2.07 | 1.49 / 1.91 | 0.66 / 0.74 | 1.08 / 1.28 |
| `read_hot` | 2.78 / 2.58 | 2.01 / 2.75 | 1.56 / 1.84 | 1.89 / 1.93 |

RelStorage without history divided by `zoe-native`:

| Scenario | 1 thread, 1 KB | 16 threads, 1 KB | 1 thread, 100 KB | 16 threads, 100 KB |
| --- | ---: | ---: | ---: | ---: |
| `add` | 1.07 / 1.62 | 2.14 / 3.07 | 4.01 / 3.38 | 1.17 / 0.99 |
| `update` | 1.02 / 1.32 | 1.53 / 3.09 | 3.72 / 4.08 | 0.92 / 1.05 |
| `read_cold` | 2.99 / 3.24 | 3.76 / 10.13 | 2.08 / 2.06 | 4.67 / 8.40 |
| `read_warm` | 3.99 / 4.50 | 2.05 / 3.47 | 2.69 / 3.20 | 1.58 / 1.96 |
| `read_hot` | 2.20 / 2.09 | 1.99 / 14.37 | 1.10 / 1.21 | 1.12 / 14.26 |

- **The reads agree**: ZOE wins each `read_cold` and `read_hot` in both ways to measure.
- **The large commits of one thread do not lose as much as this table says.** The runs of the two storages did not follow each other, so they often met the disk in its two states. In runs that follow each other, with the changes above, these commits are a tie.
- **In the pairs, work that ZOE does after its commits can fall into the time of the other storage.** So `just bench versus` is kind to ZOE in the commits, more so since the fold waits for a pause.
- **Some commits that win in the pairs are close to a tie here**: against `FileStorage`, 100 KB with 16 threads on 3.13 (`add` 0.70, `update` 0.99); against RelStorage, 1 KB with one thread on 3.13 (1.07 and 1.02) and 100 KB with 16 threads (0.92 to 1.17). Single runs of these cells differ by a factor of 2 and more, so neither way gives a firm number.

## What the comparison got wrong at first

Four faults of the method moved the results. The numbers above are without them.

- **ZOE ran without its reader.** `zoe.plone` installs `zoe.reader`, which makes the objects of a record in Rust. Without it, the hot reads of 1 KB are a tie with RelStorage where a process has one thread (0.87 to 1.13). An application that uses ZODB without Plone gets it with `zoe.reader.install(db)`.
- **RelStorage ran with its default cache**, 10 MB and no record above 16 KB. Its hot reads went to PostgreSQL, and ZOE seemed 5 to 33 times faster. Now the cache holds each record.
- **The memory allocator took turns too.** On 3.13, the C library gave the memory of large records back to the system and took it again, or did not, by chance. Hot reads of 100 KB took one of two times. The workers of both storages now keep their memory.
- **PostgreSQL ran behind the published port of a container**, which added 16 µs to each request. With one thread on 3.13, ZOE led the cold reads of 1 KB by 2.5 times, and by 1.7 times without it. PostgreSQL now runs on the network of the host, as `zoe serve` does.

## Limits

- One machine, one disk, small stores that fit in memory. No run used a real network.
- **The disk changes its state.** The same commit takes 6 or 30 ms, for minutes at a time. Two builds that do the same work differed by up to 1.65 in ten alternating rounds. So a ratio of commits near 1 says little, and the bytes and flushes say more.
- PostgreSQL ran with its default settings and with `fsync` on. A larger `shared_buffers` or a tuned server was not measured.
- zodbshootout writes shuffled words, which compress well. `zoe serve` compresses its records by default, and `zoe` in-process does not. So data that does not compress can lower the leads of the native client in the commits of 100 KB.
- zodbshootout is not a Plone site. [A Plone site on each storage](plone-against-the-other-storages.md) has the times of whole requests.
- The commits like those of a Plone site ran against RelStorage and ZEO with the disk kept awake only.
- These runs are not in the published set yet.
