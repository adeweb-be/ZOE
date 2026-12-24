# Finding: ZOE is faster than ZEO and RelStorage, and than FileStorage except for large commits of one thread

Card ZOE-593. Goal 2 of the [specification](../spec/technical-specification.md).

**Verdict.** Goal 2 asks for a storage that is faster than `FileStorage`, ZEO and RelStorage in `zodbshootout`, cold, warm and hot. When the storages take turns, it holds against ZEO and against RelStorage, with history and without. When each one runs alone, some commits are a tie with RelStorage. Against `FileStorage` it holds in 17 of the 20 cells. The other three are the scenarios that commit records of 100 KB with one thread: there ZOE takes 1.04 to 1.14 times as long when the storages take turns, and 1.2 to 2.1 times as long when each one runs alone. So goal 2 is not met yet. The cause is known, and the fix waits for a decision.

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
- **The commits of 100 KB records with one thread lose.** See [what ZOE still loses](#what-zoe-still-loses).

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

## What ZOE still loses

**Commits of 100 KB records with one thread, against `FileStorage`.** Each storage alone, the commits also lose by more than the table above shows: 0.47 to 0.83 of the speed of `FileStorage` by the median time.

- **The cause is the bytes and the flushes.** For each commit of 1 MB, `zoe` writes 1.4 to 1.5 MB with 1.1 to 1.4 flushes of the disk, and `FileStorage` 1.0 to 1.1 MB with 1.0 to 1.1. A record of 100 KB takes a page of 128 KiB in the tables, and the tables also write their own pages.
- **What helped already.** A series of large commits wrote each record twice, into the log and into the tables. This is fixed, and took the bytes down from 2.0 to 2.5 MB.
- **What is open.** A single large commit after a pause is faster through the log, which needs one flush of space that exists already. This changes a rule of [ADR 0056](../adr/0056-the-write-ahead-log.md), so it waits for a decision ([#1345](https://github.com/adeweb-be/ZOE/issues/1345)). Commits back to back stay behind with it ([#1341](https://github.com/adeweb-be/ZOE/issues/1341)).

**The mean time of small commits, against `FileStorage`.** The cells of 1 KB are won by the typical commit. A long series with one thread also has rare commits that take more than five times as long. They hold 13 to 49 % of the time, and the mean over 10 seconds goes from 0.69 to 1.92 times the speed of `FileStorage`, 1.17 in the median of 8 pairs of runs. ZOE writes 335 to 399 KB for a commit of 100 KB of records, first into the log and then into the tables, and `FileStorage` 143 to 145 KB. In a traced run, a long commit waits for the sync of its own log entry. In three such runs, 42 to 46 % of the long commits came during a sync of the tables, and 6 to 7 % of the others. What slows the rest is not known. A rule that compares short batches does not show this ([#1355](https://github.com/adeweb-be/ZOE/issues/1355)).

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
- **The large commits of one thread lose more** against `FileStorage` than in the pairs. In the pairs, work that ZOE does after its commits can fall into the time of the other storage.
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
- zodbshootout is not a Plone site. [Where ZOE helps a Plone site](plone-end-to-end.md) has the times of whole requests, against ZEO.
- These runs are not in the published set yet.
