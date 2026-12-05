# E3 transaction engine — report

One C++ file `txn.cpp` (~1300 lines), built by `build.sh` (`g++ -O3 -march=native -std=c++17 -pthread`).
Standard library, POSIX and the SSE4.2 CRC32 intrinsic only.

## Data structures (all in `MAP_SHARED` files under `db_dir`)

| file | content |
|---|---|
| `customer`, `customer_mut` | sorted by key. Immutable part: key, nation, heap offset and lengths of the text segments. Mutable part: `c_acctbal` in cents, head of the CO bucket chain. 32 + 16 bytes |
| `orders`, `orders_mut` | sorted by key; new orders are appended, and because their keys are the dense sequence `max+1, max+2, …` the array stays sorted. 64-byte record (key, custkey, total, date, lineitem range, customer index, …) plus a 2-byte mutable part (`o_orderstatus`, deleted flag) |
| `lineitem`, `lineitem_shipdate`, `lineitem_status` | grouped by order and sorted by linenumber, so an order's lines are the contiguous range `[lstart, lstart+lcount)`. 80-byte immutable record; the two columns SHIP changes sit in separate 4-byte and 1-byte arrays |
| `heap` | text columns as raw `.tbl` byte runs (`name\|address`, `priority\|clerk`, `shipinstruct\|shipmode\|comment`, …) |
| `cust_index`, `order_index` | open-addressing hash tables (key → row index) for the initially loaded keys; static after load |
| `co_buckets` | for each customer, a chain of 128-byte buckets holding 7 `(orderkey, orderdate)` entries each. CO scans about 3 buckets and keeps a top-k |
| `meta` | counts, the NewOrder sequence base, hash sizes, the logged counters (rows/heap/buckets used, *L*), checkpoint sequence number |
| `wal` | redo ring (256 KB in default mode, 64 MB with `--fsync`) |

- Money is stored as int64 cents.
- Dates are stored as `YYYYMMDD` integers, which sort in the same order as the text the reference compares.
- Integers are re-printed from their parsed values, as the reference does.
- New orders need no index: a key `≥ base` maps to row `n_orders0 + key − base`.
- DEL only sets the deleted flag and removes the order's CO entry. The dump skips deleted orders and their lines.
- The mutable columns are kept apart so that random updates dirty only a few page-cache pages (see Measurements).

## Log, commit, recovery

* **Write set.** Each transaction runs against the committed state and produces a list of physical
  `(file, offset, bytes)` after-images. Example: PAY writes 8 bytes of `c_acctbal` and 8 bytes of `L`. NO writes the
  appended order, lines and text, the CO entry, the customer and the counters. Nothing is changed in place yet.
* **Commit.** Append a record `[magic|crc32c|seq|len|nent|flags|payload]` to the `wal` ring, which is a `MAP_SHARED`
  mapping. The payload and the rest of the header are written first, then a single 8-byte store of `magic|crc`.
  With `--fsync`, an `fdatasync(wal)` follows.
  Only after that is the write set applied in place (memcpy into the data mappings) and the result line buffered.
  So every commit is in the files "as far as the OS is concerned" before the next transaction starts. In default
  mode a commit costs no system call.
* **L** (reported by `info`) is an ordinary logged field in `meta`. Every state-changing transaction writes
  `L = its line number` as part of its write set. The first record of a `run` sets `L = 0` (when it is not already 0).
* **Recovery** runs at the start of `run`, `dump` and `info`. It scans the ring from offset 0 and replays every record
  whose `seq` is exactly `ckpt_seq+1, +2, …` and whose CRC is valid. It stops at the first record that fails either
  check.
  - Replaying physical after-images is idempotent, so replaying an already (partly) applied record is harmless, and so
    is a crash during recovery.
  - Recovery does not change the ring. The next writer appends behind the last valid record.
* **Checkpoint** happens when the ring is full, and at the end of a default-mode run.
  - With `--fsync`, or if a replayed record came from an `--fsync` run, it first runs `fdatasync` on all data files.
  - It then stores `ckpt_seq` and restarts the ring at offset 0.
  - Stale records left in the ring have smaller sequence numbers and are never replayed.

**Atomicity under SIGKILL.**
- A transaction's in-place writes start only after its record is complete.
- So after a SIGKILL at any instant, all records up to some seq are fully written. A torn last record can exist, but
  it fails the CRC or seq check.
- The data files hold the effects of those records, possibly with the last one partly applied. Replay completes it.
- The state after recovery is therefore exactly lines 1..L.
- Compiler barriers order the commit store. x86 TSO gives the prefix-of-stores property that a SIGKILL observes.

**Atomicity under power loss with `--fsync`.** This is the classic redo-WAL argument (no-undo/redo, idempotent
physical redo):
- Records are durable before their writes reach the data pages, because the writes are applied after the
  `fdatasync`.
- The data pages are made durable before a checkpoint lets the ring be reused.
- Torn records fail the CRC.

## Execution and load

* **`run`** executes the stream serially, in order, on one thread.
  - A software-prefetch pipeline looks 12 lines ahead: hash slot → record → lineitem range or CO bucket. It only
    issues prefetches based on the committed state and never affects results.
  - Output is buffered (1 MB) in default mode and flushed after every line with `--fsync`.
* **`load`** uses 16 threads:
  1. Parse the three files through mmap.
  2. Sort customers and orders by key. The sort is skipped when a check shows the input is already sorted.
  3. Map each lineitem to its order through the hash index and counting-sort lineitems by order.
  4. Insertion-sort each order's lines by linenumber.
  5. Copy the text into the heap in dump order.
  6. Build the CO buckets.

  `load` does not fsync at the end; it leaves its data to normal writeback (see below).
* **`dump`**: 16 threads format chunks, which are written out in order.

## Measurements (SF1; Ryzen 9 9950X3D shared with other agents; HDD-backed ext4)

| | |
|---|---|
| dev stream 100k | results identical, dump sha256 identical (`37c88508…`) |
| `load` SF1 | 0.48–0.63 s wall (2.4 s user, 3.4 s sys over 16 threads); peak RSS 2.7 GB, mostly mapped file pages (≈ 8 GB estimated at 3× SF1) |
| `db_dir` size | 1.1 GB after load, 1.2 GB after a 1M stream (`du`; the files are sparse beyond the used part) |
| `run` 1M stream (seed 7), whole process | **best 0.497 s** (three runs: 0.497 / 0.514 / 0.515 s; user 0.40 s, sys 0.09–0.11 s, ~35k minor faults), about 2.0 M txn/s |
| `run` on an empty stream (start-up / recovery) | 0.001–0.004 s |
| steady state | ≈ 0.50 s per 1M |
| 1M stream split by transaction type | NO 300k: 0.21 s, OS 250k: 0.11 s, SHIP 100k: 0.044 s, CO 100k: 0.035 s, DEL 50k: 0.033 s, PAY 200k: 0.016 s |
| `--fsync` | one `fdatasync` of the wal per state-changing transaction. 2,000 stream lines (1,286 commits) took 1.76 s: ≈ 1.4 ms per commit on this HDD (~730 commits/s, ~1,100 txn/s at this mix). The first commit after a large `load` can take seconds, because the ext4 journal commit flushes the load's dirty data |
| `dump` SF1 | ~1.8 s |

**Wall-clock caveat.** The same 1M run took 3.7–4.5 s when the machine had 5–7 GB of dirty page cache (from other
agents, and from my own crash tests copying the 1 GB reference DB).
- CPU time stayed at 0.5–0.8 s. The rest was `balance_dirty_pages` throttling the page faults that dirty new pages;
  it shows up as voluntary context switches.
- Any engine that writes ~150 MB per 1M transactions into an HDD-backed page cache is exposed to this.
- Keeping mutable columns apart and shrinking the ring cut minor faults from 92k to 35k per 1M transactions. The ones
  left are mostly the appended rows of ~300k NewOrders.

## Correctness and crash testing done

* **Dev stream:** results and dump identical. The dump right after load equals the sorted input files (sha256 match).
* **Shuffled input** (`shuf` of all three SF1 files): the post-load dump and the dev-stream results and dump are
  identical.
* **Synthetic dataset**, compared with `ref.py` and identical on load dump, on two consecutive 20k streams (results,
  final dump, info). It contains:
  - sparse 40-bit keys and leading-zero integers;
  - UTF-8 text and negative money;
  - customers without orders and orders without lines;
  - non-contiguous linenumbers up to 39;
  - rows in shuffled order.
* **SF1, two consecutive 1M runs** of the same stream against `ref.py` (orders grow from 1.5M to 2.1M; tests the
  growth paths): results of both runs, `info` and the final dump are all identical.
* **`crash.py`:** all OK.
  - dev stream, default mode, killed at 1, 30, 70 and 120 ms;
  - dev stream, `--fsync`, killed at 50 and 600 ms;
  - 1M stream, killed at 420 ms (L = 873,977 of 1M; "very late").
* **Own stress test** (`work/stress.py`) on a 600k stream against a small dataset, which exercises file growth and
  remapping.
  - Each kill is checked for: info ≥ last acknowledged write; printed lines identical; dump identical to an
    uninterrupted run of lines 1..L.
  - 40 % of kills are followed by a second kill of a run that is in the middle of recovering.
  - Default mode: 40 random kill points (0–250 ms, half of them in the first 5 ms), 40/40 OK.
  - `--fsync`: 10/10 OK.

## Assumptions beyond the spec, and how they are guarded

* **Dates are `DDDD-DD-DD`** (DATA.md / TXN_SPEC.md). Checked on every parse; otherwise `txn` exits with an error.
  They are stored as `YYYYMMDD`, which reproduces the exact bytes.
* **`CHAR(1)` columns are one byte** (`o_orderstatus`, `l_returnflag`, `l_linestatus`; DATA.md). Checked at load.
* **Primary keys are unique and foreign keys valid** (DATA.md). Duplicate keys and dangling order or lineitem
  references are detected at load (error exit).
* **Row counts stay below 2^32** (32-bit row indexes). Checked at load and on every append.
* **INTEGER columns fit int32.** Checked at load. Money fits in int64 cents (13 integer digits are guaranteed).
* **Nothing is assumed about row order, key density, key ranges or counts:**
  - rows are sorted unless the input is already sorted;
  - keys go through hash tables sized from the actual counts;
  - all files grow on demand (ftruncate + mremap).
* **`CO` with k outside 1..16** takes a general path: a full sort, with negative k meaning no limit, as in SQLite.
* **`info` after a run killed before its first record** reports the previous run's L. This cannot be told apart from
  the run never having started. The crash harness always starts from a fresh load, where this value is 0.

## What did not help, or was not done

* **Prefetch distance variations** (8, 16 and 24 lines ahead) were within noise of the chosen 12. The pipeline itself
  gives about 20 % (0.63 → 0.50 s).
* **Removing the CRC or the ring copy** changes nothing measurable. NO parsing (~0.2 µs per NO) is the largest single
  CPU cost left.
* **`fdatasync` at the end of `load`** (a durable load) would add ~7–10 s on this HDD. `load` leaves its data to
  normal writeback instead, which survives SIGKILL just like default-mode commits.
