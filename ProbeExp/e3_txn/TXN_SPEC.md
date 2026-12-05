# E3 transaction workload — specification

The database holds three TPC-H tables: `customer`, `orders`, `lineitem` (schema and raw `.tbl` format: `$P/pilot/DATA.md`;
the other five tables are not part of this workload). Money columns are `DECIMAL(15,2)`; all arithmetic on them is exact.

## Commands an implementation provides (`./txn`)

| command | meaning |
|---|---|
| `./txn load <csv_dir> <db_dir>` | create the database in `db_dir` (does not exist beforehand) from `customer.tbl`, `orders.tbl`, `lineitem.tbl` in `csv_dir` (other files there are ignored) |
| `./txn run <db_dir> <stream_file> [--fsync]` | execute every transaction of the stream, in order; print one result line per stream line to stdout; exit 0 |
| `./txn dump <db_dir>` | print the current state, canonical format below |
| `./txn info <db_dir>` | print one integer *L*: the stream line number (1-based) of the last committed state-changing transaction of the most recent `run` (0 if none) |

The database persists between commands: `run` twice applies both streams. `run`, `dump` and `info` must work after the
previous process was killed at an arbitrary instant (with SIGKILL), recovering first if necessary.

## Stream format (one transaction per line, fields separated by `|`)

| line | transaction |
|---|---|
| `NO\|custkey\|orderdate\|orderpriority\|clerk\|items` | NewOrder. `items` = 1–7 items separated by `;`, each `partkey,suppkey,quantity,extendedprice,discount,tax,shipdate,shipmode` |
| `PAY\|custkey\|amount` | Payment |
| `OS\|orderkey` | OrderStatus (read-only) |
| `SHIP\|orderkey\|date` | Ship |
| `DEL\|orderkey` | Delete order |
| `CO\|custkey\|k` | CustomerOrders (read-only), 1 ≤ k ≤ 10 |

Numbers are spelled as in the `.tbl` files (decimals with exactly two fractional digits, dates `YYYY-MM-DD`).
Strings never contain `|`, `;`, `,` or line breaks. Keys may refer to rows that do not exist.

## Semantics (each line is one atomic transaction; the authoritative definition is the SQLite reference `harness/ref.py`)

- **NO**: if no customer `custkey` exists → result `NOCUST`, no change. Otherwise the new order key is taken from a
  sequence that starts at `max(o_orderkey) + 1` of the initially loaded data and advances by 1 per successful NewOrder.
  Insert the order `(key, custkey, 'O', total, orderdate, orderpriority, clerk, 0, 'new order')` where `total` = sum of
  the items' `extendedprice`; insert item *i* (1-based) as lineitem `(key, partkey, suppkey, i, quantity, extendedprice,
  discount, tax, 'N', 'O', shipdate, shipdate, shipdate, 'NONE', shipmode, 'new line')`; then
  `c_acctbal -= total` for the customer. Result `NO|<key>|<total>`.
- **PAY**: if no such customer → `NOCUST`. Else `c_acctbal += amount`; result `PAY|<new c_acctbal>`.
- **OS**: if no such order → `NOTFOUND`. Else `OS|o_custkey|o_orderstatus|o_totalprice|o_orderdate|n|q|s` with
  n = number of its lineitems, q = sum of their `l_quantity` (0.00 if none), s = max `l_shipdate` (empty if none).
- **SHIP**: if no such order → `NOTFOUND`. Else every lineitem of the order with `l_linestatus='O'` gets
  `l_linestatus='F'`, `l_shipdate=date`; then the order gets `o_orderstatus='F'`. Result `SHIP|<number of lineitems changed>`.
- **DEL**: if no such order → `NOTFOUND`. Else delete its lineitems and the order, and refund the customer:
  `c_acctbal += o_totalprice`. Result `DEL|<number of lineitems deleted>`.
- **CO**: the keys of the customer's most recent orders, `ORDER BY o_orderdate DESC, o_orderkey DESC LIMIT k`.
  Result `CO|<count>|<key1>,<key2>,...` (`CO|0|` if none; an unknown customer simply has none).

Money in results is printed like the `.tbl` files (`-12.50`, `0.00`, `173665.47`).

## Durability and isolation

- Execution must be equivalent to running the transactions serially in stream order.
- A *state-changing* transaction (successful NO/PAY/SHIP/DEL) is **committed** when all its effects are in files under
  `db_dir` as far as the OS is concerned — written with `write`/`pwrite`, or stored into a `MAP_SHARED` file mapping.
  This survives a crash of the process (SIGKILL), not a power loss. It is the guarantee SQLite gives in WAL mode with
  `synchronous=NORMAL`.
- With `--fsync`, commit additionally requires `fdatasync`/`fsync`/`msync(MS_SYNC)` of what it wrote (survives power loss).
- Each state-changing transaction must be committed **before the next transaction starts** (no group commit: the client
  waits for every commit), and before its result line is written to stdout.
- **Atomicity**: after a crash at any instant, recovery must produce exactly the state after stream lines 1..L for the
  L that `info` reports, with L ≥ every state-changing transaction whose result line had been printed.

## Canonical dump (`./txn dump`)

```
# customer
<all customer rows, .tbl spelling, ascending c_custkey>
# orders
<all orders rows, .tbl spelling, ascending o_orderkey>
# lineitem
<all lineitem rows, .tbl spelling, ascending (l_orderkey, l_linenumber)>
```
Right after `load`, the dump is therefore the three input files (sorted by key) with the header lines.

## Harness (`$P/ProbeExp/e3_txn/harness/`)
- `gen_stream.py <csv_dir> <n> <seed>` — generates a stream (mix: NO 30%, PAY 20%, OS 25%, SHIP 10%, DEL 5%, CO 10%;
  about 1% unknown customers and 3% unknown orders).
- `ref.py load|run|dump` — the SQLite reference (slow, about 50k transactions/s; it is the oracle, not the competitor).
- `cache/ref_sf1.db` — reference database already loaded from SF1. Copy it before running `ref.py run` on it, never modify it.
- `dev/stream_100k.txt`, `dev/expected_results_100k.txt`, `dev/expected_dump_100k.sha256` — a development stream on SF1,
  its expected results, and the sha256 of the expected `dump` after it.
- `crash.py <impl_dir> <csv_dir> <stream> <ref_db> <kill_after_ms> <work_dir> [--fsync] [--rest N]` — kills `run` after
  the given time and checks recovery (results printed before the kill, `info`, `dump`, and continuing afterwards).
  Takes about a minute per kill point.
