# AgentDB store — CATALOG (read this before writing a query program)

A store is a directory produced by `./load <csv_dir> <store_dir> <threads>` from the 8 TPC-H-schema tables of DATA.md.
It is **read-only, columnar, uncompressed, mmap-able**: every column is one or two flat arrays you can scan
directly with SIMD from any number of threads. Include `store.h` (header-only, C++17, POSIX) to open it.

Everything below marked **(fact)** is *verified on the data while loading* and recorded per store. Another
store (other scale factor, shuffled input, ...) has its own values: **read facts at run time and take a fast path
only if the fact holds**. Things marked **(always)** are properties of the store format and hold for every store.

---------------------------------------------------------------------------------------------------------------
## 1. Quick start

```cpp
#include "store.h"                       // -I<dir containing store.h>
adb::Store st(argv[1]);                  // parses <store>/catalog.txt and mmaps every file (MAP_SHARED, read-only)
const adb::Table&  L  = st.table("lineitem");
const adb::Column& q  = L.col("l_quantity");          // DECIMAL -> exact int64 hundredths, stored narrow
if (q.width == 2) { const int16_t* v = q.data<int16_t>(); /* fast path: v[i] == quantity*100 */ }
else              { std::vector<int64_t> buf(L.block_rows); q.decode(0, n, buf.data()); /* generic */ }
int32_t d = adb::date("1995-03-15");     // dates are int32 days since 1970-01-01
```
`adb::Store` is immutable after construction; share one instance across all threads. Construction takes < 1 ms
(~150 `mmap` calls, no data is read). Build line used for the examples:
`g++ -O3 -march=native -std=c++17 -pthread -I<agent_dir> q.cpp`. A complete multi-threaded example with zone-map
skipping is `examples/q6.cpp` (TPC-H Q6; SF1 answer 123141078.2283 in ~1 ms at 32 threads).

---------------------------------------------------------------------------------------------------------------
## 2. Physical layout (always)

```
<store>/catalog.txt                 text manifest (one record per line, `key=value` fields, see §7)
<store>/<table>/<column>.v          values: fixed-width little-endian array, or string bytes
<store>/<table>/<column>.o          string offsets (enc=str only), n+1 entries
<store>/<table>/<column>.d          dictionary (enc=dict only)
<store>/<table>/<column>.z          zone map: int64 pairs (min,max) per block of `block_rows` rows
<store>/<table>/exceptions.txt      only if some numeric value had a non-canonical spelling (dump only, §6)
```
* Row `i` of every column of a table is the same logical row (row-aligned columns). Row ids are `int64_t`
  in the API; every table has fewer than 2^31 rows (`int32` row ids are used for references).
* `block_rows` = 16384 for every table (`Table::block_rows`). Block `b` = rows `[b*16384, min(n,(b+1)*16384))`.
* Files are plain arrays starting at offset 0 (mmap gives page alignment). No headers except in `.d`.

### Column encodings (`Column::enc`, `Column::width`)

| SQL type | enc | storage | how to read |
|---|---|---|---|
| INTEGER, BIGINT | `Int` | signed little-endian ints, `width` ∈ {1,2,4,8} bytes = narrowest type holding [min,max] **(fact)** | `data<int8_t/int16_t/int32_t/int64_t>()`, `decode()`, `get(i)` |
| DECIMAL(15,2) | `Int` | exact value × 100 (hundredths) as signed int, narrowest width **(fact)**. `17.00`→1700, `-0.04`→-4 | same as Int; `scale=2` |
| DATE | `Int` | days since 1970-01-01 (proleptic Gregorian; 1970-01-01 = 0), narrowest width **(fact)** — 2 bytes on TPC-H data | same as Int; `adb::date("YYYY-MM-DD")`, `adb::civil_from_days`, `adb::year_of` |
| CHAR(1) | `Char1` | 1 raw byte per row (`'R'`, `'F'`, ...) (always) | `data<char>()` or `data<uint8_t>()` |
| CHAR/VARCHAR, few distinct values | `Dict` | `uint8_t` codes (`width`=1, ≤256 entries) or `uint16_t` codes (`width`=2) + dictionary **sorted by bytes** | `data<uint8_t/uint16_t>()`, `dict_value(code)`, `dict_find(s)`, `dict_match(pred)` |
| CHAR/VARCHAR, all values same length | `FixStr` | `n*width` bytes, row i at `values + i*width` (`width` = the common length) | `str(i)` or pointer arithmetic |
| CHAR/VARCHAR, otherwise | `Str` | `.o`: `uint32_t` (`width`=4) or `uint64_t` (`width`=8) offsets, n+1 entries; `.v`: concatenated bytes, no terminators | `str(i)`; raw: `bytes + off[i]`, length `off[i+1]-off[i]` |

Which encoding/width a column gets is decided **per store** from the data (the rules: Int width = narrowest signed
type containing [min,max]; a string column becomes `Dict` iff it has ≤ 65535 distinct values and
distinct×2 ≤ rows; otherwise `FixStr` iff all lengths are equal; otherwise `Str`; offsets are 4 bytes iff total
bytes < 2^32). Your program should check `enc`/`width` and keep a generic fallback (`decode()`, `get()`,
`str()`) — on TPC-H-generated data up to SF10 the encodings in §8 are what you get, but integer `width`s grow with
scale (e.g. `l_suppkey` is 2 bytes at SF1–3 and 4 bytes from SF4 on); beyond SF≈65 `o_clerk` exceeds 65535
distinct values and becomes `FixStr`.

* Dictionary codes are assigned in **byte-wise sorted order of the strings** (memcmp, shorter prefix first, i.e.
  `std::string_view` `<`) **(always)**, so `code_a < code_b ⇔ str_a < str_b`: ORDER BY / MIN / MAX / range
  predicates on dict columns can work on codes. Equality: `int64_t c = col.dict_find("BUILDING")` (-1 = value
  absent → predicate is false for all rows). LIKE / IN / any predicate: `auto ok = col.dict_match(pred)` evaluates it
  once per dictionary entry → `std::vector<uint8_t>` indexed by code. `dict_n` = number of entries = `ndv`.
* `.d` file layout: `uint32 count; uint32 off[count+1]; bytes` (entry c = `bytes[off[c], off[c+1])`).
* Strings are raw UTF-8 bytes exactly as in the input (no padding, no terminator). `min_len`/`max_len` are the
  observed byte-length range **(fact)**, `decl_len` the declared n.
* Integer arithmetic on decimals is exact: `sum(l_extendedprice*(1-l_discount))` = Σ `ep*(100-disc)` in units of
  1/10000; use `__int128` or int64 (int64 suffices for SF ≤ ~1000 for this sum: max ep 1.05e7 × 100 × 6e6 rows/SF).

---------------------------------------------------------------------------------------------------------------
## 3. Row order and join structures (created by the loader, recorded as facts)

The loader **reorders rows**; the order does not depend on the input order (a shuffled input produces a
byte-identical store). Table fact `order` names the sort key, `order_created=1` means the loader had to reorder.

| table | row order (fact `order`) | consequences |
|---|---|---|
| region, nation, supplier, customer, part | primary key ascending | `pk_dense=1` ⇒ row of key k is `k - pk_base` (no lookup) |
| partsupp | `ps_partkey_row, ps_suppkey` (= by part, then supplier key) | each part's partsupp rows are contiguous: `part.ps_offsets` |
| orders | `o_orderdate, o_orderkey` ascending | `o_orderdate` is sorted: binary-search any date range → contiguous row range |
| lineitem | `l_orderkey_row, l_linenumber`, i.e. **same order as orders**; lineitems of one order are contiguous | `orders.li_offsets` CSR; lineitem is clustered by order date → zone maps on all 3 l_*date columns are tight |

### 3.1 Resolved foreign keys: `rowid` columns (int32, always width 4)
For every foreign key the loader stores the **row number of the referenced row** in the referenced table, in a
column of `kind == "rowid"` (`Sql::RowId`, `enc=Int`, `width=4`, read with `data<int32_t>()`), row-aligned with
the referencing table:

| table | rowid column | = row in | of FK |
|---|---|---|---|
| nation | `n_regionkey_row` | region | n_regionkey |
| supplier | `s_nationkey_row` | nation | s_nationkey |
| customer | `c_nationkey_row` | nation | c_nationkey |
| partsupp | `ps_partkey_row`, `ps_suppkey_row` | part, supplier | ps_partkey, ps_suppkey |
| orders | `o_custkey_row` | customer | o_custkey |
| lineitem | `l_orderkey_row`, `l_partkey_row`, `l_suppkey_row` | orders, part, supplier | l_orderkey, l_partkey, l_suppkey |
| lineitem | `l_partsupp_row` | partsupp | (l_partkey, l_suppkey) |

Fact `fk_valid.<fk>` (e.g. `fk_valid.l_orderkey`, `fk_valid.l_partkey,l_suppkey`) = 1 iff **every** row resolved;
unresolved rows (only possible on data violating DATA.md) hold -1. Fact `fk_rowid.<fk>` names the rowid column.
So a join `lineitem ⋈ orders` is just `o_col[l_orderkey_row[i]]` — no hash table. Rowid columns have the usual
`min/max/ndv/sorted` stats and zone maps; `l_orderkey_row` is sorted (`sorted=1`) because of the row order.

### 3.2 CSR offsets (`kind == "aux"`, `Sql::Offsets`, int32, always width 4, `n = parent rows + 1`)
* `orders.li_offsets`: lineitem rows of orders row `r` are `[li_offsets[r], li_offsets[r+1])` (fact
  `orders.li_offsets=1` iff every lineitem belongs to an order — then `li_offsets[n_orders] == lineitem.rows`).
  Rows inside one order are sorted by `l_linenumber`.
* `part.ps_offsets`: partsupp rows of part row `p` are `[ps_offsets[p], ps_offsets[p+1])`, sorted by
  `ps_suppkey` (fact `part.ps_offsets=1` iff every partsupp row has its part).
* Both arrays are non-decreasing; order rows with no lineitem have an empty range.

### 3.3 Primary keys
* `pk` = key column list, `pk_unique` = 1 iff verified unique.
* `pk_dense=1` and `pk_base=b`: key of row i is exactly `b + i` (table sorted by a gap-free key). On TPC-H data:
  region/nation (base 0), supplier/customer/part (base 1). Then `row = key - pk_base`; e.g. part row of
  `l_partkey` is `l_partkey - 1` — identical to `l_partkey_row`.
* orders: `o_orderkey` is unique but neither sorted nor dense (TPC-H keys are sparse). To find an order by key,
  prefer `l_orderkey_row`/`li_offsets`; for literal keys build a small hash or scan `o_orderkey`.
* lineitem: PK `(l_orderkey, l_linenumber)` unique; inside an order range `l_linenumber` is strictly increasing.
* partsupp: PK `(ps_partkey, ps_suppkey)` unique; inside a part range `ps_suppkey` is strictly increasing.

### 3.4 Date-correlation facts (lineitem; present iff every lineitem has its order)
`spread.<a>-<b>=lo,hi` means **for every lineitem row** `lo ≤ a − b ≤ hi` (in days), where `o_orderdate` is the
date of the row's order (`o_orderdate[l_orderkey_row[i]]`):
`spread.l_shipdate-o_orderdate`, `spread.l_commitdate-o_orderdate`, `spread.l_receiptdate-o_orderdate`,
`spread.l_receiptdate-l_shipdate`. (SF1: 1,121 / 30,90 / 2,151 / 1,30.) Use: lineitems with
`l_shipdate ∈ [A,B)` can only belong to orders with `o_orderdate ∈ [A−hi, B−lo)` → binary-search that range in
`o_orderdate` (sorted) and visit only those orders' lineitem ranges via `li_offsets`.

---------------------------------------------------------------------------------------------------------------
## 4. Statistics recorded per column (facts, `Column` members)

| member | meaning |
|---|---|
| `n` | number of values (= table rows; aux arrays: parent rows + 1) |
| `min`, `max` | Int: exact value range (dates in days, decimals in hundredths). Char1: byte range. Dict: code range |
| `ndv` | exact number of distinct values, or -1 if not computed (computed for every Int/Char1/Dict column whose value range is < 2^27, or that is sorted) |
| `sorted` | 1 iff values are non-decreasing in row order (Int, Char1, Dict codes) |
| `strict` | 1 iff strictly increasing (⇒ unique) (Int) |
| `min_len`, `max_len` | byte-length range of string columns (Char1 → 1,1) |
| `canonical` | 0 iff some value of this column has a non-canonical spelling in the input (see §6); values are still exact |
| zone map | `nblocks`, `zone_min(b)`, `zone_max(b)`: exact min/max of block b (Int, Char1, Dict codes, rowid, aux). `zone == nullptr` for Str/FixStr |
| `props` | all raw `key=value` pairs of the catalog line (`prop("bytes")` = total string bytes of a Str column, ...) |

Table facts: `Table::fact(k)` (string), `fact_i64(k)`, `fact_true(k)` (value "1"), `has_fact(k)`. Full list:
`order`, `order_created`, `pk`, `pk_unique`, `pk_dense`, `pk_base` (only if dense), `fk_valid.<fk>`,
`fk_rowid.<fk>`, `exceptions` (count), `orders: li_offsets`, `part: ps_offsets`,
`lineitem: clustered_by_order` (1 iff lineitem rows are grouped by order in orders' row order), `spread.*`.

---------------------------------------------------------------------------------------------------------------
## 5. Performance guide (how to go fast on this layout)

* **Morsels = zone-map blocks.** Hand out 16384-row blocks with an `std::atomic<int64_t>` counter to ≤32 threads;
  test `zone_min/zone_max` of the filtered columns first and skip blocks that cannot qualify. On lineitem, a
  1-year `l_shipdate` filter touches ~20% of blocks, a quarter ~9%, a month ~6.5% (SF1); `o_orderdate` ranges are exact
  (sorted column: `std::lower_bound` over `data<int16_t>()` — or binary search with `get()` — gives the row range).
* **Use the narrow arrays directly** in hot loops: `if (c.width == 2) { auto* p = c.data<int16_t>(); ... }`,
  with `decode()` into a per-thread buffer as the generic fallback (it widens a range into any integer type;
  cost ≈ one memcpy). Write the kernel as a template over the element types and dispatch once per query.
* **Joins are array lookups.** `orders` attribute of a lineitem row: `o_x[l_orderkey_row[i]]`; customer of an
  order: `o_custkey_row`; nation of a customer: `c_nationkey_row`; region: `n_regionkey_row`. Build per-query
  bitmaps/arrays indexed by row (e.g. `std::vector<uint8_t> cust_ok(customer.rows)`) instead of hash tables.
  `ps_supplycost` for a lineitem: `ps_supplycost[l_partsupp_row[i]]`.
* **Order-at-a-time** processing (EXISTS on lineitem per order, group by l_orderkey, Q4/Q18/Q21 style): iterate
  orders rows and their `li_offsets` range — no hashing; ranges are short (≤7 rows on TPC-H) and contiguous.
* **Selective date ranges on lineitem via orders**: see §3.4 (`spread.*`), e.g. `l_shipdate > X AND
  o_orderdate < X` (Q3) only needs orders with `o_orderdate ∈ [X−121, X)`.
* **Group by small domains with arrays**: dict codes (`dict_n` ≤ 65535), Char1 bytes (256), rowids (table rows),
  dates (`max-min+1`), any Int with small `max-min`. Use `ndv`/`min`/`max` to size them.
* **Strings**: `LIKE` on `Dict` columns → `dict_match` once, then a byte/uint16 lookup per row. On `Str`
  columns scan `values` + offsets with `memmem`/`std::string_view::find` (bytes of consecutive rows are
  consecutive, so a whole block's text is one contiguous range `[off[b*B], off[(b+1)*B])` — you can search the
  block text once and map hits back to rows with `std::upper_bound` on the offsets). Fixed-length columns (`FixStr`,
  e.g. `c_phone`, `c_name`, `s_name`) are at `values + i*width`.
* **Page faults**: files are mapped lazily; first touch of a 4 KB page costs a minor fault (kernel fault-around
  maps 64 KB at a time). With a warm page cache this is cheap; optionally call `adb::prefault(ptr, bytes)` from
  each worker on the range it is about to scan (spreads `MADV_POPULATE_READ` work over threads), or construct
  `adb::Store st(dir, /*populate=*/true)` to pre-map everything single-threaded (slower for big stores).
* Decimals are integers: compare against literals in hundredths (`l_discount BETWEEN 0.05 AND 0.07` →
  `5 <= d && d <= 7`; `l_quantity < 24` → `q < 2400`). Print with two decimals at the end.

---------------------------------------------------------------------------------------------------------------
## 6. Losslessness / exceptions
`./dump <store> <table>` reprints a table byte-exactly (rows in store order). Numeric values are exact; the only
information not representable as a number is a *non-canonical spelling* allowed by DATA.md (leading zeros like
`007`, `-0`, `-0.00`, `00.50`). Such spellings are kept in `<table>/exceptions.txt` (`column row text`, store row
numbers), exposed as `Table::exceptions`; the column gets `canonical=0` and fact `exceptions` counts them.
Query programs can ignore this — the numeric arrays already hold the correct values.

---------------------------------------------------------------------------------------------------------------
## 7. catalog.txt grammar (what store.h parses)
```
store format=adb1 block_rows=16384
table <t> rows=<n> block=16384
col   <t> <name> sql=<INTEGER|BIGINT|DECIMAL|DATE|CHAR|VARCHAR> enc=<int|char1|dict|str|fixstr> width=<w> n=<n> [min= max= ndv= sorted= strict= zone= decl= minlen= maxlen= bytes= scale=2 canonical=0]
rowid <t> <name> sql=ROWID enc=int width=4 ... ref=<table> fk=<fk cols>
aux   <t> <name> sql=OFFSETS enc=int width=4 n=<parent rows+1> ... ref=<child table>
fact  <t> <key>=<value>
exceptions <t> <t>/exceptions.txt
```
`col` lines appear in schema (= `.tbl` field) order; `Table::columns` keeps catalog order (cols, then rowids, then aux).

---------------------------------------------------------------------------------------------------------------
## 8. Example values on the SF1 development store (orientation only — NOT guaranteed, always read the catalog)

| table | rows | notes |
|---|---|---|
| lineitem | 6,001,215 | keys: l_orderkey/l_partkey int32, l_suppkey int16, l_linenumber int8; l_quantity int16 (100..5000), l_extendedprice int32, l_discount/l_tax int8 (0..10 / 0..8); l_returnflag/l_linestatus char1; 3 dates int16; l_shipinstruct (4) / l_shipmode (7) dict u8; l_comment str |
| orders | 1,500,000 | o_orderkey int32 (sparse 1..6,000,000), o_orderdate int16 sorted, o_orderstatus char1, o_orderpriority dict(5), o_clerk dict u16 (1000), o_shippriority int8 (all 0), o_comment str |
| partsupp | 800,000 | ps_partkey int32 (sorted), ps_suppkey/ps_availqty int16, ps_supplycost int32, ps_comment str |
| part | 200,000 | p_mfgr dict(5), p_brand dict(25), p_type dict(150), p_container dict(40), p_size int8, p_name str, p_retailprice int32 |
| customer | 150,000 | c_mktsegment dict(5), c_name/c_phone fixstr (18/15), c_nationkey int8 |
| supplier | 10,000 | s_name/s_phone fixstr, s_nationkey int8 |
| nation / region | 25 / 5 | n_name, r_name str (too few rows for dict) |

Dictionary values on SF1, for orientation: `l_shipmode` = AIR, FOB, MAIL, RAIL, REG AIR, SHIP, TRUCK (codes 0..6);
`l_returnflag` ∈ {A,N,R}, `l_linestatus` ∈ {F,O}. Never hard-code codes — use `dict_find`.

---------------------------------------------------------------------------------------------------------------
## 9. Idioms

```cpp
// (a) date range on orders = row range (o_orderdate sorted; check the fact first)
const adb::Table& O = st.table("orders");
const adb::Column& od = O.col("o_orderdate");
int64_t lo = 0, hi = O.rows;
if (od.sorted) {   // binary search, any width
    auto lb = [&](int64_t v){ int64_t a=0,b=O.rows; while(a<b){int64_t m=(a+b)/2; if(od.get(m)<v) a=m+1; else b=m;} return a; };
    lo = lb(adb::date("1993-07-01")); hi = lb(adb::date("1993-10-01"));
}   // else: scan all rows with the predicate
// (b) lineitems of those orders (Q4-style EXISTS)
const int32_t* off = O.col("li_offsets").data<int32_t>();      // requires O.fact_true("li_offsets")
const adb::Table& L = st.table("lineitem");
const adb::Column &cd = L.col("l_commitdate"), &rd = L.col("l_receiptdate");
for (int64_t r = lo; r < hi; r++)
    for (int64_t j = off[r]; j < off[r + 1]; j++) if (cd.get(j) < rd.get(j)) { /* order r qualifies */ break; }
// (c) dictionary predicates
const adb::Column& ptype = st.table("part").col("p_type");
auto brass = ptype.dict_match([](std::string_view s){ return s.size() >= 5 && s.substr(s.size()-5) == "BRASS"; });
int64_t building = st.table("customer").col("c_mktsegment").dict_find("BUILDING");   // -1 if absent
// (d) join lineitem -> part -> filter, no hash table
const int32_t* lp = L.col("l_partkey_row").data<int32_t>();
// part row lp[i]: brass[ ptype.get(lp[i]) ] ...   (or ptype.data<uint8_t>()[lp[i]] when ptype.width == 1)
```
