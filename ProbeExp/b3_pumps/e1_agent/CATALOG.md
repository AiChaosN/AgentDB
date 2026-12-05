# CATALOG — AgentDB pump store (format `agentdb-pumps 1`)

This is the only documentation of the store. Together with `store.h` (a header-only C++17 reader, no dependencies),
it tells you everything you can rely on. The store holds the **complete, lossless** content of the 4 tables
`site`, `pump`, `reading`, `service` described in DATA_PUMPS.md. It is read-only: nothing changes after loading.

**Rule of thumb:** every *fact* below (sortedness, density, min/max, distinct counts, encodings, widths) describes
**the store you opened**, not the data in general. A store built from another dataset (larger, shuffled, …) can have
different facts and encodings. Compile your query once, read the facts at run time, and take a fast path only when
its fact holds. Every fact the loader records was verified on the data while loading.

---------------------------------------------------------------------------------------------------------------------
## 1. Quick start

```cpp
#include "store.h"            // -I<dir containing store.h>;  g++ -O3 -march=native -std=c++17 -pthread
using namespace agentdb;
Store st = Store::open(store_dir);              // parses meta.txt, mmaps every file (no page is touched yet)
const Table&  R    = st.table("reading");
const Column& flow = R.col("r_flow");
int64_t sum = 0;                                // r_flow in cents
flow.visit([&](auto p) {                        // p: const uint8_t*/uint16_t*/uint32_t*/uint64_t* or SeqAcc
    for (uint64_t i = 0; i < R.rows; i++) sum += flow.base + (int64_t)p[i];
});
char buf[32]; *format_decimal(sum, buf) = 0;    // "1234.56"
```
`Store` must outlive every pointer you take from it (the mappings are released when it is destroyed).

---------------------------------------------------------------------------------------------------------------------
## 2. Files

```
<store>/meta.txt                    text metadata: one `table` line followed by its `col` lines (schema order)
<store>/<table>/<col>.data          fixed-width column data (enc for/dict/char1); absent for enc=seq and enc=plain
<store>/<table>/<col>.zmap          numeric columns: int64 {min,max} per block of 65536 rows (logical values)
<store>/<table>/<col>.off, .str     enc=plain strings: offsets (rows+1 entries, uint32 or uint64) + bytes
<store>/<table>/<col>.dictoff       enc=dict: uint32[dict_size+1] offsets into .dictstr
<store>/<table>/<col>.dictstr       enc=dict: concatenated dictionary strings (sorted, see §4)
<store>/<table>/<col>.cnt           enc=dict: uint64[dict_size] row count per code; enc=char1: uint64[256] count per byte
<store>/<table>/<col>.exc           numeric spelling exceptions (normally absent; see §4.6)
```
All binary files are little-endian, packed, start at file offset 0, and are mmapped (page-aligned) by `store.h`.
All files of all tables are present for every column, including tables with 0 rows (then files are empty).

`meta.txt` line format (whitespace-separated `key=value`; `store.h` parses it, you never need to):
```
table name=reading rows=6000000 block_rows=65536 nblocks=92 sort_key=r_day,r_id ncols=9 input_in_key_order=1
col name=r_flow type=DECIMAL(10,2) kind=decimal enc=for width=2 base=0 min=0 max=50999 ndv=51000 sorted=0 strict=0 unique=0 dense=0 exc=0
col name=r_note type=VARCHAR(40) kind=string enc=dict width=1 dict_size=12 ndv=12 min_len=2 max_len=27 ascii=0 unique=0
```
`cat <store>/meta.txt` is the fastest way to see all facts of a store.

---------------------------------------------------------------------------------------------------------------------
## 3. Logical values (what `base + p[i]` means)

| SQL type                 | `Kind`    | logical value (int64)                                                     |
|--------------------------|-----------|---------------------------------------------------------------------------|
| BIGINT/INTEGER/SMALLINT  | `Int`     | the integer                                                               |
| DECIMAL(p,2)             | `Decimal` | **value × 100, exact** ("cents"): `12.34` → 1234, `-0.05` → -5            |
| DATE                     | `Date`    | **days since 1970-01-01** (proleptic Gregorian; negative before 1970)     |
| VARCHAR(n)               | `String`  | bytes (UTF-8), 1..n bytes; compare as raw bytes (memcmp, unsigned)        |
| CHAR(1)                  | `Char1`   | exactly one byte                                                          |

Helpers in `store.h`: `date("YYYY-MM-DD")` (constexpr) → days; `civil_from_days(d)` → `{y,m,d}`; `year_of(d)`;
`days_from_civil(y,m,d)`; `format_date(d, out)` (10 bytes), `format_decimal(cents, out)`, `format_int(v, out)`
(each returns the end pointer, no NUL).
Date literals: compare `day` values directly (`d >= date("2024-03-01")`). For `EXTRACT(YEAR/MONTH)` per row, prefer a
lookup table over `[col.min, col.max]` (the range is known; e.g. `std::vector<int16_t> year(max-min+1)`) to calling
`civil_from_days` per row. Decimal arithmetic: keep cents in int64 (`SUM` of 60 M values ≤ 10^10 cents fits); a
product of two decimals is in 1/10000 units; `AVG` = sum/count/100.0.

---------------------------------------------------------------------------------------------------------------------
## 4. Encodings (`Column::enc`)

Every column has exactly one physical encoding, chosen per store from the data:

### 4.1 `Enc::For` — frame of reference, fixed width (numeric kinds)
`data` is an array of `rows` unsigned integers of `width` ∈ {1,2,4,8} bytes; **value(i) = base + (int64)data[i]**.
`width` is the smallest of 1/2/4/8 bytes that holds `max - min`. `base = 0` whenever all values already fit the
unsigned width (then the stored integers *are* the values), otherwise `base = min`.
Because the mapping is monotone, predicates and ordering can be evaluated in the stored domain:
`v >= X` ⇔ `data[i] >= X - base` (after clamping X to `[min,max]`). Use `Column::visit` to get a typed pointer:
```cpp
col.visit([&](auto p) { /* p[i] is uint8/16/32/64 (or SeqAcc), value = col.base + (int64_t)p[i] */ });
```
The lambda is instantiated for every width, so the loop is compiled once per width and auto-vectorises.
Nested `visit` calls (one per column) produce all width combinations — fine for 2–3 columns; for more, decode
blocks into an int64/int32 scratch buffer with `col.decode(b, e, out)` or pick the expected widths explicitly.

### 4.2 `Enc::Seq` — implicit dense sequence (no data file)
**value(i) = base + i** (= `min + i`). Used when the column is strictly increasing with no gaps in row order, i.e.
`dense == true`. In the dev store every primary key is `Seq` (`p_id`, `s_id`, `v_id`, `r_id`).
`visit` passes a `SeqAcc` whose `operator[](i)` returns `i`, so generic code still works.
Consequences: primary-key lookup is `row = key - base` (check `0 <= row < rows`); a foreign key into this table is an
array index. Example: `pump_row = r_pump_value - P.col("p_id").base`.

### 4.3 `Enc::Dict` — sorted dictionary (strings)
`data` holds a code per row (`width` 1 → `uint8_t`, 2 → `uint16_t`), `dict_size` ≤ 65536 entries.
`dict_entry(code)` returns the string. **The dictionary is sorted in byte (memcmp) order and has no duplicates**, so
- `code_a < code_b` ⇔ `str_a < str_b` (ORDER BY / MIN / MAX / range predicates on codes);
- equality: `find_code(s)` (−1 if the string does not occur → predicate is false for all rows);
- `col < s` ⇔ `code < lower_code(s)`, `col <= s` ⇔ `code < upper_code(s)`;
- `LIKE`/any string function: evaluate once per dictionary entry into a `bool[dict_size]`/bitmap, then test codes;
- GROUP BY: codes are dense `0..dict_size-1` → use arrays, not hash tables;
- `counts[code]` (`<col>.cnt`) = number of rows with that code (exact; sums to `rows`). An unfiltered
  `COUNT(*) GROUP BY col` needs no scan at all.
Access codes with `col.visit_codes([&](auto codes){ ... })` (`codes` is `const uint8_t*` or `const uint16_t*`).
Dict is chosen when the column has ≤ 65536 distinct values and at most rows/2; otherwise `Plain`.

### 4.4 `Enc::Plain` — offsets + bytes (strings)
String i = `bytes[off[i] .. off[i+1])`; `off` has `rows+1` entries of `off_width` ∈ {4, 8} bytes
(`visit_offsets([&](auto off){...})`). Strings are not NUL-terminated and are stored in row order, so a scan is
sequential. `LIKE '%x%'` → `memmem`/`std::string_view::find` on each slice.

### 4.5 `Enc::Char1` — raw byte (CHAR(1))
`data` is `const char*` / `const uint8_t*` with the byte of each row (`visit_codes` also works and passes the bytes).
`counts[b]` (`.cnt`, 256 entries) = number of rows whose byte is `b`; `ndv` = number of non-zero counts;
`min`/`max` = smallest/largest byte occurring.

### 4.6 Spelling exceptions (`exc=` in meta, `Column::exceptions`)
The raw files may spell a number non-canonically (e.g. `-0.00`, `007`). The store keeps the exact **value** in the
column as usual; it additionally lists `(row, raw text)` for such rows so that `dump` reproduces the original bytes.
**Queries must ignore this list** (it never changes a value). It is empty in the dev store.

---------------------------------------------------------------------------------------------------------------------
## 5. Row order, blocks, zone maps

| table   | rows stored sorted by (ascending, lexicographic) | why                                                      |
|---------|---------------------------------------------------|----------------------------------------------------------|
| site    | `s_id`                                            | PK order → `s_id` dense ⇒ `Seq` ⇒ direct-index joins       |
| pump    | `p_id`                                            | same                                                     |
| service | `v_id`                                            | same                                                     |
| reading | `r_day`, then `r_id`                              | date ranges become contiguous row ranges; `r_id` follows |

The loader **sorts** the rows (the input order is irrelevant), so `Table::sort_key` is a fact of every store built
by this loader: the table is sorted lexicographically by those columns and thus `col(sort_key[0]).sorted == true`.
(`input_in_key_order` in meta.txt only says whether the raw file already happened to be in that order.)
Whether *other* columns are also sorted (e.g. `r_id` in `reading`) is recorded per column (`sorted`, `strict`,
`dense`) — in the dev store `r_id` is still `Seq` because ids increase with the day, but do not assume it.

**Blocks:** rows are grouped in blocks of `Table::block_rows` = 65536 rows (`nblocks` = ceil(rows/65536);
block b = rows `[b*65536, min(rows,(b+1)*65536))`, `Table::block_begin/end(b)`). For every numeric column
(Int/Decimal/Date, any encoding) the zone map gives the exact logical `zmin(b)`/`zmax(b)` of each block — skip a block
when the predicate cannot match. Blocks are also a natural unit of parallel work (`parallel_blocks(table, T, f)`).
On `reading`, `r_day` zone maps are tight (sorted); on other columns they are as good as the data's clustering.

For a `sorted` column, `lower_bound_row(v)` / `upper_bound_row(v)` (binary search, O(log n)) turn
`col BETWEEN a AND b` into the row range `[lower_bound_row(a), upper_bound_row(b))`.

---------------------------------------------------------------------------------------------------------------------
## 6. Facts recorded per column (all verified while loading)

| field (`Column::`) | meaning                                                                                       |
|--------------------|-----------------------------------------------------------------------------------------------|
| `rows`             | row count of the table                                                                        |
| `min`, `max`       | exact min / max logical value over the column (numeric; Char1: byte values). 0,0 if rows==0  |
| `ndv`              | exact number of distinct values; **−1 = not computed** (numeric columns whose `max-min ≥ 2^26`, or plain strings in tables > 4 M rows) |
| `sorted`           | values are non-decreasing in row order (numeric kinds)                                        |
| `strict`           | values are strictly increasing in row order (⇒ unique)                                        |
| `unique`           | no two rows share a value (verified: `strict`, or `ndv == rows`; for strings `ndv == rows`)   |
| `dense`            | `enc == Seq`: value(i) == min + i, i.e. unique, sorted, and no gaps (`max-min == rows-1`)       |
| `width`, `base`    | physical encoding parameters (§4)                                                             |
| `min_len`,`max_len`| string columns: shortest / longest value in **bytes**                                          |
| `ascii`            | string columns: every byte < 0x80 (then byte length = character length, e.g. for `length()`, `substr`) |
| `dict_size`        | Dict: number of entries (= ndv)                                                               |
| `counts`           | Dict: rows per code; Char1: rows per byte value (exact)                                        |
| zone maps          | numeric: exact min/max per 65536-row block                                                    |
| `exceptions`       | non-canonical spellings (only for dump; values are exact)                                     |
Table facts: `rows`, `nblocks`, `block_rows`, `sort_key` (stored order, see §5).

Facts that follow from these and that you can use:
- **Foreign-key joins by array index**: DATA_PUMPS.md guarantees FKs reference existing rows. If the parent key is
  `dense`, `parent_row = fk_value - parent_key.base`. (`r_pump`/`v_pump` → `pump`, `p_site` → `site`.)
  Build small per-parent arrays (e.g. `region_code_of_pump[pump_row]`) once, then probe them from the scan.
- **Coverage**: `ndv` of an FK column equals the parent's `rows` ⇒ every parent row is referenced (no empty groups
  in an inner join). If smaller, some parents are unreferenced (matters for LEFT JOIN / NOT EXISTS).
- **Group-by sizing**: `ndv` (if ≥ 0) is the exact group count; `max-min+1` bounds a direct-indexed array.
- **No NULLs** anywhere (contract).

---------------------------------------------------------------------------------------------------------------------
## 7. Reading efficiently (from many threads)

- Everything is an mmapped, read-only, contiguous array; concurrent reads from any number of threads need no
  synchronisation. Split `[0, rows)` (or the row range from §5) into chunks of ~64K rows and hand them out
  dynamically (`agentdb::parallel_for(n, T, f)` does that with an atomic counter; or use your own pool).
  Keep per-thread aggregates and merge at the end.
- Pages are faulted on first touch in each process (warm page cache: only minor faults, ~64 KB at a time).
  Parallel scans fault in parallel; `Store::open(dir, true)` uses `MAP_POPULATE` (serial — usually not better).
  Only the files of columns you touch are ever read. (Immediately after `load`, the freshly written pages may still be
  under writeback; the first touches can then be slower. `load` does not fsync.)
- Narrow types: most columns are 1–2 bytes/row in the dev store. Keep loops in the stored domain (compare
  `p[i]` against pre-translated constants, aggregate `p[i]` and add `base*count` at the end) to stay vectorisable.
- Strings: prefer dictionary codes for filters/grouping/joins; only touch `dict_entry` per distinct value.
- `reading` date filters: binary-search the row range on `r_day` (sorted is guaranteed by the sort key) instead of
  scanning the whole table; then only that slice of every other column is read.
- Joins `reading → pump → site`: all dense in the dev store ⇒ two array lookups per row, the pump-side arrays
  (50 K entries) stay in L2.
- `Column::get(i)` / `str(i)` are convenient random-access helpers with a switch per call — fine for dimension
  tables and result materialisation, avoid in the hot loop of a 6 M-row scan.

---------------------------------------------------------------------------------------------------------------------
## 8. Example (complete program: `examples/example_query.cpp`)

```sql
SELECT s_region, count(*), sum(r_flow), avg(r_power)
FROM reading JOIN pump ON r_pump = p_id JOIN site ON p_site = s_id
WHERE r_day BETWEEN DATE '2024-03-01' AND DATE '2024-03-31' AND r_note LIKE '%valve%' AND r_state = 'R'
GROUP BY s_region ORDER BY s_region;
```
```cpp
Store st = Store::open(dir);
const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_note = R.col("r_note"), &r_state = R.col("r_state"),
             &r_flow = R.col("r_flow"), &r_power = R.col("r_power");
const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");
uint64_t lo = r_day.lower_bound_row(date("2024-03-01")), hi = r_day.upper_bound_row(date("2024-03-31"));
// facts needed for the fast path below: p_id.dense && s_id.dense && s_region.enc == Enc::Dict && r_note.enc == Enc::Dict
std::vector<uint16_t> region_of_pump(P.rows);                       // pump row -> region code
for (uint64_t i = 0; i < P.rows; i++) region_of_pump[i] = s_region.code(p_site.get(i) - s_id.base);
std::vector<uint8_t> note_ok(r_note.dict_size);                     // LIKE evaluated once per dictionary entry
for (uint32_t c = 0; c < r_note.dict_size; c++) note_ok[c] = r_note.dict_entry(c).find("valve") != std::string_view::npos;
const uint8_t* state = (const uint8_t*)r_state.data;
// per thread over chunks of [lo,hi):
r_pump.visit([&](auto pump) { r_flow.visit([&](auto flow) { r_note.visit_codes([&](auto note) {
    for (uint64_t i = b; i < e; i++) {
        if (state[i] != 'R' || !note_ok[note[i]]) continue;
        uint16_t g = region_of_pump[r_pump.base + (int64_t)pump[i] - p_id.base];
        cnt[g]++; flow_sum[g] += r_flow.base + (int64_t)flow[i]; /* ... */
    } }); }); });
// output in s_region order = code order (dictionary is sorted); dict_entry(g) gives the text
```
On the dev store this runs in ~2 ms warm with 32 threads; its output was checked against a Python evaluation of the
raw files.

---------------------------------------------------------------------------------------------------------------------
## 9. What the dev (SF1) store looks like — illustration only, NOT guaranteed for other stores

| table   | rows      | notable encodings / facts on SF1                                                                |
|---------|-----------|--------------------------------------------------------------------------------------------------|
| site    | 2 000     | s_id Seq(1..2000); s_name Plain (unique, all 17 bytes); s_region Dict(25); s_soil Char1 (4 values); s_elev_m For2 base −50; s_opened For2 |
| pump    | 50 000    | p_id Seq; p_site For2; p_model Dict(40); p_rated_kw For2; p_installed For2; p_fw Dict(8963, u16) |
| reading | 6 000 000 | r_id Seq (sorted with r_day); r_pump For2 (ndv 50000 = every pump has readings); r_day For2 sorted (731 days, 2024-01-01..2025-12-31); r_minute For2 (0..1439); r_flow For2; r_pressure For2; r_power For2; r_state Char1 (F,I,M,R); r_note Dict(12, non-ASCII) |
| service | 300 000   | v_id Seq; v_pump For2 (ndv 49865 < 50000 pumps); v_day For2 (not sorted); v_kind Dict(5); v_cost For4; v_tech Dict(60) |

Store size on SF1: ~88 MB (raw text: 360 MB); `reading` ≈ 13 bytes/row.

What changes on other stores (seen on a synthetic 10× shuffled test set): with 500 000 pumps `r_pump`/`v_pump` become
**width 4**; if ids are not assigned in day order, `r_id` is stored as `For` (width 4, `unique=1`, `sorted=0`) instead of
`Seq`; extreme data gives width 8, negative bases, dates before 1970, `Plain` strings, 2-byte dictionary codes, or
spelling exceptions. Always dispatch on `enc`/`width` (`visit`) and check `dense`/`sorted` before using a fast path.
