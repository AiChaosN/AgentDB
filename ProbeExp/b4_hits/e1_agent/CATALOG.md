# AgentDB store catalog — table `hits` (format `agentdb-hits-1`)

This document plus `store.h` is everything a query program may rely on. The store is read-only. It holds all
105 columns of `hits` (schema and SQL semantics as in the data contract: integers are signed, strings are byte
strings compared byte-wise, no NULLs). Programs are compiled once and then run on **several stores** (other datasets,
e.g. 9x larger, built from shuffled input). Encodings, widths and facts are chosen per store from the data, so
**read them at run time; never hard-code them from the example table at the end.**

## 1. Files

```
<store>/hits.meta   text, ~32 KB: [table] section with table facts, then one "[column <Name>]" section per column
<store>/hits.bin    all binary data; every array lives at a byte offset given in hits.meta
```

* `adb::Store::open(dir)` reads `hits.meta` and `mmap`s `hits.bin` read-only. Nothing is touched before you use it.
  Measured cost: store + 3 columns opened in about 9 µs (warm cache). `st.column("X")` parses only that column's section.
  Unknown column names or fact keys throw `std::out_of_range`; nothing silently defaults.
* Every array in `hits.bin` starts at a 64-byte aligned offset and is followed by at least 64 zero bytes. You may
  read up to 64 bytes past the end of any array, so full-width SIMD loads on the tail are safe.
* `hits.meta` is plain text. `cat` it to see every fact of the store you are working on.

## 2. Row order (a fact the loader created)

Rows are stored sorted ascending by **(CounterID, EventDate, EventTime)**. Ties are in unspecified order.
Table fact `sort_key=CounterID,EventDate,EventTime`. As a result:

* `CounterID` codes are non-decreasing over the whole table (`sorted=1`). For `CounterID = k`, binary-search the code
  array (`std::lower_bound`/`upper_bound` on `codes_as<T>()` with `find_code(k)`) to get the contiguous row range
  `[lo, hi)`, which may be empty.
* Inside one CounterID run, `EventDate` is non-decreasing. Inside one (CounterID, EventDate) run, `EventTime` is
  non-decreasing. So `CounterID = k AND EventDate BETWEEN a AND b` is one contiguous row range found by two more
  binary searches, and `ORDER BY EventTime` within one (CounterID, EventDate) group needs no sort.
* Other columns are not ordered. Only CounterID is globally sorted (check `sorted` per column).
  EventDate is **not** the date of EventTime on the development store. See the fact `eventdate_is_date_of_eventtime`.

## 3. The code model: every column is an array of codes

Every column, integer or string, is an array of `nrows` unsigned little-endian **codes** of `width` bytes:

| width | C++ type | note |
|---|---|---|
| 1, 2, 4, 8 | `uint8_t`, `uint16_t`, `uint32_t`, `uint64_t` | `col.codes_as<T>()` (throws if T is wrong) or `col.visit_codes([&](auto* c){...})` |
| 0 | none stored | constant column: `codes()` points to an all-zero mapping that reads as `uint8_t` (costs no memory) |

The map from code to value is **strictly increasing**, so comparisons, ranges, MIN/MAX, ORDER BY, GROUP BY and
COUNT(DISTINCT) can all work on codes. Values only need decoding for output or arithmetic. `ncodes` is the size of
the code space (0 <= code < ncodes).

| `enc` | value of code `c` | dense? | used for |
|---|---|---|---|
| `for` | `base + c` (compute as `(int64_t)((uint64_t)base + c)`) | no: codes in [0, max-min], gaps possible | integers whose range fits a narrower width |
| `dict` | `int_dict()[c]`, a sorted `int64_t` array of the distinct values | yes: every code 0..D-1 occurs | integers with few distinct values but a wide range (e.g. hashes, UserID) |
| `sdict` | `str_dict().get(c)`, the c-th smallest distinct string | yes | every VARCHAR column |

Choice made by the loader (per store): FOR with the narrowest width that holds max-min. DICT replaces it when DICT
codes are narrower and the column grows by at most 25%. Width 0 means a single distinct value.

Integer types: SMALLINT/INTEGER/BIGINT values are returned as `int64_t`. **DATE** = days since 1970-01-01.
**TIMESTAMP** = seconds since 1970-01-01 00:00:00 (no time zone; proleptic Gregorian). `store.h` has
`parse_date("2013-07-15")`, `parse_timestamp("2013-07-15 10:00:00")`, `format_date`, `format_timestamp`, `date_str`,
`timestamp_str`, `days_from_civil`, `civil_from_days` and `floor_div` (date of a timestamp is
`floor_div(ts, 86400)`; minute bucket is `floor_div(ts, 60) * 60`).

### Translating predicates to codes (do this once per query, not per row)
* `x = v` → `int64_t k = col.find_code(v)`. -1 means no row can match. For FOR, a code in range may still match no row.
* `x >= v` → `code >= col.lower_code(v)`. `x > v` → `code >= col.upper_code(v)`. `x < v` → `code < col.lower_code(v)`.
  `x <= v` → `code < col.upper_code(v)`. These work for `for` and `dict`. For strings use `col.lower_code(std::string_view)`.
* `x <> v` → `code != k`, and every row matches if k = -1.
* `IN (...)` → small set of codes, or a `ncodes`-bit bitmap.
* Value arithmetic (SUM, AVG): `for`: `SUM(x) = base*count + SUM(code)` (accumulate codes in uint64). `dict`: gather
  `int_dict()[code]` (the dictionary is small and cache-resident) or accumulate per-code counts first, then multiply.

### GROUP BY / COUNT(DISTINCT) on codes
`dict`/`sdict` codes are dense (0..ncodes-1), and `for` codes lie in [0, ncodes). When `ncodes` is moderate (say
≤ a few million), aggregate into flat arrays indexed by code: per-thread arrays, then merge, or partition code ranges
over threads. Group keys with several columns can be packed as `code1 * ncodes2 + code2`. Decode the keys only for the
final top-k rows. When `ncodes` is huge (`for` columns such as WatchID or ClientIP), use a hash table keyed by code.

## 4. String columns (`enc=sdict`)

The codes are as above (`width` 1/2/4). The dictionary holds the distinct strings of the column in byte-wise
(`memcmp`, shorter prefix first) order, so `code(a) < code(b)` ⇔ `a < b`. `empty_code` is 0 if `''` occurs, else -1.

**Physical dictionary format** (decoding is hidden in `StrDict`): entries are grouped in blocks of `sdict_block`
(=16). `boff[b]` (u64, `nblocks()+1` entries) is the byte offset of block b in `data`. A block is a header of LEB128
varints (`len` of entry 0, then `(shared_prefix_len_with_previous_entry, suffix_len)` for each further entry),
followed by the concatenated suffix bytes, compressed with one canonical Huffman code per column (≤ 12 bits/byte,
MSB-first, 256 code lengths at `sdict_huff_off`, decoded with a 4096-entry table built at `column()` time). Decode
speed is roughly 0.4-0.6 GB/s of output per thread. Random access to one code decodes at most 16 entries (~1 µs).

API (`const StrDict& d = col.str_dict()`):
* `d.decode_block(b, buf, f)` calls `f(code, const char* s, size_t len)` for the ≤ 16 entries of block b.
  `std::vector<char> buf` is caller-owned scratch space (one per thread). This is the streaming primitive.
* `d.for_each(c0, c1, f)` does the same for the codes in [c0, c1). `d.get(c)` and `col.string_of(c)` return one string.
* `d.materialize(nthreads)` → `Plain{off, bytes}`: the whole dictionary decoded into one contiguous buffer
  (`std::vector<uint64_t> off`, `std::unique_ptr<char[]> bytes`; string c = `P.get(c)` = `bytes[off[c] .. off[c+1])`,
  64 zero pad bytes after `nbytes()`), using two parallel passes. Measured on dev URL (61 MB decoded):
  ~100 ms with 1 thread, ~10-20 ms with 32 threads.
* `d.lower_code(s)`, `d.find_code(s)` (-1 if absent), `d.prefix_range(p)` → `[lo, hi)` codes of strings that start
  with `p`. These cost O(log(n/16)) block probes.

Recipes:
* **`LIKE '%needle%'`** (and other predicates on the string): evaluate the predicate **once per distinct string**,
  not per row. Split `[0, nblocks())` over threads, `decode_block` each block and run `memmem` (or your own SIMD
  search) on each entry, then set bit `code` in a bitmap of `ncodes` bits (or a `uint8_t` array). Then scan the code
  array and test the bitmap. For URL on the development store this means 587 K distinct strings (61 MB) instead of
  1.1 M rows (92 MB). If you need the strings again (output, several predicates), `materialize` once.
  Matches must lie inside one string. With `Plain`, one search over `bytes` plus `upper_bound` on `off` also works,
  but drop matches that cross `off[c+1]`.
* **`LIKE 'prefix%'`** → `prefix_range`, then a code-range test. **`= 'x'`** → `find_code`. **`<> ''`** →
  `code != empty_code` (every row if `empty_code=-1`).
* **GROUP BY string / COUNT(DISTINCT string) / ORDER BY string / MIN / MAX** → codes (dense). Decode only the output rows.
* **`length(s)`**: per-code lengths come from `materialize` (`off[c+1]-off[c]`) or from `decode_block`. The table-wide
  `SUM(length)` is the fact `total_len`.
* String functions in GROUP BY keys (e.g. `REGEXP_REPLACE(Referer, ...)`): compute the function once per distinct
  string → map code → new group id. Then aggregate by group id.

## 5. Statistics and facts

All facts are verified while loading, describe only this store, and are readable with `col.fact(key)`,
`fact_i64`, `fact_u64` (ncodes may exceed INT64_MAX), `fact_i128` (sum), `fact_bool`, `has_fact`, and
`st.fact(...)` for table facts. Unknown keys throw.

**Table facts** (`[table]`):

| key | meaning |
|---|---|
| `format` | `agentdb-hits-1` |
| `nrows`, `ncols` | row count, 105 |
| `columns` | column names in schema order (`st.column_names()`) |
| `sort_key` | `CounterID,EventDate,EventTime`: rows are sorted lexicographically ascending by these values (section 2) |
| `zone_rows` | rows per zone of the zone maps (16384) |
| `eventdate_is_date_of_eventtime` | 1 iff `EventDate == floor_div(EventTime, 86400)` for every row (0 on the dev store, so do not derive one from the other) |
| `spelling_exceptions` | number of integer fields whose source spelling was not canonical (leading zeros, `-0`). Only `dump` needs them; values are exact regardless |
| `data_file`, `data_bytes`, `spelling_exceptions_off` | physical |

**Column facts** (`[column X]`; offsets are byte offsets into `hits.bin`, already resolved by `store.h`):

| key | meaning |
|---|---|
| `index`, `type` | schema position; SMALLINT / INTEGER / BIGINT / DATE / TIMESTAMP / VARCHAR |
| `enc`, `width`, `ncodes`, `base` | encoding (section 3); `base` only for `for` |
| `ndistinct` | exact number of distinct values (= `COUNT(DISTINCT x)` over the table) |
| `unique` | 1 iff ndistinct = nrows |
| `constant` | 1 iff ndistinct = 1 (`width=0`) |
| `sorted` | 1 iff codes (therefore values) are non-decreasing in row order |
| `min`, `max` | integers: smallest/largest value (DATE in days, TIMESTAMP in seconds); `min_text`/`max_text` give them as text for DATE/TIMESTAMP |
| `sum` | integers: exact SUM over all rows, a decimal that may exceed int64 (`fact_i128`) |
| `hist` | 1 iff a histogram is stored: `hist()[c]` = number of rows with code c (uint32, `ncodes` entries); present iff ncodes ≤ 65536 |
| `zones_off` | zone map: `zone_min(z)`, `zone_max(z)` = min/max code over rows [z*zone_rows, (z+1)*zone_rows), for every column |
| `codes_off`, `codes_bytes`, `dict_off`, `hist_off` | physical locations |
| strings: `empty_rows` | number of rows with `''` |
| strings: `empty_code` | 0 if `''` occurs, else -1 |
| strings: `minlen`, `maxlen` | min/max byte length over distinct values |
| strings: `total_len` | sum of byte lengths over all rows |
| strings: `dict_bytes` | sum of byte lengths of the distinct values (size of `materialize()` output) |
| strings: `ascii` | 1 iff every byte of every value is < 0x80 |
| strings: `valid_utf8` | 1 iff every value is valid UTF-8 (no overlongs/surrogates) |
| strings: `min_text`, `max_text` | display only: smallest/largest value, escaped and truncated to 200 bytes |
| strings: `sdict_block`, `sdict_huff_off`, `sdict_boff_off`, `sdict_data_off`, `sdict_data_bytes` | physical |

Typical uses: unfiltered `COUNT(DISTINCT x)` = `ndistinct`; unfiltered `SUM/AVG(x)` = `sum`/nrows; unfiltered
`COUNT(*) GROUP BY x` for small code spaces = `hist`; `x <> 0` counts from `hist`; selectivity estimates from `hist`.
**Zone maps** let you skip zones for range filters on clustered columns (CounterID, and EventDate/EventTime inside a
counter) or check quickly that a code cannot occur in a zone.

## 6. Reading efficiently from many threads

* Everything is `mmap`ed `MAP_SHARED` read-only, so any number of threads may read any array concurrently. `Store`,
  `Column` and `StrDict` are immutable after construction and cheap to copy. Open them once, before starting threads.
* Partition rows into morsels (e.g. 16384 = `zone_rows`, or `nrows/(4*threads)`) handed out through an atomic counter.
  Rows are independent. Aligning morsels to 64 rows keeps every thread's code reads cache-line aligned for all widths.
* Code arrays are dense and aligned: inner loops over `const uint8_t*`/`uint16_t*`/`uint32_t*` vectorize (AVX-512 is
  available). Combine filters on several columns in one pass, or build a selection vector per morsel.
* The first touch of each 4 KB page costs a minor page fault (the kernel maps 64 KB per fault). This is negligible
  for code arrays. For very hot repeated runs you can pre-fault with `madvise(MADV_WILLNEED)` on the array ranges.
* Write generic code: `col.visit_codes([&](auto* codes){ ... })` instantiates your kernel for the actual width,
  because widths can differ between stores (e.g. UserID is `dict`/4 bytes here but could be 4 or 8 elsewhere).
  Branch on `enc` once per query.
* String dictionaries: decode per block in parallel (blocks are independent). Keep one `std::vector<char>` scratch
  buffer per thread.

## 7. Snippets (fragments, not a complete program)

```cpp
#include "store.h"
adb::Store st = adb::Store::open(dir);
adb::Column cid = st.column("CounterID"), dt = st.column("EventDate"), url = st.column("URL");

// Contiguous row range for CounterID = 62 (CounterID is sorted: check the fact before relying on it)
uint64_t lo = 0, hi = 0;
if (cid.sorted()) {
  int64_t k = cid.find_code(62);
  if (k >= 0) cid.visit_codes([&](auto* c) {
    using T = std::remove_pointer_t<decltype(c)>;
    lo = std::lower_bound(c, c + st.nrows(), (T)k) - c;
    hi = std::upper_bound(c, c + st.nrows(), (T)k) - c;
  });
}
// EventDate BETWEEN '2013-07-01' AND '2013-07-31' as a code range
uint64_t dlo = dt.lower_code(adb::parse_date("2013-07-01")), dhi = dt.upper_code(adb::parse_date("2013-07-31"));
// ... row passes iff dlo <= dt_code[r] && dt_code[r] < dhi

// URL LIKE '%google%': predicate per distinct string -> bitmap over codes
const adb::StrDict& d = url.str_dict();
std::vector<uint8_t> match(url.ncodes, 0);
// per thread t over a block range [b0, b1):
std::vector<char> buf;
for (uint64_t b = b0; b < b1; b++)
  d.decode_block(b, buf, [&](uint64_t c, const char* s, size_t n) { match[c] = memmem(s, n, "google", 6) != nullptr; });
// then: url.visit_codes([&](auto* c){ for (r...) if (match[c[r]]) ... });

// Output of a value
int64_t v = col.value_of(code);              // integers / DATE days / TIMESTAMP seconds
std::string s = url.string_of(code);         // strings
std::string when = adb::timestamp_str(st.column("EventTime").value(row));
```

## 8. The development store (illustration only — 1,100,000 rows, 296 MB)

Values below are for the development data. Other stores will have other encodings, widths, ranges and counts.

| # | column | type | enc | width | ncodes | ndistinct | min .. max (ints) / maxlen (strings) | notes |
|---|---|---|---|---|---|---|---|---|
| 0 | WatchID | BIGINT | for | 8 | 4611683953894374200 | 1100000 | 4611687987885605089 .. 9223371941779979288 | unique |
| 1 | JavaEnable | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 2 | Title | VARCHAR | sdict | 4 | 353731 | 353731 | maxlen 1032, empty rows 288572 |  |
| 3 | GoodEvent | SMALLINT | for | 0 | 1 | 1 | 1 .. 1 | constant sorted hist |
| 4 | EventTime | TIMESTAMP | for | 4 | 2592000 | 348983 | 2013-07-01 20:00:00 .. 2013-07-31 19:59:59 |  |
| 5 | EventDate | DATE | for | 1 | 30 | 9 | 2013-07-02 .. 2013-07-31 | hist |
| 6 | CounterID | INTEGER | dict | 1 | 150 | 150 | 17 .. 7525 | sorted hist |
| 7 | ClientIP | INTEGER | for | 4 | 4294906278 | 423113 | -2147423676 .. 2147482601 |  |
| 8 | RegionID | INTEGER | dict | 2 | 2435 | 2435 | 1 .. 131069 | hist |
| 9 | UserID | BIGINT | dict | 4 | 560324 | 560324 | -9223178030934747259 .. 9223305987483385459 |  |
| 10 | CounterClass | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | sorted hist |
| 11 | OS | SMALLINT | for | 1 | 160 | 73 | 0 .. 159 | hist |
| 12 | UserAgent | SMALLINT | for | 1 | 114 | 38 | 0 .. 113 | hist |
| 13 | URL | VARCHAR | sdict | 4 | 587267 | 587267 | maxlen 2026, empty rows 74 |  |
| 14 | Referer | VARCHAR | sdict | 4 | 535560 | 535560 | maxlen 2728, empty rows 142060 |  |
| 15 | IsRefresh | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 16 | RefererCategoryID | SMALLINT | for | 2 | 16262 | 552 | 0 .. 16261 | hist |
| 17 | RefererRegionID | INTEGER | dict | 2 | 403 | 403 | 0 .. 109827 | hist |
| 18 | URLCategoryID | SMALLINT | for | 2 | 16374 | 364 | 0 .. 16373 | hist |
| 19 | URLRegionID | INTEGER | dict | 2 | 300 | 300 | 0 .. 114750 | hist |
| 20 | ResolutionWidth | SMALLINT | for | 2 | 6157 | 913 | 0 .. 6156 | hist |
| 21 | ResolutionHeight | SMALLINT | for | 2 | 7021 | 1410 | 0 .. 7020 | hist |
| 22 | ResolutionDepth | SMALLINT | for | 1 | 38 | 5 | 0 .. 37 | hist |
| 23 | FlashMajor | SMALLINT | for | 1 | 23 | 10 | 0 .. 22 | hist |
| 24 | FlashMinor | SMALLINT | for | 1 | 14 | 9 | 0 .. 13 | hist |
| 25 | FlashMinor2 | VARCHAR | sdict | 1 | 52 | 52 | maxlen 8, empty rows 145271 | hist |
| 26 | NetMajor | SMALLINT | for | 1 | 6 | 5 | 0 .. 5 | hist |
| 27 | NetMinor | SMALLINT | for | 1 | 8 | 4 | 0 .. 7 | hist |
| 28 | UserAgentMajor | SMALLINT | dict | 1 | 38 | 38 | 0 .. 922 | hist |
| 29 | UserAgentMinor | VARCHAR | sdict | 1 | 50 | 50 | maxlen 4, empty rows 0 | hist |
| 30 | CookieEnable | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 31 | JavascriptEnable | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 32 | IsMobile | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 33 | MobilePhone | SMALLINT | for | 1 | 119 | 27 | 0 .. 118 | hist |
| 34 | MobilePhoneModel | VARCHAR | sdict | 1 | 67 | 67 | maxlen 20, empty rows 1056323 | hist |
| 35 | Params | VARCHAR | sdict | 1 | 2 | 2 | maxlen 9, empty rows 1099999 | hist |
| 36 | IPNetworkID | INTEGER | dict | 2 | 27486 | 27486 | 1 .. 4194255 | hist |
| 37 | TraficSourceID | SMALLINT | for | 1 | 13 | 10 | -1 .. 11 | hist |
| 38 | SearchEngineID | SMALLINT | for | 1 | 256 | 57 | 0 .. 255 | hist |
| 39 | SearchPhrase | VARCHAR | sdict | 4 | 125678 | 125678 | maxlen 1479, empty rows 952792 |  |
| 40 | AdvEngineID | SMALLINT | for | 1 | 53 | 6 | 0 .. 52 | hist |
| 41 | IsArtifical | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 42 | WindowClientWidth | SMALLINT | for | 2 | 6131 | 2005 | 0 .. 6130 | hist |
| 43 | WindowClientHeight | SMALLINT | for | 2 | 15012 | 1766 | 0 .. 15011 | hist |
| 44 | ClientTimeZone | SMALLINT | dict | 1 | 77 | 77 | -976 .. 976 | hist |
| 45 | ClientEventTime | BIGINT | for | 4 | 1846224957 | 367300 | 31525203 .. 1877750159 |  |
| 46 | SilverlightVersion1 | SMALLINT | for | 1 | 22 | 7 | 0 .. 21 | hist |
| 47 | SilverlightVersion2 | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 48 | SilverlightVersion3 | INTEGER | dict | 1 | 38 | 38 | 0 .. 65059 | hist |
| 49 | SilverlightVersion4 | SMALLINT | for | 1 | 9 | 4 | 0 .. 8 | hist |
| 50 | PageCharset | VARCHAR | sdict | 1 | 5 | 5 | maxlen 20, empty rows 71801 | hist |
| 51 | CodeVersion | INTEGER | dict | 1 | 5 | 5 | 0 .. 2015 | hist |
| 52 | IsLink | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 53 | IsDownload | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 54 | IsNotBounce | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 55 | FUniqID | BIGINT | dict | 4 | 502677 | 502677 | 0 .. 9223345900763793041 |  |
| 56 | OriginalURL | VARCHAR | sdict | 4 | 126775 | 126775 | maxlen 3722, empty rows 947957 |  |
| 57 | HID | INTEGER | for | 4 | 1073741033 | 1064767 | 0 .. 1073741032 |  |
| 58 | IsOldCounter | SMALLINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 59 | IsEvent | SMALLINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 60 | IsParameter | SMALLINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 61 | DontCountHits | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 62 | WithHash | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 63 | HitColor | VARCHAR | sdict | 1 | 3 | 3 | maxlen 1, empty rows 0 | hist |
| 64 | LocalEventTime | BIGINT | for | 4 | 2592000 | 349098 | 1372708800 .. 1375300799 |  |
| 65 | Age | SMALLINT | for | 1 | 56 | 6 | 0 .. 55 | hist |
| 66 | Sex | SMALLINT | for | 1 | 3 | 3 | 0 .. 2 | hist |
| 67 | Income | SMALLINT | for | 1 | 4 | 4 | 0 .. 3 | hist |
| 68 | Interests | SMALLINT | for | 2 | 16384 | 5062 | 0 .. 16383 | hist |
| 69 | Robotness | SMALLINT | for | 1 | 256 | 256 | 0 .. 255 | hist |
| 70 | RemoteIP | INTEGER | for | 4 | 4294960360 | 408130 | -2147482383 .. 2147477976 |  |
| 71 | WindowName | INTEGER | for | 2 | 65536 | 15284 | -1 .. 65534 | hist |
| 72 | OpenerName | INTEGER | for | 0 | 1 | 1 | -1 .. -1 | constant sorted hist |
| 73 | HistoryLength | SMALLINT | for | 1 | 211 | 78 | -1 .. 209 | hist |
| 74 | BrowserLanguage | VARCHAR | sdict | 1 | 46 | 46 | maxlen 3, empty rows 0 | hist |
| 75 | BrowserCountry | VARCHAR | sdict | 1 | 48 | 48 | maxlen 4, empty rows 0 | hist |
| 76 | SocialNetwork | VARCHAR | sdict | 0 | 1 | 1 | maxlen 0, empty rows 1100000 | constant sorted hist |
| 77 | SocialAction | VARCHAR | sdict | 0 | 1 | 1 | maxlen 0, empty rows 1100000 | constant sorted hist |
| 78 | HTTPError | SMALLINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 79 | SendTiming | INTEGER | for | 2 | 30001 | 1681 | 0 .. 30000 | hist |
| 80 | DNSTiming | INTEGER | for | 2 | 30001 | 882 | 0 .. 30000 | hist |
| 81 | ConnectTiming | INTEGER | for | 2 | 30001 | 1390 | 0 .. 30000 | hist |
| 82 | ResponseStartTiming | INTEGER | for | 2 | 30001 | 7853 | 0 .. 30000 | hist |
| 83 | ResponseEndTiming | INTEGER | for | 2 | 30001 | 3784 | 0 .. 30000 | hist |
| 84 | FetchTiming | INTEGER | for | 2 | 30001 | 3088 | 0 .. 30000 | hist |
| 85 | SocialSourceNetworkID | SMALLINT | for | 1 | 21 | 13 | 0 .. 20 | hist |
| 86 | SocialSourcePage | VARCHAR | sdict | 1 | 222 | 222 | maxlen 36, empty rows 1099714 | hist |
| 87 | ParamPrice | BIGINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 88 | ParamOrderID | VARCHAR | sdict | 0 | 1 | 1 | maxlen 0, empty rows 1100000 | constant sorted hist |
| 89 | ParamCurrency | VARCHAR | sdict | 0 | 1 | 1 | maxlen 3, empty rows 0 | constant sorted hist |
| 90 | ParamCurrencyID | SMALLINT | for | 0 | 1 | 1 | 0 .. 0 | constant sorted hist |
| 91 | OpenstatServiceName | VARCHAR | sdict | 1 | 5 | 5 | maxlen 16, empty rows 1084370 | hist |
| 92 | OpenstatCampaignID | VARCHAR | sdict | 2 | 405 | 405 | maxlen 20, empty rows 1084444 | hist |
| 93 | OpenstatAdID | VARCHAR | sdict | 2 | 6527 | 6527 | maxlen 22, empty rows 1084457 | hist |
| 94 | OpenstatSourceID | VARCHAR | sdict | 2 | 615 | 615 | maxlen 39, empty rows 1084657 | hist |
| 95 | UTMSource | VARCHAR | sdict | 1 | 31 | 31 | maxlen 26, empty rows 1080770 | hist |
| 96 | UTMMedium | VARCHAR | sdict | 1 | 15 | 15 | maxlen 16, empty rows 1080828 | hist |
| 97 | UTMCampaign | VARCHAR | sdict | 2 | 340 | 340 | maxlen 65, empty rows 1080804 | hist |
| 98 | UTMContent | VARCHAR | sdict | 1 | 69 | 69 | maxlen 26, empty rows 1099616 | hist |
| 99 | UTMTerm | VARCHAR | sdict | 1 | 58 | 58 | maxlen 71, empty rows 1099285 | hist |
| 100 | FromTag | VARCHAR | sdict | 1 | 44 | 44 | maxlen 14, empty rows 1098835 | hist |
| 101 | HasGCLID | SMALLINT | for | 1 | 2 | 2 | 0 .. 1 | hist |
| 102 | RefererHash | BIGINT | dict | 4 | 581351 | 581351 | -9223319346586086507 .. 9223364195441366691 |  |
| 103 | URLHash | BIGINT | dict | 4 | 662716 | 662716 | -9223336061821927165 .. 9223304826307535382 |  |
| 104 | CLID | INTEGER | dict | 1 | 2 | 2 | 0 .. 626 | hist |
