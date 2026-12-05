# Data document — the contract between the data and generated code

This document is the *only* statement of what generated query programs may rely on.
Everything listed under "Guaranteed" holds for every dataset the programs will ever be run on.
Anything you merely *observe* in a particular file (see "Not guaranteed") is not part of the contract.

## Files

A dataset is a directory with one file per table, in one of two formats:

| format | directory | file name |
|---|---|---|
| delimited text | `<dataset>/csv/`   | `<table>.tbl`   |
| JSON Lines     | `<dataset>/jsonl/` | `<table>.jsonl` |

Both directories hold exactly the same logical rows. Files range from a few KB to tens of GB.

## Schema (column order = field order in the `.tbl` files)

```
part     ( p_partkey BIGINT, p_name VARCHAR(55), p_mfgr CHAR(25), p_brand CHAR(10), p_type VARCHAR(25),
           p_size INTEGER, p_container CHAR(10), p_retailprice DECIMAL(15,2), p_comment VARCHAR(23) )
           PRIMARY KEY (p_partkey)
supplier ( s_suppkey BIGINT, s_name CHAR(25), s_address VARCHAR(40), s_nationkey INTEGER, s_phone CHAR(15),
           s_acctbal DECIMAL(15,2), s_comment VARCHAR(101) )
           PRIMARY KEY (s_suppkey); s_nationkey -> nation
partsupp ( ps_partkey BIGINT, ps_suppkey BIGINT, ps_availqty BIGINT, ps_supplycost DECIMAL(15,2), ps_comment VARCHAR(199) )
           PRIMARY KEY (ps_partkey, ps_suppkey); ps_partkey -> part; ps_suppkey -> supplier
customer ( c_custkey BIGINT, c_name VARCHAR(25), c_address VARCHAR(40), c_nationkey INTEGER, c_phone CHAR(15),
           c_acctbal DECIMAL(15,2), c_mktsegment CHAR(10), c_comment VARCHAR(117) )
           PRIMARY KEY (c_custkey); c_nationkey -> nation
orders   ( o_orderkey BIGINT, o_custkey BIGINT, o_orderstatus CHAR(1), o_totalprice DECIMAL(15,2), o_orderdate DATE,
           o_orderpriority CHAR(15), o_clerk CHAR(15), o_shippriority INTEGER, o_comment VARCHAR(79) )
           PRIMARY KEY (o_orderkey); o_custkey -> customer
lineitem ( l_orderkey BIGINT, l_partkey BIGINT, l_suppkey BIGINT, l_linenumber BIGINT, l_quantity DECIMAL(15,2),
           l_extendedprice DECIMAL(15,2), l_discount DECIMAL(15,2), l_tax DECIMAL(15,2), l_returnflag CHAR(1),
           l_linestatus CHAR(1), l_shipdate DATE, l_commitdate DATE, l_receiptdate DATE, l_shipinstruct CHAR(25),
           l_shipmode CHAR(10), l_comment VARCHAR(44) )
           PRIMARY KEY (l_orderkey, l_linenumber); l_orderkey -> orders; (l_partkey, l_suppkey) -> partsupp
nation   ( n_nationkey INTEGER, n_name CHAR(25), n_regionkey INTEGER, n_comment VARCHAR(152) )
           PRIMARY KEY (n_nationkey); n_regionkey -> region
region   ( r_regionkey INTEGER, r_name CHAR(25), r_comment VARCHAR(152) )
           PRIMARY KEY (r_regionkey)
```

## Guaranteed

**Logical (both formats)**
- Primary keys are unique; foreign keys reference existing rows; there are no NULLs.
- Integer values fit their declared type. All key columns are positive.
- `CHAR(n)` / `VARCHAR(n)` values are at most *n* bytes, stored without padding (so `CHAR(1)` is exactly one byte).
- `DECIMAL(15,2)` values have at most 13 integer digits and may be negative.
- Dates are valid Gregorian dates with a 4-digit year.

**Delimited text (`.tbl`)**
- One row per line; every line (including the last) ends with a single `\n`; no header; no blank lines.
- Fields are separated by `|`; there is no trailing delimiter and no quoting or escaping:
  field values never contain `|` or a line break. Encoding is UTF-8.
- `INTEGER` / `BIGINT`: optional `-`, then decimal digits only.
- `DECIMAL(15,2)`: optional `-`, one or more integer digits, `.`, exactly two fractional digits (`17.00`, `0.04`, `-999.98`).
- `DATE`: exactly ten bytes, `YYYY-MM-DD`.

**JSON Lines (`.jsonl`)**
- One JSON object per line; every line ends with a single `\n`; each line is valid JSON (RFC 8259) in UTF-8.
- Each object is flat and contains every column of the table exactly once as a key, and no other keys.
- `INTEGER` / `BIGINT`: JSON integers (no fraction, no exponent).
- `DECIMAL(15,2)`: JSON numbers in plain decimal notation — no exponent, 0 to 2 fractional digits
  (`17.0`, `0.1`, `21168.23` are all possible spellings).
- `DATE`: a JSON string `"YYYY-MM-DD"`.
- `CHAR` / `VARCHAR`: JSON strings. Standard JSON escapes (`\"`, `\\`, `\uXXXX`, ...) are legal and may occur.

## Not guaranteed (do not rely on these without a runtime guard)

- **Row order.** No file is guaranteed to be sorted or clustered on anything.
- **JSON layout.** Key order inside an object, and the presence or absence of insignificant whitespace
  between tokens, may differ from file to file and from line to line.
- **Data distribution.** Row counts, key ranges and density, number of distinct values, the particular
  strings that occur in a column, min/max of dates and amounts, string lengths below the declared maximum.
