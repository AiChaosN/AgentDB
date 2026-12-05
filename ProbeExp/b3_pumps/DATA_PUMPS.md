# Data document — pump telemetry (the contract between the data and generated code)

This document is the *only* statement of what generated programs may rely on. Everything under "Guaranteed" holds for
every dataset the programs will ever be run on. Anything you merely *observe* in a particular file is not part of the contract.

## Files
A dataset is a directory `<dataset>/csv/` with one file per table: `site.tbl`, `pump.tbl`, `reading.tbl`, `service.tbl`.
Files range from a few MB to tens of GB.

## Schema (column order = field order in the files)
```
site    ( s_id BIGINT, s_name VARCHAR(30), s_region VARCHAR(16), s_soil CHAR(1), s_elev_m INTEGER, s_opened DATE )
          PRIMARY KEY (s_id)
pump    ( p_id BIGINT, p_site BIGINT, p_model VARCHAR(16), p_rated_kw DECIMAL(8,2), p_installed DATE, p_fw VARCHAR(12) )
          PRIMARY KEY (p_id); p_site -> site
reading ( r_id BIGINT, r_pump BIGINT, r_day DATE, r_minute SMALLINT, r_flow DECIMAL(10,2), r_pressure DECIMAL(9,2),
          r_power INTEGER, r_state CHAR(1), r_note VARCHAR(40) )
          PRIMARY KEY (r_id); r_pump -> pump
service ( v_id BIGINT, v_pump BIGINT, v_day DATE, v_kind VARCHAR(12), v_cost DECIMAL(10,2), v_tech VARCHAR(24) )
          PRIMARY KEY (v_id); v_pump -> pump
```
A pump is installed at one site; a reading is one measurement of one pump; a service is one maintenance visit to one pump.

## Guaranteed
**Logical**
- Primary keys are unique; foreign keys reference existing rows; there are no NULLs. All key columns are positive.
- Integer values fit their declared type. `CHAR(n)` / `VARCHAR(n)` values are at most *n* bytes (UTF-8), stored without
  padding (so `CHAR(1)` is exactly one byte) and never empty.
- `DECIMAL(p,2)` values have at most p-2 integer digits and may be negative. Dates are valid Gregorian dates, 4-digit year.

**Format**
- One row per line; every line (including the last) ends with a single `\n`; no header; no blank lines.
- Fields are separated by `|`; no trailing delimiter; no quoting or escaping: field values never contain `|`, `"` or a line break.
- Integers: optional `-`, then decimal digits only. Decimals: optional `-`, one or more integer digits, `.`, exactly two
  fractional digits. Dates: exactly ten bytes, `YYYY-MM-DD`. Strings: UTF-8, may contain non-ASCII characters.

## Not guaranteed (do not rely on these without a runtime check)
- **Row order.** No file is guaranteed to be sorted or clustered on anything.
- **Data distribution.** Row counts, key ranges and density, the number of distinct values, which strings occur in a column,
  min/max of any column, string lengths below the declared maximum, correlations between columns.
