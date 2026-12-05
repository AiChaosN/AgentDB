#!/usr/bin/env python3
"""B4: real data. Turn 11 ClickBench `hits` partitions (data/parquet/hits_N.parquet: web analytics logs, July 2013,
11M rows) into raw text files and DuckDB oracle databases.     gen.py
   data/h1/      every 10th row of every partition   (1.1M rows)  development sample
   data/h1_shuf/ the same rows in random order                    robustness
   data/h10/     the other nine tenths               (9.9M rows)  unseen validation / timing
Text format (see DATA_HITS.md): one row per line, fields separated by TAB; inside string fields backslash, TAB and
newline are escaped with a backslash. EventTime is 'YYYY-MM-DD HH:MM:SS', EventDate 'YYYY-MM-DD'."""
import os, time
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
FILES = "[" + ",".join(f"'{HERE}/data/parquet/hits_{i}.parquet'" for i in range(11)) + "]"
con = duckdb.connect()
cols = con.execute(f"describe select * from read_parquet('{HERE}/data/parquet/hits_0.parquet', binary_as_string=True)").fetchall()


def typed(cond):
    return (f"SELECT * EXCLUDE (file_row_number) REPLACE (make_date(EventDate) AS EventDate, epoch_ms(EventTime * 1000) AS EventTime) "
            f"FROM read_parquet({FILES}, binary_as_string=True, file_row_number=True) WHERE {cond}")


def esc(c):
    return f"replace(replace(replace({c}, chr(92), chr(92) || chr(92)), chr(9), chr(92) || 't'), chr(10), chr(92) || 'n') AS {c}"


sel = ", ".join(esc(c[0]) if c[1] == "VARCHAR" else
                ("strftime(EventTime, '%Y-%m-%d %H:%M:%S') AS EventTime" if c[0] == "EventTime" else c[0]) for c in cols)
for name, cond, shuffle in (("h1", "file_row_number % 10 = 0", False), ("h1_shuf", "file_row_number % 10 = 0", True),
                            ("h10", "file_row_number % 10 <> 0", False)):
    out = f"{HERE}/data/{name}"; os.makedirs(f"{out}/csv", exist_ok=True)
    db = f"{out}/hits.duckdb"
    for f in (db, db + ".wal"):
        if os.path.exists(f): os.remove(f)
    c = duckdb.connect(db); c.execute("SET threads=16"); t0 = time.time()
    c.execute(f"CREATE TABLE hits AS {typed(cond)}" + (" ORDER BY hash(WatchID, UserID, EventTime, URL)" if shuffle else ""))
    c.execute(f"COPY (SELECT {sel} FROM hits) TO '{out}/csv/hits.tsv' (FORMAT csv, DELIMITER '\t', HEADER false, QUOTE '', ESCAPE '')")
    n = c.execute("SELECT count(*) FROM hits").fetchone()[0]; c.execute("CHECKPOINT"); c.close()
    print(name, n, "rows", round(os.path.getsize(f"{out}/csv/hits.tsv") / 1e9, 2), "GB text",
          round(os.path.getsize(db) / 1e9, 2), "GB duckdb", round(time.time() - t0, 1), "s", flush=True)

with open(f"{HERE}/schema.txt", "w") as f:           # schema listing used for the data contract
    for name, typ, *_ in cols:
        f.write(f"{name} {({'EventDate': 'DATE', 'EventTime': 'TIMESTAMP'}).get(name, typ)}\n")
