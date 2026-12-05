#!/usr/bin/env python3
"""B3: generate the 'pump telemetry' dataset (an unfamiliar schema for the familiarity test).
   gen.py <scale> <out_dir> [--shuffle]
Writes <out_dir>/csv/{site,pump,reading,service}.tbl ('|'-separated, no header) and <out_dir>/pumps.duckdb (oracle).
Deterministic: every value is a function of the row number via DuckDB's hash()."""
import os, sys, time
import duckdb

REGIONS = ["NORTHFORK", "RIDGEWAY", "SALTMARSH", "KESTREL", "AMBERVALE", "LOWMEAD", "HIGHCROFT", "OXBOW", "DUNMORE",
           "WILLOWBEND", "STONEGATE", "REDHILL", "BRAMBLE", "CLAYPIT", "FENWICK", "GREYSTONE", "HOLLOWAY", "IRONBRIDGE",
           "JUNIPER", "KINGSMOOR", "LARKSPUR", "MILLRACE", "NETTLEBED", "ORCHARDS", "PEMBRY"]
MODELS = ["HX-220", "HX-310", "HX-75B", "HX-410", "HX-90", "HX-150C", "HX-500", "HX-35", "AQ-110", "AQ-75B", "AQ-200",
          "AQ-55", "TR-9", "TR-12C", "TR-20", "TR-4", "VK-300", "VK-310L", "VK-90", "MZ-1", "MZ-2", "MZ-3E", "PL-60",
          "PL-80", "PL-100", "BX-7", "BX-11", "BX-13A", "SN-400", "SN-401", "CR-15", "CR-25", "CR-35", "DH-5", "DH-6",
          "GL-70", "GL-71", "QP-8", "QP-9", "ZE-1000"]
NOTES = ["ok"] * 14 + ["spike", "sensor drift", "manual check", "valve 3 open", "low inlet", "restart after outage",
                       "filter clogged", "night tariff", "Druckabfall über Grenzwert", "réglage manuel", "vibration high"]
KINDS = ["INSPECT", "REPAIR", "REPLACE", "CALIBRATE", "FLUSH"]
TECHS = [f"{a}. {b}" for a in "ABCDEJKLMNOR" for b in ["Okafor", "Lindqvist", "Haddad", "Moreau", "Tanaka"]]


def lit(xs):
    return "[" + ",".join("'" + x.replace("'", "''") + "'" for x in xs) + "]"


def main():
    scale, out = int(sys.argv[1]), sys.argv[2]
    shuffle = "--shuffle" in sys.argv
    os.makedirs(f"{out}/csv", exist_ok=True)
    db = f"{out}/pumps.duckdb"
    if os.path.exists(db): os.remove(db)
    con = duckdb.connect(db)
    con.execute("SET threads=32")
    ns, npm, nr, nv = 2000 * scale, 50000 * scale, 6_000_000 * scale, 300_000 * scale
    t0 = time.time()
    con.execute(f"""CREATE TABLE site AS SELECT i::BIGINT AS s_id,
        ('Site ' || lpad(i::VARCHAR, 6, '0') || ' ' || substr(md5(i::VARCHAR), 1, 5))::VARCHAR AS s_name,
        {lit(REGIONS)}[1 + (hash(i * 7) % 25)::INTEGER]::VARCHAR AS s_region,
        ['C','L','S','P'][1 + (hash(i * 13) % 4)::INTEGER]::VARCHAR AS s_soil,
        ((hash(i * 17) % 2400)::INTEGER - 50) AS s_elev_m,
        (DATE '2008-01-01' + (hash(i * 19) % 5000)::INTEGER) AS s_opened
      FROM range(1, {ns} + 1) t(i)""")
    con.execute(f"""CREATE TABLE pump AS SELECT i::BIGINT AS p_id,
        (1 + hash(i * 23) % {ns})::BIGINT AS p_site,
        {lit(MODELS)}[1 + (hash(i * 29) % 40)::INTEGER]::VARCHAR AS p_model,
        (((hash(i * 31) % 9000) + 500)::DECIMAL(10,0) / 100)::DECIMAL(8,2) AS p_rated_kw,
        (DATE '2012-01-01' + (hash(i * 37) % 4000)::INTEGER) AS p_installed,
        ('v' || (1 + hash(i * 41) % 9) || '.' || (hash(i * 43) % 20) || '.' || (hash(i * 47) % 50))::VARCHAR AS p_fw
      FROM range(1, {npm} + 1) t(i)""")
    # readings arrive in time order; pumps interleave; 2 years of data
    con.execute(f"""CREATE TABLE reading AS
      WITH b AS (SELECT j, hash(j * 61) % 100 AS u FROM range(1, {nr} + 1) t(j)),
      c AS (SELECT j, CASE WHEN u < 80 THEN 'R' WHEN u < 95 THEN 'I' WHEN u < 98 THEN 'F' ELSE 'M' END AS st FROM b)
      SELECT j::BIGINT AS r_id,
        (1 + hash(j * 53) % {npm})::BIGINT AS r_pump,
        (DATE '2024-01-01' + ((j - 1) * 731 // {nr})::INTEGER) AS r_day,
        (hash(j * 59) % 1440)::SMALLINT AS r_minute,
        CASE WHEN st = 'R' THEN ((hash(j * 67) % 50000) + 1000)::DECIMAL(12,0) / 100
             WHEN st = 'F' THEN ((hash(j * 67) % 2000))::DECIMAL(12,0) / 100 ELSE 0 END::DECIMAL(10,2) AS r_flow,
        ((15000 + hash(j * 71) % 25000 + CASE WHEN st = 'R' THEN hash(j * 73) % 10000 ELSE 0 END)::DECIMAL(12,0) / 100)::DECIMAL(9,2) AS r_pressure,
        CASE WHEN st = 'R' AND hash(j * 79) % 200 = 0 THEN 0
             WHEN st = 'R' THEN 200 + (hash(j * 83) % 15000)::INTEGER
             WHEN st = 'F' THEN (hash(j * 83) % 300)::INTEGER ELSE 0 END AS r_power,
        st::VARCHAR AS r_state,
        {lit(NOTES)}[1 + (hash(j * 89) % {len(NOTES)})::INTEGER]::VARCHAR AS r_note
      FROM c""")
    con.execute(f"""CREATE TABLE service AS SELECT k::BIGINT AS v_id,
        (1 + hash(k * 97) % {npm})::BIGINT AS v_pump,
        (DATE '2023-01-01' + (hash(k * 101) % 1095)::INTEGER) AS v_day,
        {lit(KINDS)}[1 + (hash(k * 103) % 5)::INTEGER]::VARCHAR AS v_kind,
        (((hash(k * 107) % 400000) + 500)::DECIMAL(12,0) / 100)::DECIMAL(10,2) AS v_cost,
        {lit(TECHS)}[1 + (hash(k * 109) % {len(TECHS)})::INTEGER]::VARCHAR AS v_tech
      FROM range(1, {nv} + 1) t(k)""")
    for t, key in (("site", "s_id"), ("pump", "p_id"), ("reading", "r_id"), ("service", "v_id")):
        order = f"hash({key} * 7919 + 13)" if shuffle else key
        con.execute(f"COPY (SELECT * FROM {t} ORDER BY {order}) TO '{out}/csv/{t}.tbl' "
                    f"(FORMAT csv, DELIMITER '|', HEADER false, QUOTE '\"', DATEFORMAT '%Y-%m-%d')")
    con.execute("CHECKPOINT"); con.close()
    print(f"scale {scale}{' shuffled' if shuffle else ''}: {nr:,} readings in {time.time() - t0:.1f} s")


if __name__ == "__main__":
    main()
