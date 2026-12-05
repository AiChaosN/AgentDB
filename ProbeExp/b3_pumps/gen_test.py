#!/usr/bin/env python3
"""Test data for the pump-telemetry programs, created AFTER the programs are frozen (run p3_generate.py first).
   gen_test.py <variant> <out_dir>      variant: fresh | sparse | wide | strings | tiny | single | noservice
Every variant conforms to DATA_PUMPS.md ("Guaranteed") and breaks things that are "Not guaranteed":
   fresh      3x the development size, other values (different hash salts), rows in random order
   sparse     every key multiplied by a large prime plus an offset (no dense key ranges), random row order
   wide       values at the edges of the declared types, days between 1850 and 2150 in no order
   strings    thousands of distinct regions, models, kinds, notes and states; non-ASCII text; odd firmware strings
   tiny       3 sites, 5 pumps, 40 readings, 6 services          single   one row per table
   noservice  the development-size data with an empty service table
Writes <out_dir>/csv/*.tbl and <out_dir>/pumps.duckdb (the reference)."""
import os, sys, time
import duckdb
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gen import REGIONS, MODELS, NOTES, KINDS, TECHS, lit


def main():
    variant, out = sys.argv[1], sys.argv[2]
    os.makedirs(f"{out}/csv", exist_ok=True)
    db = f"{out}/pumps.duckdb"
    if os.path.exists(db): os.remove(db)
    con = duckdb.connect(db); con.execute("SET threads=16")
    scale = {"fresh": 3}.get(variant, 1)
    ns, npm, nr, nv = 2000 * scale, 50000 * scale, 6_000_000 * scale, 300_000 * scale
    if variant == "tiny": ns, npm, nr, nv = 3, 5, 40, 6
    if variant == "single": ns, npm, nr, nv = 1, 1, 1, 1
    if variant == "noservice": nv = 0
    S = 1000 if variant in ("fresh", "sparse", "wide", "strings", "noservice") else 0      # salt: other values than the dev data
    W, T = variant == "wide", variant == "strings"
    day = lambda h, base, span: f"(DATE '1850-01-01' + ({h} % 109572)::INTEGER)" if W else f"(DATE '{base}' + ({h} % {span})::INTEGER)"
    t0 = time.time()
    region = (f"('R' || (hash(i * 7 + {S}) % 5000)::VARCHAR || CASE WHEN hash(i * 5) % 3 = 0 THEN ' Öst' ELSE '' END)" if T
              else f"{lit(REGIONS)}[1 + (hash(i * 7 + {S}) % 25)::INTEGER]")
    soil = (f"chr(48 + (hash(i * 13 + {S}) % 43)::INTEGER)" if T else f"['C','L','S','P'][1 + (hash(i * 13 + {S}) % 4)::INTEGER]")
    con.execute(f"""CREATE TABLE site AS SELECT i::BIGINT AS s_id,
        ('Site ' || lpad(i::VARCHAR, 6, '0') || ' ' || substr(md5((i + {S})::VARCHAR), 1, 5))::VARCHAR AS s_name,
        {region}::VARCHAR AS s_region, {soil}::VARCHAR AS s_soil,
        {'((hash(i * 17) % 4294967296)::BIGINT - 2147483648)::INTEGER' if W else f'((hash(i * 17 + {S}) % 2400)::INTEGER - 50)'} AS s_elev_m,
        {day(f'hash(i * 19 + {S})', '2008-01-01', 5000)} AS s_opened
      FROM range(1, {ns} + 1) t(i)""")
    model = (f"(['HX-','AQ-','','H','ÅX-','hx-'][1 + (hash(i * 3) % 6)::INTEGER] || (hash(i * 29 + {S}) % 30000)::VARCHAR)" if T
             else f"{lit(MODELS)}[1 + (hash(i * 29 + {S}) % 40)::INTEGER]")
    fw = (f"CASE hash(i * 5) % 4 WHEN 0 THEN 'beta' || (hash(i * 41) % 900)::VARCHAR WHEN 1 THEN '.x' || (hash(i * 43) % 90)::VARCHAR "
          f"WHEN 2 THEN 'v' || (hash(i * 41) % 500)::VARCHAR || '.0' ELSE 'ü' || (hash(i * 47) % 50)::VARCHAR || '.1.2' END" if T
          else f"('v' || (1 + hash(i * 41 + {S}) % 9) || '.' || (hash(i * 43) % 20) || '.' || (hash(i * 47) % 50))")
    kw = ("((hash(i * 31) % 199999999)::DECIMAL(12,0) / 100 - 999999.99)" if W else f"(((hash(i * 31 + {S}) % 9000) + 500)::DECIMAL(10,0) / 100)")
    con.execute(f"""CREATE TABLE pump AS SELECT i::BIGINT AS p_id, (1 + hash(i * 23 + {S}) % {ns})::BIGINT AS p_site,
        {model}::VARCHAR AS p_model, {kw}::DECIMAL(8,2) AS p_rated_kw,
        {day(f'hash(i * 37 + {S})', '2012-01-01', 4000)} AS p_installed, ({fw})::VARCHAR AS p_fw
      FROM range(1, {npm} + 1) t(i)""")
    state = (f"chr(48 + (hash(j * 61 + {S}) % 75)::INTEGER)" if T else
             f"CASE WHEN hash(j * 61 + {S}) % 100 < 80 THEN 'R' WHEN hash(j * 61 + {S}) % 100 < 95 THEN 'I' WHEN hash(j * 61 + {S}) % 100 < 98 THEN 'F' ELSE 'M' END")
    note = (f"CASE WHEN hash(j * 89) % 4 = 0 THEN 'ok' ELSE 'n' || (hash(j * 89 + {S}) % 200000)::VARCHAR || "
            f"['', ' sensor über', ' réglage manuel', ' valve 3', ' ok ok'][1 + (hash(j * 3) % 5)::INTEGER] END" if T
            else f"{lit(NOTES)}[1 + (hash(j * 89 + {S}) % {len(NOTES)})::INTEGER]")
    if W:
        rday, minute = "(DATE '1850-01-01' + (hash(j * 57) % 109572)::INTEGER)", "((hash(j * 59) % 65536)::INTEGER - 32768)::SMALLINT"
        flow = "((hash(j * 67) % 10099999999)::DECIMAL(14,0) / 100 - 1000000)"           # -1,000,000.00 .. 99,999,999.98
        pres = "((hash(j * 71) % 1009999999)::DECIMAL(14,0) / 100 - 100000)"             # -100,000.00 .. 9,999,999.98
        power = "(hash(j * 83) % 2147483648)::INTEGER * CASE WHEN hash(j * 79) % 10 = 0 THEN -1 ELSE 1 END"
    else:
        rday, minute = f"(DATE '2024-01-01' + ((j - 1) * 731 // {max(nr, 1)})::INTEGER)", f"(hash(j * 59 + {S}) % 1440)::SMALLINT"
        flow = f"CASE WHEN st = 'R' THEN ((hash(j * 67 + {S}) % 50000) + 1000)::DECIMAL(12,0) / 100 WHEN st = 'F' THEN ((hash(j * 67) % 2000))::DECIMAL(12,0) / 100 ELSE 0 END"
        pres = f"((15000 + hash(j * 71 + {S}) % 25000 + CASE WHEN st = 'R' THEN hash(j * 73) % 10000 ELSE 0 END)::DECIMAL(12,0) / 100)"
        power = (f"CASE WHEN st = 'R' AND hash(j * 79 + {S}) % 200 = 0 THEN 0 WHEN st = 'R' THEN 200 + (hash(j * 83 + {S}) % 15000)::INTEGER "
                 f"WHEN st = 'F' THEN (hash(j * 83) % 300)::INTEGER ELSE 0 END")
    con.execute(f"""CREATE TABLE reading AS WITH c AS (SELECT j, {state} AS st FROM range(1, {nr} + 1) t(j))
      SELECT j::BIGINT AS r_id, (1 + hash(j * 53 + {S}) % {npm})::BIGINT AS r_pump, {rday} AS r_day, {minute} AS r_minute,
        ({flow})::DECIMAL(10,2) AS r_flow, ({pres})::DECIMAL(9,2) AS r_pressure, ({power})::INTEGER AS r_power,
        st::VARCHAR AS r_state, ({note})::VARCHAR AS r_note FROM c""")
    kind = (f"CASE WHEN hash(k * 3) % 5 = 0 THEN {lit(KINDS)}[1 + (hash(k * 103) % 5)::INTEGER] ELSE 'K' || (hash(k * 103 + {S}) % 3000)::VARCHAR END" if T
            else f"{lit(KINDS)}[1 + (hash(k * 103 + {S}) % 5)::INTEGER]")
    cost = ("((hash(k * 107) % 10099999999)::DECIMAL(14,0) / 100 - 1000000)" if W else f"(((hash(k * 107 + {S}) % 400000) + 500)::DECIMAL(12,0) / 100)")
    con.execute(f"""CREATE TABLE service AS SELECT k::BIGINT AS v_id, (1 + hash(k * 97 + {S}) % {npm})::BIGINT AS v_pump,
        {day(f'hash(k * 101 + {S})', '2023-01-01', 1095)} AS v_day, ({kind})::VARCHAR AS v_kind, ({cost})::DECIMAL(10,2) AS v_cost,
        {lit(TECHS)}[1 + (hash(k * 109 + {S}) % {len(TECHS)})::INTEGER]::VARCHAR AS v_tech
      FROM range(1, {nv} + 1) t(k)""")
    if variant == "sparse":                         # remap every key and every reference to it
        con.execute("UPDATE site SET s_id = s_id * 1000003 + 7")
        con.execute("UPDATE pump SET p_id = p_id * 999983 + 11, p_site = p_site * 1000003 + 7")
        con.execute("UPDATE reading SET r_id = r_id * 7919 + 3, r_pump = r_pump * 999983 + 11")
        con.execute("UPDATE service SET v_id = v_id * 104729 + 1, v_pump = v_pump * 999983 + 11")
    shuffle = variant in ("fresh", "sparse", "wide", "strings")
    for t, key in (("site", "s_id"), ("pump", "p_id"), ("reading", "r_id"), ("service", "v_id")):
        bad = con.execute(f"SELECT count(*) FROM (SELECT * FROM {t}) x WHERE " + " OR ".join(
            f"contains({c}, '|') OR contains({c}, '\"') OR contains({c}, chr(10)) OR {c} = ''" for c, ty in
            con.execute(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{t}'").fetchall() if ty == "VARCHAR") if True else "").fetchone()[0] \
            if any(ty == "VARCHAR" for _, ty in con.execute(f"SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '{t}'").fetchall()) else 0
        assert bad == 0, (t, bad, "string violates the format contract")
        order = f"hash({key} * 7919 + 13)" if shuffle else key
        con.execute(f"COPY (SELECT * FROM {t} ORDER BY {order}) TO '{out}/csv/{t}.tbl' (FORMAT csv, DELIMITER '|', HEADER false, QUOTE '', ESCAPE '', DATEFORMAT '%Y-%m-%d')")
    lens = con.execute("SELECT max(strlen(s_region)), max(strlen(s_soil)), (SELECT max(strlen(p_model)) FROM pump), (SELECT max(strlen(p_fw)) FROM pump), "
                       "(SELECT max(strlen(r_note)) FROM reading), (SELECT max(strlen(r_state)) FROM reading), (SELECT max(strlen(v_kind)) FROM service) FROM site").fetchone()
    assert all(a is None or a <= b for a, b in zip(lens, (16, 1, 16, 12, 40, 1, 12))), ("byte lengths exceed the schema", lens)
    con.execute("CHECKPOINT"); con.close()
    print(f"{variant}: {ns} sites, {npm} pumps, {nr} readings, {nv} services; max byte lengths {lens}; {time.time() - t0:.1f} s", flush=True)


if __name__ == "__main__":
    main()
