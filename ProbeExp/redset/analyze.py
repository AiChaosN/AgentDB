#!/usr/bin/env python3
"""Where the break-even line falls on a real query log: Redset (three months of query metadata of 200 serverless and
200 provisioned Amazon Redshift instances, van Renen et al., VLDB 2024; CC BY-NC 4.0; data/REDSET_README.md).

   .venv/bin/python redset/analyze.py [serverless|provisioned ...]      -> results/redset.json
   .venv/bin/python redset/analyze.py examples [serverless|provisioned ...]   only the histories of the demo's replay

What is computed, per data set (pooled over its instances, and the median over instances):
  * templates: one per (instance, feature_fingerprint). The fingerprint is Redset's proxy for "same query up to its
    literals"; its README says it overestimates repetition, so every count below favours generated code.
  * which templates pay: generating a program at the template's first execution is cheaper than never generating.
  * four admission policies replayed over the log in arrival order:
      never   the engine answers everything
      always  a program is generated when a template is first seen (what the runtime did before the rule existed)
      ski     generated once the engine cost the template has accumulated reaches theta x the generation cost.
              `rule` is theta = 1 / (1 - 1/s): the saving a program would have brought so far equals its cost, the
              ski-rental break-even when buying leaves a residual cost (at most 2 - 1/s times the offline optimum).
              Fixed thetas are reported next to it.
      oracle  per template, the cheaper of never and always (needs the future)
The cost model is the paper's: an execution that took the engine t seconds costs t*p dollars; a program answers it in
t/s seconds; a generation costs c dollars and its program is ready T seconds after it is requested. c, T and s are the
medians measured on the unseen pump workload (results/summary_r6.json); p is the paper's $2 per machine-hour. That
every template gets the median speed-up is an assumption (1 of the 5 pump templates got none), and Redshift's seconds
are not this machine's: the numbers place the line on a real distribution of repetition, they are not a prediction for
Redshift.
Scope: select statements that were not aborted, read at least one permanent table and no external or system table.
Result-cache hits carry no fingerprint in Redset and cost the engine nothing; they are outside."""
import json, os, statistics as st, sys, time
import duckdb

X = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(X, "redset", "data")
PRICE = 2.0 / 3600                                   # dollars per second of engine or program time
THETAS = (0.25, 0.5, 1.0, 2.0, 4.0)
HOURS = (0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 1, 3, 10, 30, 100, 300)    # accumulated engine hours of a template


def settings():
    """Generation settings from the measured medians: Claude Code first stage, the open harness' first stage, and
    Claude Code first + optimizing stage."""
    s = json.load(open(os.path.join(X, "results", "summary_r6.json")))
    h = s["harness"]
    cc, mini = h["cc"], h["mini"]                     # gen.quick_usd / quick_s are [min, median, max] over the 15 first stages
    opt_usd = st.median(v["opt_usd"] for v in s["pumps"].values())
    opt_s = st.median(v["opt_s"] for v in s["pumps"].values())
    c1, T1 = cc["gen"]["quick_usd"][1], cc["gen"]["quick_s"][1]
    tuned = (s.get("pumps_tuned") or {}).get("cc")          # the same programs against DuckDB on a denormalized table
    extra = {} if not tuned else {
        "first_tuned": {"c": c1, "T": T1, "s": tuned["first_over_best"]["median"], "label": "first program, against tuned DuckDB"},
        "optimized_tuned": {"c": c1 + opt_usd, "T": T1 + opt_s, "s": tuned["opt_over_best"]["median"], "label": "first + optimizing stage, against tuned DuckDB"}}
    return {**extra, "first": {"c": c1, "T": T1, "s": cc["geo"]["first@32"]["median"], "label": "Claude Code, first program"},
            "open": {"c": mini["gen"]["quick_usd"][1], "T": mini["gen"]["quick_s"][1], "s": mini["geo"]["first@32"]["median"],
                     "label": "mini-SWE-agent, first program"},
            "optimized": {"c": c1 + opt_usd, "T": T1 + opt_s, "s": cc["geo"]["opt@32"]["median"], "label": "Claude Code, first + optimizing stage"}}


def load(con, name):
    f = os.path.join(DATA, f"{name}_full.parquet")
    con.execute(f"""CREATE OR REPLACE TABLE q AS
      SELECT instance_id AS inst, feature_fingerprint AS fp, arrival_timestamp AS ts, execution_duration_ms / 1000.0 AS t
      FROM '{f}'
      WHERE query_type = 'select' AND was_aborted = 0 AND feature_fingerprint IS NOT NULL AND read_table_ids IS NOT NULL
        AND coalesce(num_external_tables_accessed, 0) = 0 AND coalesce(num_system_tables_accessed, 0) = 0
        AND execution_duration_ms IS NOT NULL AND arrival_timestamp IS NOT NULL""")
    con.execute("""CREATE OR REPLACE TABLE tm AS
      SELECT inst, fp, count(*) AS n, sum(t) AS tot, min(ts) AS first_ts, max(ts) AS last_ts FROM q GROUP BY inst, fp""")
    all_sel = con.execute(f"SELECT count(*), sum(execution_duration_ms) / 3.6e6 FROM '{f}' WHERE query_type = 'select' AND was_aborted = 0").fetchone()
    return {"file": os.path.basename(f), "all_selects": all_sel[0], "all_select_hours": round(all_sel[1], 1)}


def policies(con, c, T, s, thetas=THETAS):
    """Replay the log. -> pooled dict and per-instance rows."""
    ski_cols = ", ".join(f"min(CASE WHEN cum * {PRICE} >= {th} * {c} THEN done END) AS trig{i}" for i, th in enumerate(thetas))
    con.execute(f"""CREATE OR REPLACE TEMP TABLE trig AS
      SELECT inst, fp, {ski_cols} FROM (
        SELECT inst, fp, ts + to_microseconds(CAST(t * 1e6 AS BIGINT)) AS done,
               sum(t) OVER (PARTITION BY inst, fp ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cum FROM q)
      GROUP BY inst, fp""")
    gen = f"to_microseconds(CAST({T} * 1e6 AS BIGINT))"
    ski_sum = ", ".join(f"sum(CASE WHEN g.trig{i} IS NOT NULL AND q.ts >= g.trig{i} + {gen} THEN q.t / {s} ELSE q.t END) AS ski{i}" for i in range(len(thetas)))
    con.execute(f"""CREATE OR REPLACE TEMP TABLE per AS
      SELECT q.inst, q.fp, count(*) AS n, sum(q.t) AS never,
             sum(CASE WHEN q.ts >= m.first_ts + {gen} THEN q.t / {s} ELSE q.t END) AS always, {ski_sum},
             {", ".join(f"any_value(g.trig{i}) IS NOT NULL AS did{i}" for i in range(len(thetas)))}
      FROM q JOIN tm m USING (inst, fp) JOIN trig g USING (inst, fp) GROUP BY q.inst, q.fp""")
    # dollars per template under each policy
    usd = lambda col, gens: f"({col} * {PRICE} + {gens} * {c})"
    oracle = f"least({usd('never', 0)}, {usd('always', 1)})"
    agg = f"""count(*) AS templates, sum(n) AS executions, sum(never) / 3600 AS hours,
              sum((n = 1)::INT) AS once, sum(({usd('always', 1)} < {usd('never', 0)})::INT) AS paying,
              sum(CASE WHEN {usd('always', 1)} < {usd('never', 0)} THEN never ELSE 0 END) / 3600 AS paying_hours,
              sum(CASE WHEN {usd('always', 1)} < {usd('never', 0)} THEN n ELSE 0 END) AS paying_executions,
              sum({usd('never', 0)}) AS usd_never, sum({usd('always', 1)}) AS usd_always, sum({oracle}) AS usd_oracle, """ + \
          ", ".join(f"sum({usd(f'ski{i}', f'did{i}::INT')}) AS usd_ski{i}, sum(did{i}::INT) AS gens{i}" for i in range(len(thetas)))
    cols = [d[0] for d in con.execute(f"SELECT {agg} FROM per LIMIT 0").description]
    pooled = dict(zip(cols, con.execute(f"SELECT {agg} FROM per").fetchone()))
    rows = [dict(zip(["inst"] + cols, r)) for r in con.execute(f"SELECT inst, {agg} FROM per GROUP BY inst ORDER BY inst").fetchall()]
    return pooled, rows


def shape(p, thetas=THETAS):
    """Ratios a reader can use, from the sums of one group (the pooled log or one instance)."""
    out = {"templates": p["templates"], "executions": p["executions"], "hours": round(p["hours"], 1),
           "share_templates_once": p["once"] / p["templates"], "share_templates_paying": p["paying"] / p["templates"],
           "share_time_in_paying": p["paying_hours"] / p["hours"] if p["hours"] else None,
           "share_executions_in_paying": p["paying_executions"] / p["executions"],
           "usd_never": p["usd_never"], "always_over_never": p["usd_always"] / p["usd_never"] if p["usd_never"] else None,
           "oracle_over_never": p["usd_oracle"] / p["usd_never"] if p["usd_never"] else None, "ski": {}}
    for i, th in enumerate(thetas):
        out["ski"][str(th)] = {"over_never": p[f"usd_ski{i}"] / p["usd_never"] if p["usd_never"] else None,
                               "over_oracle": p[f"usd_ski{i}"] / p["usd_oracle"] if p["usd_oracle"] else None,
                               "generations": p[f"gens{i}"]}
    return out


def med(rows, f, lo=0.25, hi=0.75):
    xs = sorted(x for x in (f(r) for r in rows) if x is not None)
    if not xs: return None
    q = lambda a: xs[min(len(xs) - 1, int(a * len(xs)))]
    return {"median": st.median(xs), "q25": q(lo), "q75": q(hi), "min": xs[0], "max": xs[-1], "instances": len(xs)}


def distribution(con):
    """How the templates and the select time spread over a template's accumulated engine hours and its execution count
    (the demo's Move-the-line panel reads the first: the share beyond any threshold)."""
    tot_n, tot_h = con.execute("SELECT count(*), sum(tot) / 3600 FROM tm").fetchone()
    by_hours = [{"hours": h, **dict(zip(("share_templates", "share_time"), con.execute(
        "SELECT count(*) / ?, coalesce(sum(tot), 0) / 3600 / ? FROM tm WHERE tot / 3600 >= ?", [tot_n, tot_h, h]).fetchone()))} for h in HOURS]
    by_n = [{"executions": k, **dict(zip(("share_templates", "share_time"), con.execute(
        "SELECT count(*) / ?, coalesce(sum(tot), 0) / 3600 / ? FROM tm WHERE n >= ?", [tot_n, tot_h, k]).fetchone()))} for k in (1, 2, 10, 100, 1000, 10000, 100000)]
    lat = con.execute("SELECT quantile_cont(t, [0.1, 0.25, 0.5, 0.75, 0.9, 0.99]) FROM q").fetchone()[0]
    return {"by_hours": by_hours, "by_executions": by_n, "execution_seconds_quantiles": dict(zip(("p10", "p25", "p50", "p75", "p90", "p99"), lat))}


def template_map(con):
    """Templates on the plane of Figure 1: mean engine seconds per execution against executions, both in tenths of a
    decade -> [[x10, y10, templates, engine hours]] (x10 = floor(10 * log10 seconds), y10 = floor(10 * log10 executions))."""
    return [list(r) for r in con.execute("""
      SELECT CAST(floor(10 * log10(greatest(tot / n, 1e-4))) AS INTEGER) AS x10, CAST(floor(10 * log10(n)) AS INTEGER) AS y10,
             count(*) AS templates, round(sum(tot) / 3600, 4) AS hours
      FROM tm GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()]


def totals_cdf(con, per_decade=10, lo=-4, hi=5):
    """Share of templates and of select time in templates whose accumulated engine time is at least h hours, for
    log-spaced h. A program pays in dollars exactly when this total exceeds c / (p (1 - 1/s)), so the curve answers
    'what lies beyond the line' for any price, generation cost and speed-up."""
    tot_n, tot_h = con.execute("SELECT count(*), sum(tot) / 3600 FROM tm").fetchone()
    rows = con.execute(f"""
      WITH g AS (SELECT CAST(floor({per_decade} * log10(greatest(tot / 3600, 1e-9))) AS INTEGER) AS k, count(*) AS c, sum(tot) / 3600 AS h FROM tm GROUP BY 1)
      SELECT k, sum(c) OVER (ORDER BY k DESC), sum(h) OVER (ORDER BY k DESC) FROM g ORDER BY k""").fetchall()
    return {"per_decade": per_decade, "templates": tot_n, "hours": tot_h,
            "at_least": [[10 ** (k / per_decade), c / tot_n, h / tot_h] for k, c, h in rows if lo * per_decade <= k <= hi * per_decade]}


def examples(con, g, points=220):
    """A few templates of the log with their history, for the demo's replay: cumulative engine seconds and executions
    over the days since the template was first seen. Every execution is kept until the template is half past the
    rule's threshold (at most 400), so that the replay shows the meter filling and the execution at which the rule
    fires is exact; the rest is resampled to about `points` steps. Chosen by shape: the heaviest frequent template, a
    heavy one with few long executions, one that reaches the rule's threshold late, and one that repeats without
    ever reaching it."""
    thr = g["c"] / (PRICE * (1 - 1 / g["s"]))              # engine seconds at which the rule requests a program
    picks = [("hot", "many short executions", f"n >= 1000 AND tot >= {3 * thr}", "tot DESC"),
             ("long", "few long executions", f"n BETWEEN 5 AND 80 AND tot >= {3 * thr}", "tot DESC"),
             ("late", "reaches the threshold late", f"n >= 20 AND tot BETWEEN {1.02 * thr} AND {1.25 * thr}", "n DESC"),
             ("rare", "repeats, never reaches it", f"n BETWEEN 30 AND 300 AND tot BETWEEN {0.05 * thr} AND {0.3 * thr}", "n DESC")]
    out = []
    for key, label, where, order in picks:
        row = con.execute(f"SELECT inst, fp, n, tot FROM tm WHERE {where} ORDER BY {order}, inst, fp LIMIT 1").fetchone()
        if not row: continue
        inst, fp, n, tot = row
        rows = con.execute("SELECT epoch(ts - (SELECT min(ts) FROM q WHERE inst = ? AND fp = ?)) / 86400.0, t FROM q WHERE inst = ? AND fp = ? ORDER BY ts",
                           [inst, fp, inst, fp]).fetchall()
        cum, cs = [], 0.0
        for _, sec in rows: cs += sec; cum.append(cs)
        last = len(rows) - 1
        fine = min(400, next((i for i, v in enumerate(cum) if v >= 1.5 * thr), last))      # every execution up to here
        step = max(1, (last - fine) // points)
        pts = [[round(rows[i][0], 4), round(cum[i], 3), i + 1] for i in range(len(rows)) if i <= fine or (i - fine) % step == 0 or i == last]
        out.append({"key": key, "label": label, "executions": n, "engine_seconds": round(tot, 1), "days": round(rows[-1][0], 2), "points": pts})
    return out


def main():
    if sys.argv[1:2] == ["map"]:                       # only the map and the curve of totals (the policies are kept)
        path = os.path.join(X, "results", "redset.json"); out = json.load(open(path))
        con = duckdb.connect(os.path.join(DATA, "work.duckdb"))
        con.execute("SET threads=16"); con.execute("SET memory_limit='40GB'"); con.execute(f"SET temp_directory='{DATA}/tmp'")
        for name in sys.argv[2:] or list(out["sets"]):
            load(con, name); out["sets"][name]["map"] = template_map(con); out["sets"][name]["totals"] = totals_cdf(con)
            print(name, len(out["sets"][name]["map"]), "cells,", len(out["sets"][name]["totals"]["at_least"]), "thresholds", flush=True)
            json.dump(out, open(path, "w"), indent=1)
        return
    if sys.argv[1:2] == ["examples"]:                  # only the histories of the demo's replay (the rest is kept)
        path = os.path.join(X, "results", "redset.json"); out = json.load(open(path))
        con = duckdb.connect(os.path.join(DATA, "work.duckdb"))
        con.execute("SET threads=16"); con.execute("SET memory_limit='40GB'"); con.execute(f"SET temp_directory='{DATA}/tmp'")
        for name in sys.argv[2:] or list(out["sets"]):
            load(con, name); out["sets"][name]["examples"] = examples(con, out["settings"]["first"])
            print(name, [(e["key"], e["executions"], len(e["points"])) for e in out["sets"][name]["examples"]], flush=True)
            json.dump(out, open(path, "w"), indent=1)
        return
    names = sys.argv[1:] or [n for n in ("serverless", "provisioned") if os.path.exists(os.path.join(DATA, f"{n}_full.parquet"))]
    S = settings()
    path = os.path.join(X, "results", "redset.json")
    out = json.load(open(path)) if os.path.exists(path) else {}
    out.update({"note": __doc__.split("\n\n")[0].replace("\n", " "), "price_usd_per_hour": PRICE * 3600, "thetas": list(THETAS), "settings": S})
    out.setdefault("sets", {})
    con = duckdb.connect(os.path.join(DATA, "work.duckdb"))
    con.execute("SET threads=16"); con.execute("SET memory_limit='40GB'"); con.execute(f"SET temp_directory='{DATA}/tmp'")
    for name in names:
        t0 = time.time()
        d = load(con, name)
        d["scope"] = dict(zip(("selects", "instances"), con.execute("SELECT count(*), count(DISTINCT inst) FROM q").fetchone()))
        d["distribution"] = distribution(con)
        d["map"], d["totals"] = template_map(con), totals_cdf(con)
        d["examples"] = examples(con, S["first"])
        d["settings"] = {}
        for key, g in S.items():
            rule = 1 / (1 - 1 / g["s"]); th = THETAS + (rule,)
            pooled, rows = policies(con, g["c"], g["T"], g["s"], th)
            per = [shape(r, th) for r in rows if r["usd_never"]]
            d["settings"][key] = {
                "threshold_hours": g["c"] / (PRICE * 3600 * (1 - 1 / g["s"])),      # engine hours a template must accumulate to pay
                "rule_theta": rule,
                "pooled": shape(pooled, th),
                "per_instance": {"share_templates_paying": med(per, lambda r: r["share_templates_paying"]),
                                 "share_time_in_paying": med(per, lambda r: r["share_time_in_paying"]),
                                 "share_templates_once": med(per, lambda r: r["share_templates_once"]),
                                 "always_over_never": med(per, lambda r: r["always_over_never"]),
                                 "oracle_over_never": med(per, lambda r: r["oracle_over_never"]),
                                 "rule_over_never": med(per, lambda r: r["ski"][str(rule)]["over_never"]),
                                 "rule_over_oracle": med(per, lambda r: r["ski"][str(rule)]["over_oracle"]),
                                 "instances_where_the_rule_saves": sum(1 for r in per if r["ski"][str(rule)]["over_never"] < 1),
                                 "instances_where_the_rule_loses": sum(1 for r in per if r["ski"][str(rule)]["over_never"] > 1),
                                 "instances": len(per),
                                 "instances_with_a_paying_template": sum(1 for r in per if r["share_templates_paying"] > 0)}}
            p = d["settings"][key]["pooled"]
            print(f"{name:11s} {key:9s} c=${g['c']:.2f} T={g['T']:.0f}s s={g['s']:.2f}  templates {p['templates']:,} (once {p['share_templates_once']:.1%})  "
                  f"paying {p['share_templates_paying']:.2%} of templates, {p['share_time_in_paying']:.1%} of time | "
                  f"always {p['always_over_never']:.2f}x  rule(theta {rule:.2f}) {p['ski'][str(rule)]['over_never']:.3f}x  oracle {p['oracle_over_never']:.3f}x of never; "
                  f"rule/oracle {p['ski'][str(rule)]['over_oracle']:.3f}, {p['ski'][str(rule)]['generations']:,} generations  ({time.time() - t0:.0f} s)", flush=True)
        out["sets"][name] = d
        json.dump(out, open(path, "w"), indent=1)
    con.close()
    print("wrote", path)


if __name__ == "__main__":
    main()
