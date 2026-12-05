"""The numbers behind the boundary panel ("Move the line"), read from the measured results in ProbeExp/results.
Round 5 (2026-11-23/26), DuckDB 2.0.1, 32 threads, the numbers the paper reports:
  - unpublished workload (pump telemetry, 60M readings): per template the first programs of three independent generation
    runs and the optimized program, with the generation time and dollars the sessions recorded (summary_r5.json);
  - TPC-H SF10: the parameterized programs (generation time from their sessions' timeline.log; their cost was not
    recorded, so the UI prices it at the agent price) and Q12, compiled live through the runtime with recorded cost;
  - one 0.1% update of TPC-H SF10: DuckDB in place against the agent-written incremental `apply` (maint_sf10.json,
    b2_freshness.json; the durable apply on the rotating disk, 20.5 s, is the round-4 measurement in ProbeExp/README.md);
  - transactions: 1M transactions without sync (e3.json), and one fsync per commit on NVMe and on the rotating disk
    (e3_fsync_nvme.json, e3_fsync.json);
  - the select templates of the Redset query log by accumulated engine time (redset.json): what lies beyond the
    break-even line for any generation cost, speed-up and machine price."""
import json, os, statistics
from . import config as cfg
from .agents import recorded_seconds

PUMPS = [("u1", "U1 two-join aggregation"), ("u2", "U2 top-20, prefix filter"), ("u3", "U3 two joined aggregates"),
         ("u4", "U4 one site's dashboard"), ("u5", "U5 substring search")]
TPCH = [("q18", "Q18 group-by"), ("q03", "Q3 3-way join"), ("q09", "Q9 6-way join"), ("q01", "Q1 scan + aggregation"), ("q06", "Q6 selective scan")]
TXN_LINES = 1_000_000                          # length of the stream behind e3.json's agent_run / sqlite_off_run
APPLY_DURABLE_HDD_S = 20.5                     # round 4, ProbeExp/README.md ("20.5 s durable on the HDD")


def _load(name):
    try: return json.load(open(os.path.join(cfg.RESULTS_DIR, name)))
    except (OSError, ValueError): return {}


def _when(name):
    path = os.path.join(cfg.RESULTS_DIR, name)
    try: return os.path.getmtime(path)
    except OSError: return None


def _tier(t_ref, t_prog, gen_s, gen_usd=None):
    return {"t_reference": t_ref, "t_program": t_prog, "generation_seconds": gen_s, "generation_usd": gen_usd,
            "break_even_runs": gen_s / (t_ref - t_prog) if gen_s and t_ref > t_prog else None}     # None: never pays off


def boundary(agent_rate=None):
    """Everything here was measured earlier and is read from files; `recorded` says when. `agent_rate`: dollars per
    hour of agent work in the recorded sessions that kept their cost, used by the UI to price generation time that
    has no recorded cost."""
    src = "summary_r6.json" if _load("summary_r6.json") else "summary_r5.json"    # r6: median over timing sessions
    s5 = _load(src); P, T, q12 = s5.get("pumps", {}), s5.get("tpch", {}), s5.get("q12", {})
    pumps = []
    for q, label in PUMPS:
        e = P.get(q)
        if not e: continue
        d = e["duck_ms@32"] / 1000
        gq, uq = statistics.median(e["quick_s"]), statistics.median(e["quick_usd"])
        quick = _tier(d, statistics.median(e["quick_ms@32"]) / 1000, gq, uq)
        opt = _tier(d, e["opt_ms@32"] / 1000, gq + e["opt_s"], uq + e["opt_usd"])
        pumps.append({"id": q, "label": label, "t_reference": d, "quick": quick, "optimized": opt})
    tpch = []
    for q, label in TPCH:
        e = T.get(q)
        if not e: continue
        gen = recorded_seconds(f"{cfg.P}/ProbeExp/param/agents/{q}", "total")
        tpch.append({"id": q, "label": label, "t_reference": e["duck_ms@32"] / 1000, "optimized": _tier(e["duck_ms@32"] / 1000, e["agent_ms@32"] / 1000, gen)})
    if q12:
        d = q12["duck_ms"] / 1000
        tpch.append({"id": "q12", "label": "Q12 (compiled live)", "t_reference": d,
                     "quick": _tier(d, q12["quick_ms"] / 1000, q12["quick_s"], q12["quick_usd"]),
                     "optimized": _tier(d, q12["opt_ms"] / 1000, q12["quick_s"] + q12["opt_s"], q12["quick_usd"] + q12["opt_usd"])})
    groups = [{"id": "pumps", "name": "Unpublished workload", "dataset": "pump telemetry, 60M readings", "threads": 32, "updates": False, "queries": pumps},
              {"id": "tpch", "name": "TPC-H, known to the model", "dataset": "TPC-H SF10", "threads": 32, "updates": True, "queries": tpch}]
    b2, m10, e3 = _load("b2_freshness.json"), _load("maint_sf10.json"), _load("e3.json")
    apply_s = (m10.get("sf10 0.1% tmpfs") or {}).get("median_s")
    update = {"engine_update_s": b2.get("duck_update_s"), "agent_update_s": apply_s, "engine_update_durable_s": b2.get("duck_update_hdd_s"),
              "agent_update_durable_s": APPLY_DURABLE_HDD_S, "agent_rebuild_s": b2.get("agent_rebuild_s")}
    T3, txn = e3.get("timing", {}), {"generation_seconds": recorded_seconds(cfg.GEN_LOGS["txn"], "total")}
    med = lambda k: statistics.median(T3[k]["s"]) if T3.get(k, {}).get("s") else None
    if med("agent_run") and med("sqlite_off_run"):
        txn["crash_safe"] = {"agent_tps": TXN_LINES / med("agent_run"), "engine_tps": TXN_LINES / med("sqlite_off_run"), "lines": TXN_LINES}
    for key, f in (("fsync_nvme", "e3_fsync_nvme.json"), ("fsync_hdd", "e3_fsync.json")):
        R = _load(f).get("runs", {})
        if R.get("agent") and R.get("sqlite_ckpt16k"):     # SQLite's default checkpoint interval is the closest to the paper's setting
            txn[key] = {"agent_tps": R["agent"]["commits_per_s"], "engine_tps": max(v["commits_per_s"] for k, v in R.items() if k.startswith("sqlite"))}
    files = (src, "b2_freshness.json", "maint_sf10.json", "e3.json", "e3_fsync_nvme.json", "e3_fsync.json")
    rs = _load("redset.json")                  # the line on a real query log (ProbeExp/redset/analyze.py)
    redset = {"sets": {n: {"scope": d["scope"], "totals": d["totals"], "map": d["map"], "replay": d["settings"], "examples": d.get("examples", [])}
                       for n, d in (rs.get("sets") or {}).items() if d.get("map") and d.get("totals")},
              "settings": rs.get("settings") or {}, "price_usd_per_hour": rs.get("price_usd_per_hour"), "recorded": _when("redset.json"),
              "source": "Redset: van Renen et al., VLDB 2024 (CC BY-NC 4.0)."}
    when = {f: _when(f) for f in files}
    return {"groups": groups, "queries": pumps + tpch, "threads": 32, "update": update, "txn": txn, "recorded": when, "redset": redset,
            "recorded_range": [min([w for w in when.values() if w], default=None), max([w for w in when.values() if w], default=None)],
            "agent_usd_per_hour": agent_rate, "machine_usd_per_hour": cfg.MACHINE_USD_PER_HOUR, "duckdb": "2.0.1",
            "formula": "break_even_runs = generation_seconds / (t_reference - t_program)",
            "sources": list(files) + ["ProbeExp/README.md (durable apply)", "agents' timeline.log files"]}
