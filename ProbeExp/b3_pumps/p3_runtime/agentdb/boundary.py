"""The numbers behind the boundary panel, read from the measured results in ProbeExp/results (SF10, 32 threads)."""
import json, os, statistics
from . import config as cfg
from .agents import recorded_seconds

LABELS = [("q18", "Q18 group-by"), ("q03", "Q3 3-way join"), ("q09", "Q9 6-way join"), ("q01", "Q1 scan + aggregation"), ("q06", "Q6 selective scan")]
TXN_LINES = 1_000_000                          # length of the stream behind e3.json's agent_run / sqlite_off_run


def _load(name):
    path = os.path.join(cfg.RESULTS_DIR, name)
    return json.load(open(path)) if os.path.exists(path) else {}


def _tier(run, system, gen):
    """One program tier against the reference measured in the same session."""
    if not run or not run.get(system, {}).get("times"): return None
    t_ref, t_prog = statistics.median(run["duck_native"]["times"]), statistics.median(run[system]["times"])
    return {"t_reference": t_ref, "t_program": t_prog, "generation_seconds": gen,
            "break_even_runs": gen / (t_ref - t_prog) if gen and t_ref > t_prog else None}     # None: never pays off


def boundary():
    e2, b1, b2, e3 = (_load(f) for f in ("e2_sf10_t32.json", "b1_sf10_t32.json", "b2_freshness.json", "e3.json"))
    queries = []
    for q, label in LABELS:
        opt = _tier(e2.get("runs", {}).get(q), "agent_store", recorded_seconds(f"{cfg.GEN_LOGS['optimized']}/{q}", "total"))
        quick = _tier(b1.get("runs", {}).get(q), "agent_fast", recorded_seconds(f"{cfg.GEN_LOGS['quick']}/{q}", "quick"))
        if opt or quick:
            queries.append({"id": q, "label": label, "t_reference": (opt or quick)["t_reference"], "optimized": opt, "quick": quick})
    T, txn = e3.get("timing", {}), {"generation_seconds": recorded_seconds(cfg.GEN_LOGS["txn"], "total")}
    med = lambda k: statistics.median(T[k]["s"]) if T.get(k, {}).get("s") else None
    if med("agent_run") and med("sqlite_off_run"):
        txn["crash_safe"] = {"agent_tps": TXN_LINES / med("agent_run"), "engine_tps": TXN_LINES / med("sqlite_off_run"), "lines": TXN_LINES}
    if med("agent_fsync_run") and med("sqlite_fsync_run"):
        txn["fsync"] = {"agent_tps": T["agent_fsync_run"]["lines"] / med("agent_fsync_run"),
                        "engine_tps": T["sqlite_fsync_run"]["lines"] / med("sqlite_fsync_run"), "lines": T["agent_fsync_run"]["lines"]}
    update = {"engine_update_s": b2.get("duck_update_s"), "agent_rebuild_s": b2.get("agent_rebuild_s"),
              "engine_update_hdd_s": b2.get("duck_update_hdd_s"), "agent_rebuild_durable_s": b2.get("agent_rebuild_hdd_durable_s")}
    return {"dataset": "TPC-H SF10", "threads": 32, "queries": queries, "update": update, "txn": txn,
            "formula": "break_even_runs = generation_seconds / (t_reference - t_program)",
            "sources": ["e2_sf10_t32.json", "b1_sf10_t32.json", "b2_freshness.json", "e3.json", "agents' timeline.log files"]}
