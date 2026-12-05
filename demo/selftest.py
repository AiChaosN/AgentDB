#!/usr/bin/env python3
"""End-to-end self-test. Starts the server in-process on a free port in replay mode (the `fake` agent back end) and
checks it through the HTTP API; the only in-process steps are installing the stub programs of checks 5 and 6.
   python3 selftest.py [--skip-kill] [--skip-data]
--skip-kill leaves out the SIGKILL runs on TPC-H SF1 (they copy 2.4 GB each), --skip-data the two batches on TPC-H SF1
(each builds a version: about 1 GB of copies in the throwaway state directory). The real agent back end is never used."""
import json, os, shutil, sys, threading, time, urllib.error, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from agentdb import config as cfg
cfg.VAR = os.path.join(HERE, "var", "selftest")            # throwaway state, removed again when everything passes
cfg.TXN_DIR = os.path.join(HERE, "var", "txn")             # the prepared transaction databases are shared with the demo
cfg.FAKE_DELAY_S = {"quick": 1.0, "optimize": 1.5}
cfg.REPLAY_SPEED = 0
cfg.ADMISSION = "always"                                   # the checks below expect a compilation at the first run; 5d switches the rule on
cfg.RACE_EVERY, cfg.RACE_WINDOW = 0, 0                     # no sampled comparisons and no standings until 5e turns them on
cfg.DATASETS["pumps_missing"] = dict(cfg.DATASETS["pumps_s1"], dev=False, label="(selftest) a dataset whose files are missing",      # must be listed, not fatal
                                     store_dir=os.path.join(cfg.VAR, "no_such_store"))
shutil.rmtree(cfg.VAR, ignore_errors=True)
from agentdb.server import make_server, scratch_dir

failures = []


def same_rows(x, y):
    """the two answers are equal under the validator's rules (DECIMAL identical, DOUBLE within 1e-9 relative); a plain
    string comparison fails under DuckDB 2.0.1, which formats some decimals differently from the programs"""
    from agentdb.validator import compare
    return compare(x["types"], x["result"], y["result"])[0] in ("EXACT", "APPROX")


def check(name, ok, detail=""):
    print(f"{'ok  ' if ok else 'FAIL'}  {name}{'  [' + str(detail) + ']' if detail != '' else ''}", flush=True)
    if not ok: failures.append(name)
    return ok


def call(path, body=None):
    req = urllib.request.Request(BASE + path, data=None if body is None else json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=300) as r: return json.loads(r.read())
    except urllib.error.HTTPError as e:
        return {"http_status": e.code, **json.loads(e.read())}


def wait(fn, timeout, what):
    t0 = time.time()
    while time.time() - t0 < timeout:
        v = fn()
        if v: return v
        time.sleep(0.05)
    check(f"timeout after {timeout} s waiting for {what}", False)
    return None


httpd, rt = make_server(0, "fake")
PORT = httpd.server_address[1]
BASE = f"http://127.0.0.1:{PORT}"
threading.Thread(target=httpd.serve_forever, daemon=True).start()
status = lambda tid: next(t for t in call("/api/state?lite=1")["templates"] if t["id"] == tid)
agent_dir = lambda t: f"{cfg.FAMILIES[t['family']]['param_dir']}/agents/{t['builtin']}"

# 1. state: families, datasets (available or listed as unavailable), store facts of both store formats, templates
state = call("/api/state")
ds = state["datasets"]
check("state lists the families with their datasets", set(state["families"]) == set(cfg.FAMILIES) and all(f["datasets"] for f in state["families"].values()),
      ", ".join(f"{k}: {' '.join(v['datasets'])}" for k, v in state["families"].items()))
check("TPC-H stores: facts parsed from catalog.txt", all(len(ds[d]["store"].get("tables", [])) == 8 and ds[d]["store"]["meta_file"] == "catalog.txt" for d in ("tpch_sf1", "tpch_sf10")))
pump = ds["pumps_s1"]["store"]
check("pump store: facts parsed from meta.txt", ds["pumps_s1"]["available"] and len(pump.get("tables", [])) == 4 and pump["meta_file"] == "meta.txt" and pump["n_facts"] > 50
      and all(t["view"]["key"] != "–" and t["view"]["order"] for t in pump["tables"]) and any(t["view"]["fks"] for t in pump["tables"]),
      f"{pump.get('n_facts')} facts, {pump.get('rows'):,} rows" if pump.get("tables") else pump)
gone = [n for n, d in ds.items() if not d["available"]]
check("a dataset whose files are missing or unreadable is listed as unavailable, with the reason", "pumps_missing" in gone and all(ds[n]["unavailable_reason"] and "error" in ds[n]["store"] for n in gone)
      and all(d["store"].get("tables") for n, d in ds.items() if d["available"]), ", ".join(f"{n}: {ds[n]['unavailable_reason']}" for n in gone) or "all available")
builtin = {(t["family"], t["builtin"]): t for t in state["templates"] if t["builtin"]}
for fam, F in cfg.FAMILIES.items():
    try: expected = sorted(f[:-4] for f in os.listdir(f"{F['param_dir']}/queries") if f.endswith(".sql"))
    except OSError: expected = []
    got = sorted(q for f, q in builtin if f == fam)
    check(f"state lists the built-in templates of family {fam}", got == expected and len(expected) >= 1, " ".join(expected))
check("the UI is served at /", b"AgentDB" in urllib.request.urlopen(BASE + "/").read())

# 2. imported programs passed validation; templates without a program are reference-only
wait(lambda: call("/api/state?lite=1")["ready"], 300, "the start-up import")
state = call("/api/state")
builtin = {(t["family"], t["builtin"]): t for t in state["templates"] if t["builtin"]}
cache = {(m["template_id"], m["tier"]): m for m in state["cache"]}
imported, ref_only = [], []
for (fam, q), t in sorted(builtin.items()):
    m = cache.get((t["id"], "optimized"))
    if not m:
        why = "no binary yet" if not os.path.isfile(f"{agent_dir(t)}/{q}") else "rejected by the validation" if ds[cfg.family_dev(fam)]["available"] else "development dataset unavailable"
        print(f"note  {fam}/{q}: not imported ({why}); it is answered by the reference engine"); ref_only.append(t); continue
    runs = m["report"]["runs"]
    ok = m["report"]["validated"] and m["validated"] and "verified" not in m and t["status"] == "optimized" and all(r["verdict"] in ("EXACT", "REFUSED") for r in runs) \
        and {r["threads"] for r in runs if r["default"] and r["verdict"] == "EXACT"} == set(cfg.VERIFY_THREADS) and m.get("recorded")
    check(f"imported program {fam}/{q} is validated (and says when it was recorded)", ok, f"{len(runs)} runs {m['report']['counts']}")
    imported.append(t)
check("at least one program was imported", len(imported) >= 1, len(imported))
check("templates without a program show as reference-only, not as failed", all(t["status"] == "reference-only" and t["tiers"] == [] for t in ref_only),
      " ".join(f"{t['family']}/{t['builtin']}" for t in ref_only) or "none")

# 3. default + 5 random parameter sets: same rows as the reference (race), on the family's development dataset
for t in imported:
    dev = cfg.family_dev(t["family"])
    rs = [call("/api/query", {"template_id": t["id"], "dataset": dev, "race": True, "random": i > 0}) for i in range(6)]
    ok = all(r.get("equal") is True and r.get("path") == "optimized" and r.get("version") == 0 for r in rs) and rs[0]["params"] == [p["default"] for p in t["params"]]
    check(f"{t['family']}/{t['builtin']}: default + 5 random parameter sets equal the reference", ok, f"rows {[r.get('rows') for r in rs]}")
for t in ref_only:
    dev = cfg.family_dev(t["family"])
    if not ds[dev]["available"]: continue
    r = call("/api/query", {"template_id": t["id"], "dataset": dev, "race": True})
    check(f"{t['family']}/{t['builtin']}: answered by the reference, stays reference-only (replay mode has nothing to compile it with)",
          r.get("path") == "reference" and r.get("rows", 0) > 0 and status(t["id"])["status"] == "reference-only" and status(t["id"])["replayable"] is False and status(t["id"])["job"] is None,
          f"{r.get('rows')} rows in {r.get('t_reference', 0) * 1000:.1f} ms")
    break
for n in gone:
    t = next((t for t in state["templates"] if t["family"] == ds[n]["family"]), None)
    r = call("/api/query", {"template_id": t["id"], "dataset": n}) if t else {}
    check("a query on an unavailable dataset is refused with a message", r.get("http_status") == 400 and "unavailable" in r.get("error", ""), r.get("error"))

# 4. replay mode: a new template is answered at once, then a recorded session is replayed and its program validated
if imported:
    src = imported[0]
    new = call("/api/templates", {"sql": "-- selftest copy\n" + src["sql"], "params": [{"default": p["default"], "doc": p["doc"]} for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    check("register a new template", new.get("status") == "reference-only" and new.get("id") != src["id"], new.get("id") or new)
    r = call("/api/query", {"template_id": new["id"], "race": True})
    check("the new template is answered at once by the reference", r.get("path") == "reference" and r.get("rows", 0) > 0, f"{r.get('t_reference', 0) * 1000:.1f} ms")
    wait(lambda: status(new["id"])["status"] in ("optimized", "failed"), 60, "the replay")
    hist = [h["status"] for h in status(new["id"])["history"]]
    check("status moves reference-only -> compiling:quick -> quick -> compiling:optimize -> optimized",
          hist == ["reference-only", "compiling:quick", "quick", "compiling:optimize", "optimized"], " -> ".join(hist))
    r = call("/api/query", {"template_id": new["id"], "race": True})
    check("then the program answers and equals the reference", r.get("path") == "optimized" and r.get("equal") is True)
    jobs = [j for j in call("/api/state?lite=1")["jobs"] if j["template_id"] == new["id"]]
    log = call(f"/api/jobs/{jobs[-1]['id']}/log") if jobs else {}
    check("both compile jobs are done and say they are replays: recorded when, replayed at Nx", len(jobs) == 2 and all(j["status"] == "done" and j["seconds"] > 0 and j["backend"] == "fake"
          and j["replay"] and j["replay"]["speed"] > 1 and j["replay"]["recorded"] for j in jobs), ", ".join(f"{j['stage']} at {j['replay']['speed']}x" for j in jobs if j["replay"]))
    check("job log: readable tail that starts by saying it is a replay, and the validation report", len(log.get("lines", [])) >= 5 and log["job"]["report"]["validated"]
          and log["lines"][0]["text"].startswith("[replay]") and call(f"/api/jobs/{jobs[-1]['id']}/log?since={log['next']}")["lines"] == [], f"{len(log.get('lines', []))} lines")
    bad = call("/api/templates", {"sql": "SELECT count(*) AS n FROM orders WHERE o_orderdate < CAST($1 AS DATE)", "params": ["1995-01-01"], "dataset": "tpch_sf1"})
    r = call("/api/query", {"template_id": bad.get("id")}); time.sleep(0.3)
    check("SQL without a recorded session stays on the reference: nothing is queued, nothing fails", r.get("path") == "reference" and status(bad["id"])["status"] == "reference-only"
          and status(bad["id"])["replayable"] is False and not [j for j in call("/api/state?lite=1")["jobs"] if j["template_id"] == bad["id"]])

    # a recorded live session (its real log, time and cost) is replayed for its SQL
    for rec in state["recordings"][:1]:
        t = call("/api/templates", {"sql": "-- selftest\n" + rec["sql"], "params": rec["params"], "dataset": cfg.family_dev(rec["family"]), "name": rec["name"]})
        call("/api/query", {"template_id": t["id"]})
        wait(lambda: status(t["id"])["status"] in ("optimized", "failed"), 90, f"the replay of the recorded session {rec['name']}")
        metas = {m["tier"]: m for m in call("/api/state?lite=1")["cache"] if m["template_id"] == t["id"]}
        job = next(j for j in call("/api/state?lite=1")["jobs"] if j["template_id"] == t["id"] and j["stage"] == "quick")
        text = [x["text"] for x in call(f"/api/jobs/{job['id']}/log")["lines"]]
        r = call("/api/query", {"template_id": t["id"], "race": True})
        check(f"recorded session {rec['name']}: its log is replayed, its program validated, its time and cost kept", status(t["id"])["status"] == "optimized" and r.get("equal") is True
              and job["replay"]["log"] == "recorded" and len(text) >= rec["stages"]["quick"]["lines"] and all(m["cost_usd"] and m["recorded"] and m["replay"]["speed"] > 1 for m in metas.values())
              and abs(metas["quick"]["generation_seconds"] - rec["stages"]["quick"]["seconds"]) < 1,
              f"quick {metas.get('quick', {}).get('generation_seconds')} s ${metas.get('quick', {}).get('cost_usd', 0):.2f} replayed at {job['replay']['speed']}x, {len(text)} log lines")

    # what a failed compilation looks like: time limit, budget, wrong program (simulated outcomes of the replay mode)
    for outcome, kind, word in (("timeout", "timeout", "timeout"), ("budget", "budget", "budget"), ("wrong_program", "validation", "validation failed")):
        t = call("/api/templates", {"sql": f"-- selftest {outcome}\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"]), "replay": outcome})
        call("/api/query", {"template_id": t["id"]})
        wait(lambda: status(t["id"])["status"] == "failed", 60, f"the simulated {outcome}")
        s, r = status(t["id"]), call("/api/query", {"template_id": t["id"]})
        check(f"compile job that fails ({outcome}): shown with its error, nothing cached, the reference keeps answering", s["job"]["failure"] == kind and word in s["job"]["error"]
              and s["job"]["simulated"] == outcome and s["tiers"] == [] and r.get("path") == "reference" and r.get("rows", 0) > 0, s["job"]["error"][:90])
    retry = call(f"/api/templates/{t['id']}/retry", {})
    check("a failed template can be queued again", retry.get("queued") is True and wait(lambda: status(t["id"])["status"] == "failed" and status(t["id"])["job"]["id"] == retry["job"], 60, "the retried job"))

    # 5. guard fallback: a stub that answers the default parameters and refuses (exit 3) everything else
    stub_t = call("/api/templates", {"sql": "-- selftest stub\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    stub, real = os.path.join(cfg.VAR, "stub.sh"), f"{agent_dir(src)}/{src['builtin']}"
    default = " ".join(f'"{p["default"]}"' for p in src["params"])
    open(stub, "w").write(f'#!/bin/sh\nstore=$1; threads=$2; shift 2\nif [ "$*" = "$(echo {default})" ]; then exec {real} "$store" "$threads" "$@"; fi\n'
                          'echo "ASSUMPTION VIOLATED: stub refuses non-default parameters" >&2\nexit 3\n')
    os.chmod(stub, 0o755)
    rep = rt.validator.validate(rt.templates.get(stub_t["id"]), stub)
    check("the validation accepts a program that is exact for the defaults and refuses the rest", rep["validated"] and rep["counts"].get("REFUSED", 0) > 0, rep["counts"])
    rt.cache.add(stub_t["id"], "optimized", stub, [], {"origin": "selftest-stub", "report": rep})
    before = call("/api/state?lite=1")["counters"]["guard_fallback"]
    r0 = call("/api/query", {"template_id": stub_t["id"]})
    other = next(r["params"] for r in rep["runs"] if r["verdict"] == "REFUSED")
    r1 = call("/api/query", {"template_id": stub_t["id"], "params": other})
    truth = call("/api/query", {"template_id": src["id"], "params": other})
    after = call("/api/state?lite=1")["counters"]["guard_fallback"]
    check("exit 3 is counted as a guard fallback and the reference still returns the right rows",
          r0.get("path") == "optimized" and r1.get("path") == "guard_fallback" and after == before + 1 and r1["result"] == truth["result"]
          and truth["path"] == "optimized" and "ASSUMPTION VIOLATED" in r1["note"], f"params {other}")

    # 5b. a validated program that crashes at run time: the reference answers and the run is counted as a program error
    crash_t = call("/api/templates", {"sql": "-- selftest crash\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    cstub, flag = os.path.join(cfg.VAR, "crash.sh"), os.path.join(cfg.VAR, "crash.flag")
    open(cstub, "w").write(f'#!/bin/sh\nif [ -e {flag} ]; then kill -SEGV $$; fi\nexec {real} "$@"\n'); os.chmod(cstub, 0o755)
    rep = rt.validator.validate(rt.templates.get(crash_t["id"]), cstub)
    rt.cache.add(crash_t["id"], "optimized", cstub, [], {"origin": "selftest-stub", "report": rep})
    ok0 = call("/api/query", {"template_id": crash_t["id"]}); open(flag, "w").close()
    bad = call("/api/query", {"template_id": crash_t["id"]}); os.remove(flag)
    truth = call("/api/query", {"template_id": src["id"]})
    check("a program that crashes at run time: the reference answers, counted as a program error",
          rep["validated"] and ok0.get("path") == "optimized" and bad.get("path") == "program_error" and same_rows(bad, truth),
          f"validated={rep['validated']} first={ok0.get('path')} crash={bad.get('path')} same_rows={same_rows(bad, truth)} {bad.get('note', '')[:60]}")

    # 5c. performance gate: a validated program that is slower than the reference does not take over
    slow_t = call("/api/templates", {"sql": "-- selftest slow\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    job = rt.agents._new_job(rt.templates.get(slow_t["id"]), "quick", "fake"); job["started"] = time.time()
    open(os.path.join(job["dir"], "query"), "w").write(f'#!/bin/sh\nsleep 0.4\nexec {real} "$@"\n'); os.chmod(os.path.join(job["dir"], "query"), 0o755)
    rt.agents._install(job, rt.templates.get(slow_t["id"]), {})
    meta = rt.cache.get(slow_t["id"], "quick"); r = call("/api/query", {"template_id": slow_t["id"]})
    check("performance gate: a validated but slower program is kept for the optimize stage and the reference keeps answering",
          meta and meta["faster"] is False and meta["dev_speedup"] < 1 and r.get("path") == "reference" and "not faster" in r.get("note", ""),
          f"dev speed-up {meta and meta.get('dev_speedup')}")

    # 5d. admission rule: a template is compiled when its engine time has cost as much as a generation is expected to
    pol = call("/api/admission", {"mode": "ski"})
    ski_t = call("/api/templates", {"sql": "-- selftest ski\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    for _ in range(3): r = call("/api/query", {"template_id": ski_t["id"]})
    time.sleep(0.3); s = status(ski_t["id"]); a = s["admission"]
    check("admission rule: three runs of a new template do not earn a program; the template shows what it has spent and what is missing",
          pol.get("mode") == "ski" and pol["estimate"]["quick"]["usd"] > 0 and r.get("path") == "reference" and s["status"] == "reference-only" and s["job"] is None
          and a["stage"] == "quick" and a["admitted"] is False and a["executions"] == 3 and 0 < a["spent_usd"] < a["need_usd"] and a["executions_to_go"] > 3,
          f"spent ${a.get('spent_usd', 0):.2e} of ${a.get('need_usd', 0):.2f}, about {a.get('executions_to_go')} runs to go")
    call("/api/admission", {"theta": 1e-9})                 # a generation priced at next to nothing: the rule fires at the next run
    call("/api/query", {"template_id": ski_t["id"]}); call("/api/admission", {"theta": 1})
    wait(lambda: status(ski_t["id"])["status"] in ("quick", "optimized", "failed"), 60, "the compilation the rule admitted")
    time.sleep(2.5); s = status(ski_t["id"])
    check("admission rule: once the spent engine time reaches the threshold the first stage is queued; the optimizing stage has to be earned separately",
          s["status"] == "quick" and s["admission"]["stage"] == "optimize" and s["admission"]["admitted"] is False
          and len([j for j in call("/api/state?lite=1")["jobs"] if j["template_id"] == ski_t["id"]]) == 1, s["status"])
    adm = call(f"/api/templates/{ski_t['id']}/admit", {})
    wait(lambda: status(ski_t["id"])["status"] in ("optimized", "failed"), 60, "the stage requested by hand")
    check("admission rule: a stage can be requested by hand against the rule", adm.get("queued") is True and adm.get("stage") == "optimize" and status(ski_t["id"])["status"] == "optimized")
    check("admission rule: a wrong policy is refused", call("/api/admission", {"mode": "sometimes"}).get("http_status") == 400)
    call("/api/admission", {"mode": "always"})

    # 5e. production comparison: the side that was faster in the last comparisons on a data set answers there
    duel_t = call("/api/templates", {"sql": "-- selftest duel\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    dstub, dflag = os.path.join(cfg.VAR, "duel.sh"), os.path.join(cfg.VAR, "duel.flag")
    open(dstub, "w").write(f'#!/bin/sh\nif [ -e {dflag} ]; then sleep 0.3; fi\nexec {real} "$@"\n'); os.chmod(dstub, 0o755)
    rep = rt.validator.validate(rt.templates.get(duel_t["id"]), dstub)
    rt.cache.add(duel_t["id"], "optimized", dstub, [], {"origin": "selftest-stub", "report": rep, "faster": True})
    cfg.RACE_WINDOW = 3; open(dflag, "w").close()           # the program is now 0.3 s slower than on the development store
    first = [call("/api/query", {"template_id": duel_t["id"], "race": True}) for _ in range(3)]
    slow = call("/api/query", {"template_id": duel_t["id"]})
    st_slow = status(duel_t["id"])["standings"].get(cfg.family_dev(src["family"]), {})
    check("production comparison: a program that is slower than the reference on a data set stops answering there",
          all(x.get("path") == "optimized" and x.get("equal") is True for x in first) and slow.get("path") == "reference" and "slower" in slow.get("note", "")
          and st_slow.get("by") == "reference" and st_slow.get("basis") == "sampled", f"standing {st_slow.get('by')}, program {st_slow.get('program_s', 0) * 1000:.0f} ms against {st_slow.get('reference_s', 0) * 1000:.1f} ms")
    os.remove(dflag)
    # the other direction: the gate held this program back (it was slower on the development store when it was validated);
    # every second run is compared without being asked to, and once it has been faster three times it answers
    up_t = call("/api/templates", {"sql": "-- selftest promote\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    rep = rt.validator.validate(rt.templates.get(up_t["id"]), real)
    rt.cache.add(up_t["id"], "optimized", real, [], {"origin": "selftest-stub", "report": rep, "faster": False})
    held = call("/api/query", {"template_id": up_t["id"]}); cfg.RACE_EVERY = 2
    runs = [call("/api/query", {"template_id": up_t["id"]}) for _ in range(7)]
    back = call("/api/query", {"template_id": up_t["id"]}); st_up = status(up_t["id"])["standings"].get(cfg.family_dev(src["family"]), {})
    check("production comparison: sampled runs compare both sides, and a program the gate held back answers once it has been faster",
          held.get("path") == "reference" and "not faster" in held.get("note", "") and sum(1 for x in runs if x.get("sampled") and x.get("equal") is True) >= 3
          and back.get("path") == "optimized" and st_up.get("by") == "program" and st_up.get("basis") == "sampled" and call("/api/state?lite=1")["counters"]["sampled"] >= 3,
          f"{sum(1 for x in runs if x.get('sampled'))} of 7 runs sampled, then answered by {back.get('path')}: program {st_up.get('program_s', 0) * 1000:.1f} ms against {st_up.get('reference_s', 0) * 1000:.1f} ms")
    cfg.RACE_EVERY, cfg.RACE_WINDOW = 0, 0

    # 5f. a recorded fact withdrawn from the catalog (data unchanged): the program refuses or crashes, the reference answers
    wd = [n for n, d in call("/api/state?lite=1")["datasets"].items() if d.get("withdrawn")]
    q3, q9 = builtin.get(("tpch", "q03")), builtin.get(("tpch", "q09"))
    if q3 and q9 and q3 in imported and q9 in imported:
        truth = call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1"})
        r = call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1_nokey", "race": True})
        check("a withdrawn fact (keys not recorded as unique): the program refuses and the reference answers the same rows",
              set(wd) == {"tpch_sf1_nokey", "tpch_sf1_nominmax"} and r.get("path") == "guard_fallback" and "ASSUMPTION VIOLATED" in r.get("note", "") and same_rows(r, truth),
              r.get("note", "")[:90])
        truth = call("/api/query", {"template_id": q9["id"], "dataset": "tpch_sf1"})
        r = call("/api/query", {"template_id": q9["id"], "dataset": "tpch_sf1_nominmax", "race": True})
        check("withdrawn minima and maxima: the program that crashes is answered by the reference, counted as a program error",
              r.get("path") == "program_error" and same_rows(r, truth), r.get("note", "")[:60])

    # 6. PATH lines: a program reports per recorded fact whether it took the fast or the general path
    path_t = call("/api/templates", {"sql": "-- selftest paths\n" + src["sql"], "params": [p["default"] for p in src["params"]], "dataset": cfg.family_dev(src["family"])})
    pstub = os.path.join(cfg.VAR, "paths.sh")
    open(pstub, "w").write(f'#!/bin/sh\necho "PATH dense_keys=fast" >&2\necho "PATH sorted_dates=general" >&2\nexec {real} "$@"\n')
    os.chmod(pstub, 0o755)
    rep = rt.validator.validate(rt.templates.get(path_t["id"]), pstub)
    rt.cache.add(path_t["id"], "optimized", pstub, [], {"origin": "selftest-stub", "report": rep})
    r = call("/api/query", {"template_id": path_t["id"], "race": True})
    want = {"dense_keys": "fast", "sorted_dates": "general"}       # the wrapped program may add PATH lines of its own
    check("PATH lines reach the execution record and the validation report", rep["validated"] and want.items() <= (r.get("paths") or {}).items() and r.get("equal") is True
          and all(want.items() <= x["paths"].items() for x in rep["runs"]) and "PATH" not in r.get("note", ""), r.get("paths"))

    # 7. executions log
    ex = call(f"/api/executions?template_id={src['id']}")
    check("executions log per template with summary", len(ex["executions"]) >= 6 and ex["summary"]["tiers"]["optimized"]["generation_seconds"] is not None
          and all(k in ex["executions"][0] for k in ("ts", "path", "t_program", "t_reference", "params", "version")), f"{len(ex['executions'])} runs")
    check("executions log over all templates", len(call("/api/executions")["executions"]) > len(ex["executions"]))

# 8. boundary
b = call("/api/boundary")
check("boundary: reference time, program times, generation seconds and break-even per query template",
      len(b.get("queries", [])) >= 1 and all(q["t_reference"] > 0 and (q["optimized"] or q["quick"]) for q in b["queries"]),
      ", ".join(f"{q['id']} N*={q['optimized']['break_even_runs']:,.0f}" for q in b.get("queries", []) if q["optimized"] and q["optimized"]["break_even_runs"]))
check("boundary: two groups (unseen workload with recorded costs, TPC-H), update cost of the incremental program, transaction throughputs",
      [g["id"] for g in b.get("groups", [])] == ["pumps", "tpch"] and all(q["quick"]["generation_usd"] for q in b["groups"][0]["queries"])
      and b["update"]["engine_update_s"] and b["update"]["agent_update_s"] and b["update"]["agent_update_durable_s"]
      and b["txn"]["crash_safe"]["agent_tps"] > b["txn"]["crash_safe"]["engine_tps"] > 0 and b["txn"]["fsync_nvme"]["agent_tps"] > 0)
rate = b.get("agent_usd_per_hour")
check("boundary: when its numbers were recorded, and the prices for the dollar view", all(b["recorded"].values()) and b["recorded_range"][0] and b["machine_usd_per_hour"] > 0
      and (rate is None or rate["usd_per_hour"] > 0), f"recorded {time.strftime('%Y-%m-%d', time.localtime(b['recorded_range'][0]))}, agent rate {rate and rate['usd_per_hour']} USD/h")
check("errors are JSON with a message", call("/api/nope").get("http_status") == 404 and "error" in call("/api/query", {"template_id": "x"})
      and call("/api/templates", {"sql": "DROP TABLE lineitem", "dataset": "tpch_sf1"}).get("http_status") == 400)

# 9. power cut (simulated): small inputs in memory, a few seconds per cut, scratch removed afterwards
txn = lambda: call("/api/txn/status")
idle = lambda: (lambda s: s if not s["busy"] else None)(txn())
for survive, expect in (("random", ("N", "N-1")), ("synced_only", ("N-1",)), ("all", ("N",))):
    t0, seed = time.time(), 1000 + len(survive)
    call("/api/txn/powercut", {"survive": survive, "seed": seed})
    s = wait(idle, 120, "the power cut") or {}
    p = s.get("powercut") or {}
    check(f"power cut ({survive}): the engine recovers to commit {' or '.join(expect)}, state hash equals SQLite after the same prefix", s.get("phase") != "error" and p.get("ok") is True
          and p.get("survive") == survive and p.get("seed") == seed and p.get("ts", 0) >= t0
          and p.get("equal") is True and p.get("continues") is True and p.get("recovered_to") in expect and p.get("L") in (p.get("L_prev"), p.get("L_n")),
          s.get("error") or f"commit {p.get('commit')}, {p['data_pages']['survived']}/{p['data_pages']['modified']} pages, {p['log_sectors']['survived']}/{p['log_sectors']['of_record']} sectors, "
                            f"recovered to line {p.get('L')} ({p.get('recovered_to')}), {time.time() - t0:.1f} s")
check("power cut: scratch files under /dev/shm are deleted", not os.path.exists(scratch_dir(PORT)), scratch_dir(PORT))

# 10. data change on TPC-H SF1: a batch builds a new version of store and reference, both are switched together
if "--skip-data" not in sys.argv and ds["tpch_sf1"]["available"]:
    data = lambda: call("/api/data")
    built = lambda: (lambda s: s if not s["busy"] and s["job"]["phase"] in ("done", "error") else None)(data())
    base = cfg.DATASETS["tpch_sf1"]
    stamp = lambda: sorted((os.path.join(d, f), os.stat(os.path.join(d, f)).st_mtime_ns, os.stat(os.path.join(d, f)).st_size) for d, _, fs in os.walk(base["store_dir"]) for f in fs) \
        + [(base["reference_db"], os.stat(base["reference_db"]).st_mtime_ns, os.stat(base["reference_db"]).st_size)]
    before, q3 = stamp(), next(t for t in call("/api/state?lite=1")["templates"] if t["builtin"] == "q03")
    old = call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1", "race": True})
    r = call("/api/data/apply", {"dataset": "tpch_sf1", "batch": "late_shipment"})
    during = []
    while not built():
        during.append(call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1", "race": True})); time.sleep(0.3)
    s = data(); d1 = s["datasets"]["tpch_sf1"]; v = d1["versions"][-1] if d1["versions"] else {}
    facts = {c["name"]: (c["before"], c["after"]) for c in v.get("changes", []) if c["kind"] == "fact"}
    check("data change: the batch built version 1 of store and reference and both were switched", s["job"]["phase"] == "done" and not s["job"]["error"] and d1["current"] == 1
          and v["batch"]["inserted_orders"] == 1 and v["rows"]["orders"] == 1500001, s["job"]["error"] or f"{sum(x['seconds'] for x in v['steps']):.1f} s, rows {v.get('rows')}")
    vs = [x.get("version") for x in during]; n_old = vs.count(0)    # the loop runs until the job ends, the last queries may come after the switch
    check("data change: queries that arrived meanwhile were answered from the old version", n_old >= 1 and vs == sorted(vs) and set(vs) <= {0, 1} and all(x.get("equal") is True for x in during)
          and v.get("served_during_build", 0) >= n_old - 1, f"{len(during)} queries while the job ran, {n_old} before the switch, {v.get('served_during_build')} counted")
    spread = facts.get("spread.l_shipdate-o_orderdate")
    check("data change: the fact that stopped holding is rewritten and reported", spread == ("1,121", f"1,{cfg.MAINT['late_days']}") and v["facts_changed"] == len(facts) >= 1,
          "; ".join(f"{k}: {a} -> {b}" for k, (a, b) in facts.items()))
    new = call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1", "race": True})
    key = str(v["batch"]["witness"]["orderkey"]) if v.get("batch", {}).get("witness") else "?"
    check("data change: cached programs answer on the new version without recompilation and equal the reference", len(v["checks"]) >= len([t for t in imported if t["family"] == "tpch"]) >= 1
          and all(c["equal"] is True and c["version"] == 1 and c["path"] == "optimized" for c in v["checks"]) and new.get("version") == 1 and new.get("equal") is True
          and new["result"][0][0] == key and old["result"][0][0] != key and not [j for j in call("/api/state?lite=1")["jobs"] if j["template_id"] == q3["id"] and j["stage"] != "import"],
          f"Q3 first row was order {old['result'][0][0]}, is now the late order {new['result'][0][0]}")
    store = call("/api/state")["datasets"]["tpch_sf1"]
    check("data change: the store panel reads the facts of the new version", store["version"] == 1 and any(f"[1, {cfg.MAINT['late_days']}] days" in x for t in store["store"]["tables"] for x in t["view"]["other"]))
    call("/api/data/apply", {"dataset": "tpch_sf1", "batch": "remove_late"})
    while not built(): time.sleep(0.2)
    s = data(); d2 = s["datasets"]["tpch_sf1"]; v2 = d2["versions"][-1]
    back = {c["name"]: (c["before"], c["after"]) for c in v2["changes"] if c["kind"] == "fact"}
    check("data change: deleting the late order tightens the fact again (version 2)", d2["current"] == 2 and back.get("spread.l_shipdate-o_orderdate") == (f"1,{cfg.MAINT['late_days']}", "1,121")
          and all(c["equal"] for c in v2["checks"]) and v2["rows"]["orders"] == 1500000, s["job"]["error"] or "; ".join(f"{k}: {a} -> {b}" for k, (a, b) in back.items()))
    bad = call("/api/data/apply", {"dataset": "tpch_sf1", "batch": "remove_late"})
    while not built(): time.sleep(0.2)
    s = data()
    check("data change: a batch that cannot be built is refused and the current version keeps answering", s["job"]["phase"] == "error" and "no order" in s["job"]["error"]
          and s["datasets"]["tpch_sf1"]["current"] == 2 and call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1", "race": True}).get("equal") is True, s["job"]["error"])
    check("data change: batches are offered on TPC-H SF1 only", call("/api/data/apply", {"dataset": "tpch_sf10", "batch": "routine"}).get("http_status") == 400)
    call("/api/data/reset", {"dataset": "tpch_sf1"})
    r = call("/api/query", {"template_id": q3["id"], "dataset": "tpch_sf1", "race": True})
    check("data change: back to version 0; the copies are gone and the experiment store and database were never written", r.get("version") == 0 and r.get("equal") is True
          and r["result"][0][0] == old["result"][0][0] and not os.path.exists(os.path.join(cfg.VAR, "versions", "tpch_sf1")) and stamp() == before)

# 11. transactions: prepare, start, kill, compare; throughput race
if "--skip-kill" not in sys.argv:
    done = lambda: (lambda s: s if (s["phase"] in ("done", "error") and not s["busy"]) else None)(txn())
    call("/api/txn/prepare", {})
    s = wait(lambda: (lambda s: s if (s["prepared"] and not s["busy"]) or s["phase"] == "error" else None)(txn()), 900, "txn prepare")
    check("txn: prepared a stream and both pristine databases", bool(s and s["prepared"]), s and (s["prepared"] or s["error"]))
    if s and s["prepared"]:
        call("/api/txn/start", {})
        wait(lambda: txn()["phase"] in ("running", "finished", "error"), 600, "the transaction run to start")
        time.sleep(0.2)
        call("/api/txn/kill", {})
        r = (wait(done, 900, "recovery and comparison") or {}).get("result") or {}
        check("txn: killed after ~0.2 s, state hashes equal", r.get("equal") is True and r.get("no_acknowledged_write_lost") is True,
              f"{'SIGKILL landed' if r.get('killed') else 'the stream had already ended'} at {r.get('elapsed_ms')} ms, L={r.get('L')}, printed={r.get('printed_lines')}, sha256 {str(r.get('agent_sha256'))[:12]}")
        call("/api/txn/start", {"kill_after_lines": 100000})
        wait(lambda: txn()["run"], 600, "the second run"); r = (wait(done, 900, "recovery and comparison") or {}).get("result") or {}
        check("txn: killed in mid-stream (after 100,000 printed results), state hashes equal", r.get("killed") is True and r.get("equal") is True
              and 0 < r.get("L", 0) < r.get("lines", 0) and r["L"] >= r["last_acknowledged_write"], f"L={r.get('L')}, printed={r.get('printed_lines')}, {r.get('elapsed_ms')} ms")
        call("/api/txn/race", {})
        race = (wait(lambda: (lambda s: s if (s["race"] and not s["busy"]) or s["phase"] == "error" else None)(txn()), 900, "the throughput race") or {}).get("race") or {}
        check("txn: full race reports two throughputs", race.get("agent", {}).get("tps", 0) > 0 and race.get("sqlite", {}).get("tps", 0) > 0 and race.get("results_equal") is True,
              f"agent {race.get('agent', {}).get('tps', 0):,} txn/s, SQLite {race.get('sqlite', {}).get('tps', 0):,} txn/s")

httpd.shutdown()
shutil.rmtree(scratch_dir(PORT), ignore_errors=True)
skipped = [x for x in ("--skip-kill", "--skip-data") if x in sys.argv]
if failures:
    print(f"\n{len(failures)} CHECK(S) FAILED: " + "; ".join(failures)); sys.exit(1)
shutil.rmtree(cfg.VAR, ignore_errors=True)
print("ALL PASSED" + (f" (without the checks left out by {' '.join(skipped)})" if skipped else ""))
