#!/usr/bin/env python3
"""Token usage and wall time of every experiment sub-agent session (rounds 2-4), from the session transcripts.
   session_usage.py <subagents_dir> --out results/session_usage.json
Usage is counted once per API message (transcript lines repeat it for every content block of a message)."""
import argparse, datetime, glob, json
ap = argparse.ArgumentParser(); ap.add_argument("dir"); ap.add_argument("--out", required=True); a = ap.parse_args()
rows = []
for meta in sorted(glob.glob(a.dir + "/*.meta.json")):
    desc = json.load(open(meta)).get("description", "")
    seen, tok, t0, t1, model = {}, {"input": 0, "output": 0, "cache_write": 0, "cache_read": 0}, None, None, None
    for line in open(meta[:-10] + ".jsonl", errors="replace"):
        try: o = json.loads(line)
        except ValueError: continue
        ts = o.get("timestamp")
        if ts: t0 = t0 or ts; t1 = ts
        m = o.get("message") or {}
        if o.get("type") == "assistant" and m.get("id") and m.get("usage"):
            seen[m["id"]] = m["usage"]; model = m.get("model") or model
    for u in seen.values():
        tok["input"] += u.get("input_tokens", 0); tok["output"] += u.get("output_tokens", 0)
        tok["cache_write"] += u.get("cache_creation_input_tokens", 0); tok["cache_read"] += u.get("cache_read_input_tokens", 0)
    f = lambda s: datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
    rows.append({"session": desc, "model": model, "api_messages": len(seen), "tokens": tok,
                 "wall_s": round((f(t1) - f(t0)).total_seconds()) if t0 and t1 else None})
json.dump(rows, open(a.out, "w"), indent=1)
for r in rows: print(f"{r['session'][:40]:40s} {str(r['model'])[-9:]:9s} {r['wall_s']:6d}s in={r['tokens']['input']:7d} out={r['tokens']['output']:7d} cw={r['tokens']['cache_write']:8d} cr={r['tokens']['cache_read']:9d}")
