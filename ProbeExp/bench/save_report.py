#!/usr/bin/env python3
"""save_report.py <agent transcript .output (JSONL)> <dest REPORT.md> <agent label>
Copies the REPORT.md content that a sub-agent put at the end of its final message (it could not write the file itself)."""
import json, re, sys
src, dst, label = sys.argv[1:4]
last = None
for ln in open(src, encoding="utf-8"):
    try: r = json.loads(ln)
    except ValueError: continue
    msg = r.get("message") or {}
    if r.get("type") == "assistant" and isinstance(msg.get("content"), list):
        t = "".join(c.get("text", "") for c in msg["content"] if c.get("type") == "text")
        if t.strip(): last = t
if not last: sys.exit("no assistant text found")
m = re.search(r"^.*REPORT\.md[^\n]*\(content[^\n]*\n", last, re.M) or re.search(r"^#+ *REPORT\.md[^\n]*\n", last, re.M)
body = last[m.end():] if m else last
body = body.strip().strip("`").strip()
if body.startswith("markdown\n"): body = body[len("markdown\n"):]
note = (f"<!-- Written by the {label} agent; the harness did not let the sub-agent create this file, so the coordinator "
        f"saved it verbatim from the agent's final message. -->\n\n")
open(dst, "w", encoding="utf-8").write(note + body.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&") + "\n")
print(dst, len(body), "chars;", "split at REPORT marker" if m else "WHOLE MESSAGE (no marker)")
