"""SQL templates (queries with parameters $1..$n) and the parameter-set generator the validator and the UI use."""
import datetime, hashlib, json, os, random, re, threading, time
from . import config as cfg

SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]
WORDS = ["green", "red", "blue", "almond", "azure", "chocolate", "ivory", "lemon", "navy", "peach", "rose", "tan", "white"]
# value lists for string parameters: the one containing the default is used; edges = no match / matches (nearly) all
STRINGS = [(SEGMENTS, ["NOSUCHSEGMENT"]), (WORDS, ["zzzz", "e"])]
DATE_RANGE, DATE_EDGES = (datetime.date(1992, 1, 1), datetime.date(1998, 12, 31)), ["1900-01-01", "2100-12-31"]
STATUSES = ("reference-only", "compiling:quick", "quick", "compiling:optimize", "optimized", "failed")


def normalise(sql):
    return " ".join(sql.split())


def canonical(sql):
    """Comment-, case- and whitespace-insensitive form: how the fake agent recognises a template it has a program for."""
    return normalise(re.sub(r"--[^\n]*", " ", sql)).rstrip("; ").lower()


def template_id(sql):
    return hashlib.sha256(normalise(sql).encode()).hexdigest()[:12]


def infer_type(sql, i, default):
    m = re.search(rf"CAST\s*\(\s*\${i}\s+AS\s+(\w+)", sql, re.I)
    cast = m.group(1).upper() if m else ""
    if cast == "DATE" or (not cast and re.fullmatch(r"\d{4}-\d\d-\d\d", default)): return "date"
    if cast in ("DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL") or (not cast and re.fullmatch(r"-?\d+\.\d+", default)): return "decimal"
    if "INT" in cast or (not cast and re.fullmatch(r"-?\d+", default)): return "int"
    return "string"


def n_params(sql):
    return max([int(x) for x in re.findall(r"\$(\d+)", re.sub(r"--[^\n]*", " ", sql))], default=0)


class Template:
    def __init__(self, sql, params, family, name=None, doc="", builtin=None, replay=None):
        self.id, self.sql, self.family, self.doc, self.builtin = template_id(sql), sql, family, doc, builtin
        self.replay = replay                           # replay mode only: a failure to simulate (agents.REPLAY_OUTCOMES)
        self.name = name or f"t-{self.id[:6]}"
        # optional domain of a parameter: `values` (list), `range` ([low, high]) and `edges` ([low edge, high edge])
        self.params = [{"name": f"${i}", "type": infer_type(sql, i, str(p["default"])), "default": str(p["default"]),
                        "doc": p.get("doc", ""), **{k: p[k] for k in ("values", "range", "edges") if p.get(k) is not None}}
                       for i, p in enumerate(params, 1)]
        self.columns, self.types = None, None          # filled by the first reference execution
        self.created, self.status, self.history = time.time(), None, []
        self.set_status("reference-only", "registered")

    def defaults(self):
        return [p["default"] for p in self.params]

    def set_status(self, status, note=""):
        assert status in STATUSES
        self.status = status
        self.history.append({"ts": time.time(), "status": status, "note": note})

    def public(self):
        return {k: getattr(self, k) for k in ("id", "name", "sql", "family", "doc", "builtin", "params", "columns", "types",
                                              "created", "status", "history", "replay")}


def _random_value(p, rnd, edge=None):
    """One value for parameter p. edge: None = random (sometimes an edge value), 0 = low edge, 1 = high edge."""
    typ, default = p["type"], p["default"]
    if edge is None and rnd.random() < 0.15: edge = rnd.randrange(2)
    if edge is not None and p.get("edges"): return str(p["edges"][edge % len(p["edges"])])
    if edge is None and p.get("values"): return str(rnd.choice(p["values"]))
    if edge is None and p.get("range"):                 # a declared domain replaces the TPC-H defaults below
        lo, hi = p["range"]
        if typ == "date":
            lo, hi = datetime.date.fromisoformat(str(lo)), datetime.date.fromisoformat(str(hi))
            return (lo + datetime.timedelta(days=rnd.randint(0, (hi - lo).days))).isoformat()
        if typ == "int": return str(rnd.randint(int(lo), int(hi)))
        return f"{rnd.uniform(float(lo), float(hi)):.{max(2, len(default.partition('.')[2]))}f}"
    if typ == "date":
        if edge is not None: return DATE_EDGES[edge]
        lo, hi = DATE_RANGE
        if rnd.random() < 0.5:                 # near the default, so that ranges between two dates are often non-empty
            try: return (datetime.date.fromisoformat(default) + datetime.timedelta(days=rnd.randint(-400, 400))).isoformat()
            except (ValueError, OverflowError): pass
        return (lo + datetime.timedelta(days=rnd.randint(0, (hi - lo).days))).isoformat()
    if typ in ("decimal", "int"):
        if edge is not None: return ["0" if typ == "int" else "-1", "1000000"][edge]
        digits = 0 if typ == "int" else min(2, len(default.partition(".")[2]))
        try: top = abs(float(default)) * 2 or 10.0
        except ValueError: top = 10.0
        return f"{rnd.uniform(0, top):.{digits}f}"
    values, edges = next(((v, e) for v, e in STRINGS if default in v), ([default], ["NOSUCHVALUE"]))
    return edges[edge % len(edges)] if edge is not None else rnd.choice(values)


def random_params(t, rnd=random):
    return [_random_value(p, rnd) for p in t.params]


def param_sets(t, n, seed=1):
    """The default set, then n generated sets: all-low edges, all-high edges (empty ranges, values outside the data),
    then random ones. Deterministic for a given seed."""
    rnd = random.Random(f"{t.id}/{seed}")
    sets = [t.defaults()]
    for k in range(4 * n if t.params else 0):  # duplicates are dropped, so allow a few extra draws
        s = [_random_value(p, rnd, edge=k if k < 2 else None) for p in t.params]
        if s not in sets: sets.append(s)
        if len(sets) > n: break
    return sets


class Templates:
    def __init__(self):
        self.by_id, self.lock = {}, threading.Lock()

    def get(self, tid):
        if tid not in self.by_id: raise KeyError(f"unknown template {tid!r}")
        return self.by_id[tid]

    def all(self):
        return sorted(self.by_id.values(), key=lambda t: (t.builtin is None, t.builtin or "", t.created))

    def register(self, sql, params, family, **kw):
        if n_params(sql) != len(params):
            raise ValueError(f"the SQL uses {n_params(sql)} parameter(s) but {len(params)} default value(s) were given")
        t = Template(sql, params, family, **kw)
        with self.lock:
            t = self.by_id.setdefault(t.id, t)
            if not t.builtin:                         # templates registered through the API survive a restart
                user = [{"sql": x.sql, "params": x.params, "family": x.family, "name": x.name, "doc": x.doc, "replay": x.replay}
                        for x in self.by_id.values() if not x.builtin]
                os.makedirs(cfg.VAR, exist_ok=True)
                json.dump(user, open(os.path.join(cfg.VAR, "templates.json"), "w"), indent=1)
        return t

    def load_saved(self):
        path = os.path.join(cfg.VAR, "templates.json")
        for e in json.load(open(path)) if os.path.exists(path) else []:
            if e.get("family") in cfg.FAMILIES: self.register(**e)

    def load_builtin(self, family=None):
        """The built-in parameterized templates of every family (or one): <param_dir>/queries/*.sql + params.json."""
        for fam in ([family] if family else list(cfg.FAMILIES)):
            self._load_family(fam)

    def _load_family(self, family):
        pdir = cfg.FAMILIES[family]["param_dir"]
        try: spec = json.load(open(f"{pdir}/params.json"))
        except (OSError, ValueError): return           # a family whose templates are missing or unreadable has none

        for q in sorted(spec):
            try: sql, doc = open(f"{pdir}/queries/{q}.sql").read(), spec[q].get("doc", "")
            except OSError: continue
            if "params" in spec[q]:                    # each parameter documented on its own, with its domain
                self.register(sql, spec[q]["params"], family, name=q.upper().replace("Q0", "Q"), doc=doc, builtin=q)
                continue
            parts = re.split(r"(?=\$\d)", doc)[1:]                 # "$3 $4 discount range" documents both $3 and $4
            docs = {}
            for i in range(len(parts) - 1, -1, -1):
                text = parts[i][2:].strip(" ,;")
                docs[int(parts[i][1])] = text or docs.get(int(parts[i + 1][1]) if i + 1 < len(parts) else 0, "")
            self.register(sql, [{"default": d, "doc": docs.get(i, "")} for i, d in enumerate(spec[q]["default"], 1)],
                          family, name=q.upper().replace("Q0", "Q"), doc=doc, builtin=q)
