"""Program cache: var/cache/<template_id>/<tier>/ = program (the binary), its sources, meta.json. Only verified
programs are ever handed to the executor."""
import hashlib, json, os, shutil, threading, time
from . import config as cfg

TIERS = ("quick", "optimized")                 # worst to best


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""): h.update(chunk)
    return h.hexdigest()


class Cache:
    def __init__(self):
        self.root, self.lock, self.meta = os.path.join(cfg.VAR, "cache"), threading.Lock(), {}    # (tid, tier) -> meta
        os.makedirs(self.root, exist_ok=True)
        for tid in os.listdir(self.root):
            for tier in TIERS:
                path = os.path.join(self.root, tid, tier, "meta.json")
                if os.path.exists(path): self.meta[(tid, tier)] = json.load(open(path))

    def dir(self, tid, tier):
        return os.path.join(self.root, tid, tier)

    def add(self, tid, tier, binary, sources, meta):
        """Install a program the verifier accepted (meta["report"]["verified"]); replaces an older one of the same tier."""
        if not meta.get("report", {}).get("verified"): raise ValueError("only verified programs enter the cache")
        final, tmp = self.dir(tid, tier), self.dir(tid, tier) + ".tmp"
        shutil.rmtree(tmp, ignore_errors=True); os.makedirs(tmp)
        shutil.copy2(binary, os.path.join(tmp, "program"))
        for s in sources:
            if os.path.isfile(s): shutil.copy2(s, os.path.join(tmp, os.path.basename(s)))
        meta = {"template_id": tid, "tier": tier, "verified": True, "added": time.time(), "generation_seconds": None, "tokens": None,
                "sha256": sha256(binary), "sources": sorted(os.path.basename(s) for s in sources if os.path.isfile(s)), **meta}
        json.dump(meta, open(os.path.join(tmp, "meta.json"), "w"), indent=1)
        with self.lock:
            shutil.rmtree(final, ignore_errors=True); os.rename(tmp, final)
            self.meta[(tid, tier)] = meta
        return meta

    def get(self, tid, tier):
        m = self.meta.get((tid, tier))
        return {**m, "binary": os.path.join(self.dir(tid, tier), "program")} if m and m.get("verified") else None

    def best(self, tid):
        return self.get(tid, "optimized") or self.get(tid, "quick")

    def entries(self, tid=None):
        return [m for (t, _), m in sorted(self.meta.items()) if m.get("verified") and tid in (None, t)]

    def quarantine(self, tid, tier, reason):
        with self.lock:
            m = self.meta.get((tid, tier))
            if not m: return
            m.update(verified=False, quarantined=reason)
            json.dump(m, open(os.path.join(self.dir(tid, tier), "meta.json"), "w"), indent=1)
