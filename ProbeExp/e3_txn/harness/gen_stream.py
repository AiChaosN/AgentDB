#!/usr/bin/env python3
"""Generate a transaction stream for E3.   gen_stream.py <csv_dir> <num_txns> <seed> > stream.txt
One transaction per line (format and semantics: ../TXN_SPEC.md). Deterministic for a given (data, n, seed)."""
import datetime, random, sys

MIX = [("NO", 30), ("PAY", 20), ("OS", 25), ("SHIP", 10), ("DEL", 5), ("CO", 10)]
PRIOS = ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"]
MODES = ["REG AIR", "AIR", "RAIL", "SHIP", "TRUCK", "MAIL", "FOB"]
D0 = datetime.date(1992, 1, 1)


def keys(path):
    with open(path, "rb") as f:
        return [int(ln.split(b"|", 1)[0]) for ln in f]


def money(cents):
    s = "-" if cents < 0 else ""
    cents = abs(cents)
    return f"{s}{cents // 100}.{cents % 100:02d}"


def main():
    csv_dir, n, seed = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    rnd = random.Random(seed)
    cust = keys(f"{csv_dir}/customer.tbl")
    custset = set(cust)
    pool = keys(f"{csv_dir}/orders.tbl")          # orders the generator believes exist (it tracks NO and DEL)
    max_cust = max(cust)
    next_key = max(pool) + 1
    far = next_key + 50_000_000                   # base for keys that certainly do not exist
    names = [m for m, _ in MIX]; weights = [w for _, w in MIX]
    out = sys.stdout
    buf = []

    def custkey():
        return rnd.choice(cust) if rnd.random() < 0.99 else max_cust + rnd.randint(1, 100000)

    def orderkey():
        return rnd.choice(pool) if (pool and rnd.random() < 0.97) else far + rnd.randint(1, 10_000_000)

    for _ in range(n):
        t = rnd.choices(names, weights)[0]
        if t == "NO":
            ck = custkey()
            od = D0 + datetime.timedelta(days=rnd.randint(0, 2400))
            lines = []
            for _ in range(rnd.randint(1, 7)):
                sd = od + datetime.timedelta(days=rnd.randint(1, 121))
                lines.append(",".join([str(rnd.randint(1, 200000)), str(rnd.randint(1, 10000)),
                                       money(rnd.randint(1, 50) * 100), money(rnd.randint(90000, 10495000)),
                                       money(rnd.randint(0, 10)), money(rnd.randint(0, 8)),
                                       sd.isoformat(), rnd.choice(MODES)]))
            buf.append(f"NO|{ck}|{od.isoformat()}|{rnd.choice(PRIOS)}|Clerk#{rnd.randint(1, 1000):09d}|{';'.join(lines)}")
            if ck in custset:
                pool.append(next_key); next_key += 1
        elif t == "PAY":
            buf.append(f"PAY|{custkey()}|{money(rnd.randint(100, 500000))}")
        elif t == "OS":
            buf.append(f"OS|{orderkey()}")
        elif t == "SHIP":
            d = D0 + datetime.timedelta(days=rnd.randint(0, 2600))
            buf.append(f"SHIP|{orderkey()}|{d.isoformat()}")
        elif t == "DEL":
            if pool and rnd.random() < 0.97:
                i = rnd.randrange(len(pool)); k = pool[i]; pool[i] = pool[-1]; pool.pop()
            else:
                k = far + rnd.randint(1, 10_000_000)
            buf.append(f"DEL|{k}")
        else:
            buf.append(f"CO|{custkey()}|{rnd.randint(1, 10)}")
        if len(buf) >= 10000:
            out.write("\n".join(buf) + "\n"); buf.clear()
    if buf:
        out.write("\n".join(buf) + "\n")


if __name__ == "__main__":
    main()
