// TPC-H Q3 on an AgentDB store. Usage: ./q03 <store_dir> <num_threads>
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"
#include <algorithm>
#include <atomic>
#include <thread>
#include <string>
#include <vector>

typedef __int128 i128;

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

struct Res { i128 rev; int64_t date; int64_t okey; int64_t shipprio; };
static bool better(const Res& a, const Res& b) {   // ORDER BY revenue DESC, o_orderdate ASC (okey tiebreak)
    if (a.rev != b.rev) return a.rev > b.rev;
    if (a.date != b.date) return a.date < b.date;
    return a.okey < b.okey;
}

static std::string fmt_i128(i128 v) {
    bool neg = v < 0; unsigned __int128 u = neg ? (unsigned __int128)(-v) : (unsigned __int128)v;
    std::string s;
    do { s.push_back(char('0' + (int)(u % 10))); u /= 10; } while (u);
    while (s.size() < 5) s.push_back('0');            // at least one integer digit + 4 fraction digits
    std::reverse(s.begin(), s.end());
    s.insert(s.size() - 4, ".");
    if (neg) s.insert(0, "-");
    return s;
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nt = std::max(1, std::atoi(argv[2]));
    adb::Store st(argv[1]);
    const adb::Table& C = st.table("customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");
    const int64_t X = adb::date("1995-03-15");

    // --- customer filter: c_mktsegment = 'BUILDING' -> bitmap by customer row
    const adb::Column& seg = C.col("c_mktsegment");
    std::vector<uint8_t> cust_ok(C.rows, 0);
    if (seg.enc == adb::Enc::Dict) {
        int64_t code = seg.dict_find("BUILDING");
        if (code >= 0) for (int64_t i = 0; i < C.rows; i++) cust_ok[i] = seg.get(i) == code;
    } else {
        for (int64_t i = 0; i < C.rows; i++) cust_ok[i] = seg.str(i) == "BUILDING";
    }

    // --- orders -> customer via rowid
    if (!O.fact_true("fk_valid.o_custkey")) violated("orders.fk_valid.o_custkey != 1");
    if (!O.fact_true("pk_unique")) violated("orders.pk_unique != 1");
    const adb::Column& ocr = O.col(O.fact("fk_rowid.o_custkey").empty() ? "o_custkey_row" : O.fact("fk_rowid.o_custkey"));
    const adb::Column& od = O.col("o_orderdate");
    const adb::Column& okey = O.col("o_orderkey");
    const adb::Column& osp = O.col("o_shippriority");
    const adb::Column& ep = L.col("l_extendedprice");
    const adb::Column& disc = L.col("l_discount");
    const adb::Column& sd = L.col("l_shipdate");

    // order row range candidate: o_orderdate < X (and, via spread fact, o_orderdate >= X+1-hi)
    int64_t rlo = 0, rhi = O.rows;
    if (od.sorted) {
        auto lb = [&](int64_t v) { int64_t a = 0, b = O.rows; while (a < b) { int64_t m = (a + b) / 2; if (od.get(m) < v) a = m + 1; else b = m; } return a; };
        rhi = lb(X);
        std::string sp = L.fact("spread.l_shipdate-o_orderdate");
        if (!sp.empty() && O.fact_true("li_offsets")) {
            auto comma = sp.find(',');
            if (comma != std::string::npos) {
                int64_t hi = std::strtoll(sp.c_str() + comma + 1, nullptr, 10);
                // l_shipdate > X  and  l_shipdate - o_orderdate <= hi  =>  o_orderdate >= X + 1 - hi
                rlo = std::min(rhi, lb(X + 1 - hi));
            }
        }
    }

    std::vector<std::vector<Res>> local(nt);
    if (O.fact_true("li_offsets")) {
        // Fast path: per order, its lineitems are [off[r], off[r+1]).
        const adb::Column& offc = O.col("li_offsets");
        if (offc.width != 4) violated("li_offsets width != 4");
        const int32_t* off = offc.data<int32_t>();
        std::atomic<int64_t> next(rlo);
        const int64_t CH = 4096;
        auto work = [&](int t) {
            auto& out = local[t];
            for (;;) {
                int64_t b = next.fetch_add(CH);
                if (b >= rhi) break;
                int64_t e = std::min(rhi, b + CH);
                for (int64_t r = b; r < e; r++) {
                    if (od.get(r) >= X) continue;
                    if (!cust_ok[ocr.get(r)]) continue;
                    i128 sum = 0; bool any = false;
                    for (int64_t j = off[r]; j < off[r + 1]; j++) {
                        if (sd.get(j) > X) { sum += (i128)ep.get(j) * (100 - disc.get(j)); any = true; }
                    }
                    if (any) out.push_back(Res{sum, od.get(r), okey.get(r), osp.get(r)});
                }
            }
        };
        std::vector<std::thread> th;
        for (int t = 1; t < nt; t++) th.emplace_back(work, t);
        work(0);
        for (auto& x : th) x.join();
    } else {
        // General path: scan lineitem, resolve order via rowid, accumulate per order row.
        if (!L.fact_true("fk_valid.l_orderkey")) violated("lineitem.fk_valid.l_orderkey != 1");
        const adb::Column& lor = L.col(L.fact("fk_rowid.l_orderkey").empty() ? "l_orderkey_row" : L.fact("fk_rowid.l_orderkey"));
        std::vector<uint8_t> ord_ok(O.rows, 0);
        for (int64_t r = 0; r < O.rows; r++) ord_ok[r] = od.get(r) < X && cust_ok[ocr.get(r)];
        std::vector<i128> sums(O.rows, 0);
        std::vector<uint8_t> hit(O.rows, 0);
        for (int64_t j = 0; j < L.rows; j++) {
            if (sd.get(j) <= X) continue;
            int64_t r = lor.get(j);
            if (!ord_ok[r]) continue;
            sums[r] += (i128)ep.get(j) * (100 - disc.get(j)); hit[r] = 1;
        }
        for (int64_t r = 0; r < O.rows; r++)
            if (hit[r]) local[0].push_back(Res{sums[r], od.get(r), okey.get(r), osp.get(r)});
    }

    std::vector<Res> all;
    for (auto& v : local) all.insert(all.end(), v.begin(), v.end());
    size_t k = std::min<size_t>(10, all.size());
    std::partial_sort(all.begin(), all.begin() + k, all.end(), better);
    for (size_t i = 0; i < k; i++) {
        char d[11]; adb::format_date((int32_t)all[i].date, d); d[10] = 0;
        std::printf("%lld|%s|%s|%lld\n", (long long)all[i].okey, fmt_i128(all[i].rev).c_str(), d, (long long)all[i].shipprio);
    }
    return 0;
}
