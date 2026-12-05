// TPC-H Q9 on an AgentDB store. Usage: ./q09 <store_dir> <num_threads>
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"

#include <algorithm>
#include <atomic>
#include <map>
#include <string>
#include <thread>
#include <vector>

typedef __int128 i128;

static void die(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

static std::string fmt_scaled(i128 v, int scale) {  // exact decimal with `scale` fractional digits
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-v) : (unsigned __int128)v;
    std::string d;
    do { d.push_back(char('0' + (int)(u % 10))); u /= 10; } while (u);
    while ((int)d.size() <= scale) d.push_back('0');
    std::reverse(d.begin(), d.end());
    std::string r = neg ? "-" : "";
    r += d.substr(0, d.size() - scale);
    if (scale > 0) { r += '.'; r += d.substr(d.size() - scale); }
    return r;
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nthreads = std::max(1, std::atoi(argv[2]));
    adb::Store st(argv[1]);
    const adb::Table& P = st.table("part");
    const adb::Table& S = st.table("supplier");
    const adb::Table& PS = st.table("partsupp");
    const adb::Table& O = st.table("orders");
    const adb::Table& N = st.table("nation");
    const adb::Table& L = st.table("lineitem");

    // Rowid joins are exact equi-joins only if each referenced key is unique (otherwise one lineitem could
    // match several rows but the rowid names only one).
    if (!P.fact_true("pk_unique")) die("part pk_unique");
    if (!S.fact_true("pk_unique")) die("supplier pk_unique");
    if (!PS.fact_true("pk_unique")) die("partsupp pk_unique");
    if (!O.fact_true("pk_unique")) die("orders pk_unique");
    if (!N.fact_true("pk_unique")) die("nation pk_unique");

    // part: p_name LIKE '%green%'
    const adb::Column& pname = P.col("p_name");
    std::vector<uint8_t> green(P.rows);
    for (int64_t i = 0; i < P.rows; i++) green[i] = pname.str(i).find("green") != std::string_view::npos;

    // supplier -> nation row (-1 = unresolved -> no join partner)
    const adb::Column& snat = S.col("s_nationkey_row");
    std::vector<int32_t> supp_nat(S.rows);
    for (int64_t i = 0; i < S.rows; i++) supp_nat[i] = (int32_t)snat.get(i);

    // partsupp supplycost
    std::vector<int64_t> pscost(PS.rows);
    if (PS.rows) PS.col("ps_supplycost").decode(0, PS.rows, pscost.data());

    // orders -> year index
    const adb::Column& od = O.col("o_orderdate");
    int ymin = 0, ymax = -1;
    if (O.rows) { ymin = adb::year_of((int32_t)od.min); ymax = adb::year_of((int32_t)od.max); }
    int nyears = ymax - ymin + 1;
    if (nyears < 1) nyears = 1;
    std::vector<int32_t> ord_year(O.rows);
    for (int64_t i = 0; i < O.rows; i++) ord_year[i] = adb::year_of((int32_t)od.get(i)) - ymin;

    const int64_t NN = N.rows;
    const adb::Column &lo = L.col("l_orderkey_row"), &lp = L.col("l_partkey_row"), &ls = L.col("l_suppkey_row"),
                      &lps = L.col("l_partsupp_row"), &lep = L.col("l_extendedprice"), &ldi = L.col("l_discount"),
                      &lq = L.col("l_quantity");
    const int64_t LR = L.rows, B = 16384, nblk = (LR + B - 1) / B;
    std::atomic<int64_t> next{0};
    std::vector<std::vector<i128>> acc(nthreads, std::vector<i128>((size_t)NN * nyears, 0));
    std::vector<std::vector<uint8_t>> seen(nthreads, std::vector<uint8_t>((size_t)NN * nyears, 0));

    auto worker = [&](int t) {
        std::vector<int64_t> bo(B), bp(B), bs(B), bps(B), bep(B), bdi(B), bq(B);
        i128* a = acc[t].data();
        uint8_t* sn = seen[t].data();
        for (;;) {
            int64_t b = next.fetch_add(1);
            if (b >= nblk) break;
            int64_t s = b * B, n = std::min(B, LR - s);
            lp.decode(s, n, bp.data());
            lo.decode(s, n, bo.data());
            ls.decode(s, n, bs.data());
            lps.decode(s, n, bps.data());
            lep.decode(s, n, bep.data());
            ldi.decode(s, n, bdi.data());
            lq.decode(s, n, bq.data());
            for (int64_t i = 0; i < n; i++) {
                int64_t pr = bp[i];
                if (pr < 0 || !green[pr]) continue;
                int64_t sr = bs[i], orr = bo[i], psr = bps[i];
                if (sr < 0 || orr < 0 || psr < 0) continue;
                int32_t nat = supp_nat[sr];
                if (nat < 0) continue;
                i128 amount = (i128)bep[i] * (100 - bdi[i]) - (i128)pscost[psr] * bq[i];  // units of 1e-4
                size_t g = (size_t)nat * nyears + ord_year[orr];
                a[g] += amount;
                sn[g] = 1;
            }
        }
    };
    std::vector<std::thread> th;
    for (int t = 1; t < nthreads; t++) th.emplace_back(worker, t);
    worker(0);
    for (auto& x : th) x.join();

    // merge by nation name (GROUP BY n_name), then ORDER BY name ASC, year DESC
    const adb::Column& nname = N.col("n_name");
    std::map<std::string, std::map<int, i128>> res;
    for (int64_t nr = 0; nr < NN; nr++)
        for (int y = 0; y < nyears; y++) {
            size_t g = (size_t)nr * nyears + y;
            bool any = false; i128 sum = 0;
            for (int t = 0; t < nthreads; t++) { any |= seen[t][g] != 0; sum += acc[t][g]; }
            if (!any) continue;
            res[std::string(nname.str(nr))][ymin + y] += sum;
        }
    std::string out;
    for (auto& kv : res)
        for (auto it = kv.second.rbegin(); it != kv.second.rend(); ++it) {
            out += kv.first; out += '|'; out += std::to_string(it->first); out += '|';
            out += fmt_scaled(it->second, 4); out += '\n';
        }
    std::fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
