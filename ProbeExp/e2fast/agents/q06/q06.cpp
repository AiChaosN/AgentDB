// TPC-H Q6 on the AgentDB store. Generic decode path with zone-map block skipping.
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>
#include <string>

typedef __int128 i128;

static void print_i128(i128 v) {
    char buf[64]; int n = 0;
    bool neg = v < 0; unsigned __int128 u = neg ? (unsigned __int128)(-v) : (unsigned __int128)v;
    // value in units of 1/10000
    unsigned __int128 ip = u / 10000; unsigned frac = (unsigned)(u % 10000);
    if (ip == 0) buf[n++] = '0';
    while (ip) { buf[n++] = '0' + (int)(ip % 10); ip /= 10; }
    std::string s; if (neg) s += '-';
    for (int i = n - 1; i >= 0; i--) s += buf[i];
    char f[8]; snprintf(f, sizeof f, ".%04u", frac); s += f;
    printf("%s\n", s.c_str());
}

int main(int argc, char** argv) {
    if (argc < 3) { fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nth = atoi(argv[2]); if (nth < 1) nth = 1;
    adb::Store st(argv[1]);
    const adb::Table& L = st.table("lineitem");
    const adb::Column& sd = L.col("l_shipdate");
    const adb::Column& di = L.col("l_discount");
    const adb::Column& qt = L.col("l_quantity");
    const adb::Column& ep = L.col("l_extendedprice");
    for (const adb::Column* c : {&sd, &di, &qt, &ep})
        if (c->enc != adb::Enc::Int) { fprintf(stderr, "ASSUMPTION VIOLATED: %s not Int-encoded\n", c->name.c_str()); return 3; }
    // DECIMAL columns are stored in hundredths (scale=2) per CATALOG; verify the recorded scale if present.
    for (const adb::Column* c : {&di, &qt, &ep}) {
        auto it = c->props.find("scale");
        if (it == c->props.end() || it->second != "2") { fprintf(stderr, "ASSUMPTION VIOLATED: %s scale != 2\n", c->name.c_str()); return 3; }
    }
    const int64_t n = L.rows;
    const int64_t B = L.block_rows > 0 ? L.block_rows : 16384;
    const int64_t nb = (n + B - 1) / B;
    const int64_t D0 = adb::date("1994-01-01"), D1 = adb::date("1995-01-01");
    const int64_t DLO = 5, DHI = 7, QMAX = 2400; // hundredths

    auto zone_ok = [&](int64_t b) -> bool {
        if (sd.zone && sd.nblocks == nb && (sd.zone_max(b) < D0 || sd.zone_min(b) >= D1)) return false;
        if (di.zone && di.nblocks == nb && (di.zone_max(b) < DLO || di.zone_min(b) > DHI)) return false;
        if (qt.zone && qt.nblocks == nb && qt.zone_min(b) >= QMAX) return false;
        return true;
    };

    std::atomic<int64_t> next{0};
    std::vector<i128> part(nth, 0);
    std::vector<int64_t> cnt(nth, 0);
    auto worker = [&](int t) {
        std::vector<int64_t> a(B), d(B), q(B), e(B);
        i128 sum = 0; int64_t c = 0;
        for (;;) {
            int64_t b = next.fetch_add(1);
            if (b >= nb) break;
            if (!zone_ok(b)) continue;
            int64_t s = b * B, m = std::min(B, n - s);
            sd.decode(s, m, a.data()); di.decode(s, m, d.data());
            qt.decode(s, m, q.data()); ep.decode(s, m, e.data());
            int64_t bs = 0;  // |ep*disc| <= 2^63/ ... use int128 accumulate per block chunk safely
            i128 bsum = 0;
            for (int64_t i = 0; i < m; i++) {
                bool ok = a[i] >= D0 && a[i] < D1 && d[i] >= DLO && d[i] <= DHI && q[i] < QMAX;
                if (ok) { bsum += (i128)e[i] * d[i]; bs++; }
            }
            sum += bsum; c += bs;
        }
        part[t] = sum; cnt[t] = c;
    };
    std::vector<std::thread> th;
    for (int t = 1; t < nth; t++) th.emplace_back(worker, t);
    worker(0);
    for (auto& x : th) x.join();
    i128 total = 0; int64_t count = 0;
    for (int t = 0; t < nth; t++) { total += part[t]; count += cnt[t]; }
    if (count == 0) { printf("None\n"); return 0; }
    print_i128(total);
    return 0;
}
