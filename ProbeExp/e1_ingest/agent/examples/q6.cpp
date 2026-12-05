// example_q6.cpp -- reference usage of store.h (TPC-H Q6), multi-threaded with zone-map block skipping.
//   g++ -O3 -march=native -std=c++17 -pthread -I.. -o q6 q6.cpp && ./q6 <store_dir> [threads]
// SELECT sum(l_extendedprice*l_discount) FROM lineitem
// WHERE l_shipdate >= '1994-01-01' AND l_shipdate < '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24
#include "store.h"
#include <atomic>
#include <chrono>
#include <thread>

int main(int argc, char** argv) {
    adb::Store st(argv[1]);
    int T = argc > 2 ? atoi(argv[2]) : 32;
    const adb::Table& li = st.table("lineitem");
    const adb::Column &sd = li.col("l_shipdate"), &disc = li.col("l_discount"), &qty = li.col("l_quantity"), &ep = li.col("l_extendedprice");
    const int32_t lo = adb::date("1994-01-01"), hi = adb::date("1995-01-01");
    auto t0 = std::chrono::steady_clock::now();
    std::atomic<int64_t> next{0}, skipped{0};
    std::vector<__int128> part(T, 0);
    const int64_t nb = sd.nblocks, B = li.block_rows, n = li.rows;
    auto work = [&](int t) {
        // generic path: decode each block into int64 buffers (works for any stored width)
        std::vector<int64_t> s(B), d(B), q(B), e(B);
        __int128 acc = 0;
        for (int64_t b; (b = next.fetch_add(1)) < nb;) {
            if (sd.zone_max(b) < lo || sd.zone_min(b) >= hi) { skipped++; continue; }   // zone map: skip block
            if (disc.zone_max(b) < 5 || disc.zone_min(b) > 7) { skipped++; continue; }
            int64_t r0 = b * B, m = std::min(B, n - r0);
            sd.decode(r0, m, s.data()); disc.decode(r0, m, d.data()); qty.decode(r0, m, q.data()); ep.decode(r0, m, e.data());
            int64_t a = 0;
            for (int64_t i = 0; i < m; i++)
                a += (s[i] >= lo && s[i] < hi && d[i] >= 5 && d[i] <= 7 && q[i] < 2400) ? e[i] * d[i] : 0;   // cents * hundredths
            acc += a;
        }
        part[t] = acc;
    };
    std::vector<std::thread> th;
    for (int t = 0; t < T; t++) th.emplace_back(work, t);
    for (auto& x : th) x.join();
    __int128 tot = 0; for (auto v : part) tot += v;
    double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    // tot is in 1/10000 units (cents * hundredths)
    long long whole = (long long)(tot / 10000), frac = (long long)(tot % 10000);
    printf("revenue = %lld.%04lld   (%.2f ms, %lld of %lld blocks skipped)\n", whole, frac, ms, (long long)skipped.load(), (long long)nb);
}
