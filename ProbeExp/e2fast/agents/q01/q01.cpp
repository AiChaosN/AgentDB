// TPC-H Q1 on an AgentDB store. Usage: ./q01 <store_dir> <num_threads>
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <string>
#include <thread>
#include <vector>

typedef __int128 i128;

struct Acc {
    i128 qty = 0, ep = 0, disc = 0, disc_price = 0, charge = 0;
    int64_t cnt = 0;
};

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// Key bytes of a CHAR(1) column for rows [b, b+n) -> out.
static void key_bytes(const adb::Column& c, int64_t b, int64_t n, uint8_t* out) {
    if (c.enc == adb::Enc::Char1) {
        std::memcpy(out, c.data<uint8_t>() + b, (size_t)n);
        return;
    }
    for (int64_t i = 0; i < n; i++) {
        std::string_view s = c.str(b + i);
        if (s.size() != 1) violated("CHAR(1) group key value is not exactly one byte");
        out[i] = (uint8_t)s[0];
    }
}

static std::string fmt_dec(i128 v, int scale) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    std::string d;
    while (u > 0) { d.push_back(char('0' + (int)(u % 10))); u /= 10; }
    while ((int)d.size() < scale + 1) d.push_back('0');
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
    const adb::Table& L = st.table("lineitem");
    const adb::Column& cq = L.col("l_quantity");
    const adb::Column& ce = L.col("l_extendedprice");
    const adb::Column& cd = L.col("l_discount");
    const adb::Column& ct = L.col("l_tax");
    const adb::Column& crf = L.col("l_returnflag");
    const adb::Column& cls = L.col("l_linestatus");
    const adb::Column& csd = L.col("l_shipdate");
    for (const adb::Column* c : {&cq, &ce, &cd, &ct, &csd})
        if (c->enc != adb::Enc::Int) violated("numeric/date column not Int-encoded");

    // Overflow guard for the __int128 accumulators (uses recorded min/max of the store).
    {
        auto amax = [](const adb::Column& c) { return std::max(std::fabs((long double)c.min), std::fabs((long double)c.max)); };
        long double e = amax(ce);
        long double d = std::max(std::fabs(100.0L - cd.min), std::fabs(100.0L - cd.max));
        long double t = std::max(std::fabs(100.0L + ct.min), std::fabs(100.0L + ct.max));
        long double bound = e * d * t * (long double)std::max<int64_t>(L.rows, 1);
        if (bound > 1.0e37L) violated("sum_charge may overflow 128-bit accumulator");
    }

    const int32_t D = adb::date("1998-09-02");
    const int64_t N = L.rows, B = L.block_rows > 0 ? L.block_rows : 16384;
    const int64_t nblocks = (N + B - 1) / B;
    const bool zone = csd.zone != nullptr && csd.block_rows == B;

    std::vector<std::vector<Acc>> accs(nthreads, std::vector<Acc>(65536));
    std::vector<std::vector<uint8_t>> used(nthreads, std::vector<uint8_t>(65536, 0));
    std::atomic<int64_t> next{0};

    auto worker = [&](int tid) {
        std::vector<int64_t> q(B), e(B), d(B), t(B), sd(B);
        std::vector<uint8_t> rf(B), ls(B);
        Acc* acc = accs[tid].data();
        uint8_t* u = used[tid].data();
        for (;;) {
            int64_t blk = next.fetch_add(1);
            if (blk >= nblocks) break;
            int64_t b = blk * B, n = std::min(B, N - b);
            bool all = false;
            if (zone) {
                if (csd.zone_min(blk) > D) continue;
                all = csd.zone_max(blk) <= D;
            }
            cq.decode(b, n, q.data()); ce.decode(b, n, e.data());
            cd.decode(b, n, d.data()); ct.decode(b, n, t.data());
            if (!all) csd.decode(b, n, sd.data());
            key_bytes(crf, b, n, rf.data()); key_bytes(cls, b, n, ls.data());
            for (int64_t i = 0; i < n; i++) {
                if (!all && sd[i] > D) continue;
                int k = (rf[i] << 8) | ls[i];
                Acc& a = acc[k];
                u[k] = 1;
                i128 dp = (i128)e[i] * (100 - d[i]);
                a.qty += q[i]; a.ep += e[i]; a.disc += d[i];
                a.disc_price += dp; a.charge += dp * (100 + t[i]);
                a.cnt++;
            }
        }
    };
    std::vector<std::thread> th;
    for (int i = 1; i < nthreads; i++) th.emplace_back(worker, i);
    worker(0);
    for (auto& x : th) x.join();

    // Merge; key order (rf byte, ls byte) == ORDER BY l_returnflag, l_linestatus (binary collation).
    for (int k = 0; k < 65536; k++) {
        Acc r; bool any = false;
        for (int tid = 0; tid < nthreads; tid++) {
            if (!used[tid][k]) continue;
            any = true;
            const Acc& a = accs[tid][k];
            r.qty += a.qty; r.ep += a.ep; r.disc += a.disc;
            r.disc_price += a.disc_price; r.charge += a.charge; r.cnt += a.cnt;
        }
        if (!any || r.cnt == 0) continue;
        long double c = (long double)r.cnt;
        double avg_q = (double)((long double)r.qty / 100.0L / c);
        double avg_e = (double)((long double)r.ep / 100.0L / c);
        double avg_d = (double)((long double)r.disc / 100.0L / c);
        std::printf("%c|%c|%s|%s|%s|%s|%.17g|%.17g|%.17g|%lld\n", (char)(k >> 8), (char)(k & 255),
                    fmt_dec(r.qty, 2).c_str(), fmt_dec(r.ep, 2).c_str(), fmt_dec(r.disc_price, 4).c_str(),
                    fmt_dec(r.charge, 6).c_str(), avg_q, avg_e, avg_d, (long long)r.cnt);
    }
    return 0;
}
