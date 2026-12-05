// U2: top-20 pumps (model prefix, installed before a day, with an expensive service of one kind)
// by number of readings above a pressure threshold.  See REPORT.md for the plan.
#include "lstore.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <thread>
#include <vector>

#include <immintrin.h>
#include <sched.h>

using namespace lean;

[[noreturn]] static void die(const char* m) {
    fprintf(stderr, "error: %s\n", m);
    exit(2);
}

// CAST(s AS DECIMAL(p,2)) -> cents; rounds half away from zero on a third fractional digit.
static bool parse_decimal2(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t') s++;
    bool neg = false;
    if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
    int64_t ip = 0; int nd = 0;
    while (*s >= '0' && *s <= '9') { ip = ip * 10 + (*s - '0'); s++; if (++nd > 17) return false; }
    int64_t fr = 0; int nf = 0; int rd = 0;
    if (*s == '.') {
        s++;
        while (*s >= '0' && *s <= '9') {
            if (nf < 2) fr = fr * 10 + (*s - '0');
            else if (nf == 2) rd = *s - '0';
            nf++; s++;
        }
    }
    if (nd == 0 && nf == 0) return false;
    while (*s == ' ' || *s == '\t') s++;
    if (*s) return false;
    for (int k = nf; k < 2; k++) fr *= 10;
    int64_t v = ip * 100 + fr + (rd >= 5 ? 1 : 0);
    out = neg ? -v : v;
    return true;
}

static bool parse_date(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    bool neg = false;
    if (*s == '-') { neg = true; s++; }
    int64_t y = 0; int ny = 0;
    while (*s >= '0' && *s <= '9') { y = y * 10 + (*s - '0'); s++; if (++ny > 6) return false; }
    if (ny == 0 || *s != '-') return false;
    s++;
    unsigned m = 0, d = 0; int nm = 0, ndd = 0;
    while (*s >= '0' && *s <= '9') { m = m * 10 + (*s - '0'); s++; if (++nm > 2) return false; }
    if (nm == 0 || *s != '-') return false;
    s++;
    while (*s >= '0' && *s <= '9') { d = d * 10 + (*s - '0'); s++; if (++ndd > 2) return false; }
    while (*s == ' ') s++;
    if (ndd == 0 || *s) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1) return false;
    static const unsigned mdays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    unsigned md = mdays[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > md) return false;
    // days_from_civil (H. Hinnant)
    int64_t yy = y - (m <= 2);
    const int64_t era = (yy >= 0 ? yy : yy - 399) / 400;
    const unsigned yoe = (unsigned)(yy - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    out = era * 146097 + (int64_t)doe - 719468;
    return true;
}

// General path: p_id value -> pump row (open addressing).
struct IdHash {
    std::vector<int64_t> keys;
    std::vector<uint32_t> vals;
    uint64_t mask = 0;
    static uint64_t h(int64_t k) { return ((uint64_t)k * 0x9E3779B97F4A7C15ull) ^ ((uint64_t)k >> 29); }
    void build(const Column& id, uint64_t n) {
        uint64_t cap = 16;
        while (cap < 2 * n + 16) cap <<= 1;
        mask = cap - 1;
        keys.assign(cap, INT64_MIN);
        vals.assign(cap, 0);
        for (uint64_t j = 0; j < n; j++) {
            int64_t k = id.get(j);
            uint64_t s = h(k) & mask;
            while (keys[s] != INT64_MIN && keys[s] != k) s = (s + 1) & mask;
            keys[s] = k; vals[s] = (uint32_t)j;
        }
    }
    int64_t find(int64_t k) const {
        uint64_t s = h(k) & mask;
        while (true) {
            int64_t x = keys[s];
            if (x == k) return vals[s];
            if (x == INT64_MIN) return -1;
            s = (s + 1) & mask;
        }
    }
};

struct Cand { uint64_t cnt; int64_t id; uint64_t row; };
static inline bool better(const Cand& a, const Cand& b) { return a.cnt != b.cnt ? a.cnt > b.cnt : a.id < b.id; }

static const int LIMIT = 20;

template <class CntT>
static int run(const Store& st, int T, std::string_view prefix, int64_t D, int64_t P3, std::string_view kind, int64_t P5) {
    const Table& P = st.table("pump");
    const Table& R = st.table("reading");
    const Table& V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");
    const Column &r_pump = R.col("r_pump"), &r_pr = R.col("r_pressure");

    // ---- facts -> paths ----
    const bool model_dict = p_model.enc == Enc::Dict;
    const bool kind_dict = v_kind.enc == Enc::Dict;
    const uint64_t slot_limit = 4 * P.rows + 65536;
    const bool r_fast = r_pump.max >= r_pump.min && (uint64_t)(r_pump.max - r_pump.min) < slot_limit;
    const bool v_fast = v_pump.max >= v_pump.min && (uint64_t)(v_pump.max - v_pump.min) < slot_limit;
#ifdef FORCE_GENERAL
    const_cast<bool&>(model_dict) = false; const_cast<bool&>(kind_dict) = false;
    const_cast<bool&>(r_fast) = false; const_cast<bool&>(v_fast) = false;
#endif
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    fprintf(stderr, "PATH v_kind_dict=%s\n", kind_dict ? "fast" : "general");
    fprintf(stderr, "PATH r_pump_range_small=%s\n", r_fast ? "fast" : "general");
    fprintf(stderr, "PATH v_pump_range_small=%s\n", v_fast ? "fast" : "general");
    fprintf(stderr, "PATH reading_rows_fit_u32=%s\n", sizeof(CntT) == 4 ? "fast" : "general");
    fprintf(stderr, "PATH r_pressure_zonemap=fast\n");

    // ---- early exits (result provably empty) ----
    if (P.rows == 0 || R.rows == 0 || V.rows == 0) return 0;
    if (P3 >= r_pr.max) return 0;            // no reading above the threshold
    if (P5 >= v_cost.max) return 0;          // no service above the cost threshold
    if (D <= p_inst.min) return 0;           // no pump installed before D
    std::vector<uint8_t> model_ok;
    if (model_dict) {
        model_ok.assign(p_model.dict_size, 0);
        bool any = false;
        for (uint32_t c = 0; c < p_model.dict_size; c++) {
            std::string_view e = p_model.dict_entry(c);
            model_ok[c] = e.size() >= prefix.size() && memcmp(e.data(), prefix.data(), prefix.size()) == 0;
            any |= model_ok[c];
        }
        if (!any) return 0;
    }
    int64_t kcode = -1;
    if (kind_dict) {
        kcode = v_kind.find_code(kind);
        if (kcode < 0) return 0;
    }

    // ---- shared state ----
    IdHash hm;
    if (!r_fast || !v_fast) hm.build(p_id, P.rows);
    const uint64_t r_slots = r_fast ? (uint64_t)(r_pump.max - r_pump.min) + 1 : P.rows;
    const uint64_t v_slots = v_fast ? (uint64_t)(v_pump.max - v_pump.min) + 1 : P.rows;
    std::vector<uint8_t> svc(v_slots, 0);       // written with relaxed atomic stores in phase 1
    std::vector<CntT*> cnt(T, nullptr);         // per-thread reading counts per slot
    std::vector<std::vector<Cand>> top(T);

    const int64_t thr3 = P3 - r_pr.base;        // stored-domain: pr > thr3
    const int64_t thr5 = P5 - v_cost.base;      // stored-domain: cost > thr5
    const int64_t roff = r_pump.min - r_pump.base;   // stored-domain min -> slot 0
    const int64_t voff = v_pump.min - v_pump.base;

    const uint64_t SV_CH = 16384;
    const uint64_t n_sv = (V.rows + SV_CH - 1) / SV_CH;
    const uint64_t SUB = 4;                     // sub-chunks per zone-map block
    const uint64_t n_rd = R.nblocks * SUB;
    const uint64_t n1 = n_sv + n_rd;
    const uint64_t PM_CH = 4096;
    const uint64_t n2 = (P.rows + PM_CH - 1) / PM_CH;
    const bool use_zmap = r_pr.zmap != nullptr && R.nblocks == (R.rows + R.block_rows - 1) / R.block_rows;

    std::atomic<uint64_t> next1{0}, next2{0};
    std::atomic<int> arrived{0};

    auto service_chunk = [&](uint64_t b, uint64_t e) {
        uint8_t* sv = svc.data();
        if (kind_dict) {
            const uint32_t kc = (uint32_t)kcode;
            v_kind.visit_codes([&](auto kp) { v_cost.visit([&](auto cp) { v_pump.visit([&](auto vp) {
                for (uint64_t i = b; i < e; i++) {
                    if ((uint32_t)kp[i] == kc && (int64_t)cp[i] > thr5) {
                        int64_t s;
                        if (v_fast) s = (int64_t)vp[i] - voff;
                        else s = hm.find(v_pump.base + (int64_t)vp[i]);
                        if (s >= 0 && (uint64_t)s < v_slots) __atomic_store_n(&sv[s], (uint8_t)1, __ATOMIC_RELAXED);
                    }
                }
            }); }); });
        } else {
            for (uint64_t i = b; i < e; i++) {
                if (v_cost.get(i) > P5 && v_kind.str(i) == kind) {
                    int64_t s = v_fast ? v_pump.get(i) - v_pump.min : hm.find(v_pump.get(i));
                    if (s >= 0 && (uint64_t)s < v_slots) __atomic_store_n(&sv[s], (uint8_t)1, __ATOMIC_RELAXED);
                }
            }
        }
    };

    auto reading_chunk = [&](uint64_t b, uint64_t e, CntT* c) {
        r_pump.visit([&](auto pp) { r_pr.visit([&](auto pr) {
            if (r_fast) {
                CntT* cc = c - roff;
                for (uint64_t i = b; i < e; i++) cc[(int64_t)pp[i]] += (CntT)((int64_t)pr[i] > thr3);
            } else {
                for (uint64_t i = b; i < e; i++) {
                    if ((int64_t)pr[i] > thr3) {
                        int64_t s = hm.find(r_pump.base + (int64_t)pp[i]);
                        if (s >= 0) c[s]++;
                    }
                }
            }
        }); });
    };

    auto worker = [&](int tid) {
        // phase 1: service marks + reading counts
        CntT* mycnt = nullptr;
        uint64_t it;
        while ((it = next1.fetch_add(1, std::memory_order_relaxed)) < n1) {
            if (it < n_sv) {
                uint64_t b = it * SV_CH, e = std::min(V.rows, b + SV_CH);
                service_chunk(b, e);
            } else {
                uint64_t k = it - n_sv, blk = k / SUB, sub = k % SUB;
                if (use_zmap && r_pr.zmax(blk) <= P3) continue;
                uint64_t bb = blk * R.block_rows, be = std::min(R.rows, bb + R.block_rows);
                if (bb >= be) continue;
                uint64_t len = be - bb;
                uint64_t b = bb + len * sub / SUB, e = bb + len * (sub + 1) / SUB;
                if (b >= e) continue;
                if (!mycnt) {
                    mycnt = (CntT*)calloc(r_slots, sizeof(CntT));
                    if (!mycnt) die("out of memory");
                    cnt[tid] = mycnt;
                }
                reading_chunk(b, e, mycnt);
            }
        }
        // barrier
        arrived.fetch_add(1, std::memory_order_acq_rel);
        int spins = 0;
        while (arrived.load(std::memory_order_acquire) < T) {
            if (++spins < 2000) _mm_pause(); else sched_yield();
        }
        // phase 2: pump filter + join with the service marks + sum of the counts
        std::vector<CntT*> arrs;
        for (int t = 0; t < T; t++) if (cnt[t]) arrs.push_back(cnt[t]);
        std::vector<Cand>& out = top[tid];
        while ((it = next2.fetch_add(1, std::memory_order_relaxed)) < n2) {
            uint64_t b = it * PM_CH, e = std::min(P.rows, b + PM_CH);
            for (uint64_t j = b; j < e; j++) {
                if (p_inst.get(j) >= D) continue;
                if (model_dict) { if (!model_ok[p_model.code(j)]) continue; }
                else {
                    std::string_view m = p_model.str(j);
                    if (m.size() < prefix.size() || memcmp(m.data(), prefix.data(), prefix.size()) != 0) continue;
                }
                int64_t id = p_id.get(j);
                int64_t vs = v_fast ? id - v_pump.min : (int64_t)j;
                if (vs < 0 || (uint64_t)vs >= v_slots || !svc[vs]) continue;
                int64_t rs = r_fast ? id - r_pump.min : (int64_t)j;
                if (rs < 0 || (uint64_t)rs >= r_slots) continue;
                uint64_t c = 0;
                for (CntT* a : arrs) c += a[rs];
                if (c == 0) continue;
                out.push_back(Cand{c, id, j});
                if (out.size() >= 4 * LIMIT) {
                    std::partial_sort(out.begin(), out.begin() + LIMIT, out.end(), better);
                    out.resize(LIMIT);
                }
            }
        }
        size_t k = std::min<size_t>(LIMIT, out.size());
        std::partial_sort(out.begin(), out.begin() + k, out.end(), better);
        out.resize(k);
    };

    // tree spawn: thread t starts children 2t+1, 2t+2, then works, then joins them
    std::vector<std::thread> threads(T);
    struct Spawner {
        static void run(int t, int T, std::vector<std::thread>& th, const decltype(worker)& w) {
            for (int c = 2 * t + 1; c <= 2 * t + 2 && c < T; c++)
                th[c] = std::thread([c, T, &th, &w] { Spawner::run(c, T, th, w); });
            w(t);
            for (int c = 2 * t + 1; c <= 2 * t + 2 && c < T; c++) th[c].join();
        }
    };
    Spawner::run(0, T, threads, worker);

    std::vector<Cand> all;
    for (auto& v : top) all.insert(all.end(), v.begin(), v.end());
    size_t k = std::min<size_t>(LIMIT, all.size());
    std::partial_sort(all.begin(), all.begin() + k, all.end(), better);

    std::string outbuf;
    char tmp[64];
    for (size_t i = 0; i < k; i++) {
        int n = snprintf(tmp, sizeof tmp, "%lld|", (long long)all[i].id);
        outbuf.append(tmp, (size_t)n);
        outbuf.append(p_model.str(all[i].row));
        n = snprintf(tmp, sizeof tmp, "|%llu\n", (unsigned long long)all[i].cnt);
        outbuf.append(tmp, (size_t)n);
    }
    fwrite(outbuf.data(), 1, outbuf.size(), stdout);
    for (auto* c : cnt) free(c);
    return 0;
}

int main(int argc, char** argv) {
    if (argc != 8) die("usage: query <store_dir> <num_threads> <model_prefix> <installed_before> <pressure> <kind> <cost>");
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    if (T > 1024) T = 1024;
    std::string_view prefix(argv[3]);
    int64_t D, P3, P5;
    if (!parse_date(argv[4], D)) die("bad date parameter $2");
    if (!parse_decimal2(argv[5], P3)) die("bad decimal parameter $3");
    std::string_view kind(argv[6]);
    if (!parse_decimal2(argv[7], P5)) die("bad decimal parameter $5");
    try {
        Store st = Store::open(argv[1], {{"pump", "p_id", false}, {"pump", "p_model", false}, {"pump", "p_installed", false},
                                         {"service", "v_pump", false}, {"service", "v_kind", false}, {"service", "v_cost", false},
                                         {"reading", "r_pump", false}, {"reading", "r_pressure", true}});
        const Table& R = st.table("reading");
        int rc;
        if (R.rows < (1ull << 32)) rc = run<uint32_t>(st, T, prefix, D, P3, kind, P5);
        else rc = run<uint64_t>(st, T, prefix, D, P3, kind, P5);
        fflush(stdout);
        _exit(rc);   // skip destructors / munmap
    } catch (const std::exception& e) {
        fprintf(stderr, "error: %s\n", e.what());
        return 2;
    }
}
