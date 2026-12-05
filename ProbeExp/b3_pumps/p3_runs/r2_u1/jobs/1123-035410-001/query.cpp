// U1: monthly energy and flow per region for readings in one pump state, day range [$2, $3).
// Usage: ./query <store_dir> <num_threads> <state> <day_from> <day_to>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <functional>
#include <mutex>
#include <unordered_map>

using namespace agentdb;

#ifndef FORCE_HASH
#define FORCE_HASH 0
#endif
#ifdef FORCE_GENERAL
#define FLAGCONST
#else
#define FLAGCONST const
#endif
namespace {

struct Cell { uint64_t cnt, pw, fl; };   // sums kept modulo 2^64; true sums fit int64 (see REPORT.md)

[[noreturn]] void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}

bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9}) if (s[i] < '0' || s[i] > '9') return false;
    out = date(s);
    return true;
}

int64_t month_index(int64_t day) { Ymd c = civil_from_days(day); return (int64_t)c.y * 12 + (c.m - 1); }
int64_t month_first_day(int64_t mi) {
    int64_t y = mi >= 0 ? mi / 12 : -((-mi + 11) / 12);
    return days_from_civil(y, (unsigned)(mi - y * 12 + 1), 1);
}

// First row whose value >= v in a sorted numeric column (zone maps narrow the search to one block).
uint64_t lower_row(const Column& c, int64_t v) {
    if (c.rows == 0 || v <= c.min) return 0;
    if (v > c.max) return c.rows;
    uint64_t lo = 0, hi = c.nblocks;              // first block with zmax >= v
    while (lo < hi) { uint64_t m = (lo + hi) / 2; if (c.zmax(m) < v) lo = m + 1; else hi = m; }
    uint64_t b = lo * c.block_rows, e = std::min(c.rows, b + c.block_rows);
    return c.visit([&](auto p) -> uint64_t {
        int64_t target = v - c.base;
        uint64_t l = b, h = e;
        while (l < h) { uint64_t m = (l + h) / 2; if ((int64_t)p[m] < target) l = m + 1; else h = m; }
        return l;
    });
}

struct Item { uint64_t b, e; uint32_t mm; };

// Fast kernel: rows [b,e) all in one month; A points at that month's G+1 cells. Sums in the stored domain.
template <bool Branchy, class PA, class WA, class FA>
void kern_fast(const uint8_t* st, uint8_t s, PA pump, WA pw, FA fl, const uint32_t* T, int64_t off, Cell* A,
               uint64_t b, uint64_t e) {
    for (uint64_t i = b; i < e; i++) {
        if constexpr (Branchy) {
            if (st[i] != s) continue;
            Cell& c = A[T[(int64_t)pump[i] - off]];
            c.cnt++; c.pw += (uint64_t)pw[i]; c.fl += (uint64_t)fl[i];
        } else {
            uint64_t m = st[i] == s;
            uint64_t mask = 0 - m;
            Cell& c = A[T[(int64_t)pump[i] - off]];
            c.cnt += m; c.pw += (uint64_t)pw[i] & mask; c.fl += (uint64_t)fl[i] & mask;
        }
    }
}

template <class F> void with_u8_u16_u32(const Column& c, F&& f) {
    switch (c.width) { case 1: f((const uint8_t*)c.data); break; case 2: f((const uint16_t*)c.data); break;
                       default: f((const uint32_t*)c.data); }
}
template <class F> void with_u8_to_u64(const Column& c, F&& f) {
    switch (c.width) { case 1: f((const uint8_t*)c.data); break; case 2: f((const uint16_t*)c.data); break;
                       case 4: f((const uint32_t*)c.data); break; default: f((const uint64_t*)c.data); }
}

void run_threads(int T, size_t nitems, const std::function<void(int)>& body) {
    int n = (int)std::min<size_t>((size_t)T, std::max<size_t>(nitems, 1));
    std::vector<std::thread> th;
    th.reserve(n);
    for (int t = 1; t < n; t++) th.emplace_back(body, t);
    body(0);
    for (auto& x : th) x.join();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <state> <day_from> <day_to>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const std::string p_state = argv[3];
    int64_t d2, d3;
    if (!parse_date(argv[4], d2) || !parse_date(argv[5], d3)) { fprintf(stderr, "bad date parameter\n"); return 2; }

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump"), &S = st.table("site");
    const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_state = R.col("r_state"),
                 &r_power = R.col("r_power"), &r_flow = R.col("r_flow");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site"), &s_id = S.col("s_id"), &s_region = S.col("s_region");

    // ---------------- facts -> path decisions (all printed once) ----------------
    FLAGCONST bool f_day_sorted = r_day.sorted;
    FLAGCONST bool f_pid_dense = p_id.dense;
    FLAGCONST bool f_sid_dense = s_id.dense;
    FLAGCONST bool f_region_dict = s_region.enc == Enc::Dict;
    FLAGCONST bool f_state_u8 = r_state.enc == Enc::Char1 || (r_state.enc == Enc::Dict && r_state.width == 1);
    FLAGCONST bool f_widths = r_pump.enc == Enc::For && r_pump.width <= 4 && r_power.enc == Enc::For && r_power.width <= 4 &&
                          r_flow.enc == Enc::For;
#ifdef FORCE_GENERAL
    f_day_sorted = f_pid_dense = f_sid_dense = f_region_dict = f_state_u8 = f_widths = false;
#endif
    fprintf(stderr, "PATH r_day_sorted=%s\n", f_day_sorted ? "fast" : "general");
    fprintf(stderr, "PATH p_id_dense=%s\n", f_pid_dense ? "fast" : "general");
    fprintf(stderr, "PATH s_id_dense=%s\n", f_sid_dense ? "fast" : "general");
    fprintf(stderr, "PATH s_region_dict=%s\n", f_region_dict ? "fast" : "general");
    fprintf(stderr, "PATH r_state_byte_codes=%s\n", f_state_u8 ? "fast" : "general");
    fprintf(stderr, "PATH reading_for_widths=%s\n", f_widths ? "fast" : "general");

    std::string out;
    auto finish = [&]() {
        fwrite(out.data(), 1, out.size(), stdout);
        fflush(stdout);
        fflush(stderr);
        _exit(0);
    };

    // ---------------- empty-result short cuts ----------------
    if (R.rows == 0 || d2 >= d3 || p_state.size() != 1) finish();
    const int64_t D0 = std::max(d2, r_day.min), D1 = std::min(d3, r_day.max + 1);   // effective [D0, D1)
    if (D0 >= D1) finish();

    // state predicate
    int64_t state_code = -1;   // byte value (Char1) or dictionary code (Dict)
    if (r_state.enc == Enc::Char1) {
        uint8_t b = (uint8_t)p_state[0];
        if (r_state.counts && r_state.counts[b] == 0) finish();
        state_code = b;
    } else if (r_state.enc == Enc::Dict) {
        state_code = r_state.find_code(p_state);
        if (state_code < 0) finish();
    } else if (r_state.enc != Enc::Plain) {
        violated("r_state has an unexpected encoding");
    }

    // ---------------- regions: site row -> rank in byte order ----------------
    std::vector<uint32_t> region_of_site(S.rows);
    std::vector<std::string_view> region_name;
    if (f_region_dict) {
        for (uint64_t i = 0; i < S.rows; i++) region_of_site[i] = s_region.code(i);
        region_name.resize(s_region.dict_size);
        for (uint32_t c = 0; c < s_region.dict_size; c++) region_name[c] = s_region.dict_entry(c);
    } else if (s_region.enc == Enc::Plain || s_region.enc == Enc::Dict) {
        std::vector<std::string_view> v(S.rows);
        for (uint64_t i = 0; i < S.rows; i++) v[i] = s_region.str(i);
        region_name = v;
        std::sort(region_name.begin(), region_name.end());   // string_view compares as unsigned bytes
        region_name.erase(std::unique(region_name.begin(), region_name.end()), region_name.end());
        for (uint64_t i = 0; i < S.rows; i++)
            region_of_site[i] = (uint32_t)(std::lower_bound(region_name.begin(), region_name.end(), v[i]) - region_name.begin());
    } else {
        violated("s_region has an unexpected encoding");
    }
    const uint32_t G = (uint32_t)region_name.size();
    const uint32_t G1 = G + 1;            // cell G = rows whose pump could not be resolved (must stay empty)

    // site key -> site row
    std::unordered_map<int64_t, uint32_t> site_map;
    if (!f_sid_dense) {
        site_map.reserve(S.rows * 2);
        for (uint64_t i = 0; i < S.rows; i++) site_map.emplace(s_id.get(i), (uint32_t)i);
    }
    // pump row -> region rank
    std::vector<uint32_t> region_of_pump(P.rows);
    for (uint64_t i = 0; i < P.rows; i++) {
        int64_t sk = p_site.get(i);
        uint64_t srow;
        if (f_sid_dense) {
            srow = (uint64_t)(sk - s_id.base);
            if (sk < s_id.min || sk > s_id.max) violated("p_site references a missing site");
        } else {
            auto it = site_map.find(sk);
            if (it == site_map.end()) violated("p_site references a missing site");
            srow = it->second;
        }
        region_of_pump[i] = region_of_site[srow];
    }

    // r_pump stored value -> region rank: Tp[stored - toff]
    const uint32_t* Tp = nullptr;
    int64_t toff = 0;
    std::vector<uint32_t> Tvec;
    std::unordered_map<int64_t, uint32_t> pump_map;   // only for sparse, non-dense pump keys
    if (f_pid_dense) {
        if (r_pump.min < p_id.min || r_pump.max > p_id.max) violated("r_pump references a missing pump");
        Tp = region_of_pump.data();
        toff = p_id.base - r_pump.base;   // pump_row = (r_pump.base + stored) - p_id.base
    } else if (!FORCE_HASH && (uint64_t)(r_pump.max - r_pump.min) < (1ull << 26)) {
        Tvec.assign((size_t)(r_pump.max - r_pump.min + 1), G);
        for (uint64_t i = 0; i < P.rows; i++) {
            int64_t k = p_id.get(i);
            if (k >= r_pump.min && k <= r_pump.max) Tvec[(size_t)(k - r_pump.min)] = region_of_pump[i];
        }
        Tp = Tvec.data();
        toff = r_pump.min - r_pump.base;
    } else {
        pump_map.reserve(P.rows * 2);
        for (uint64_t i = 0; i < P.rows; i++) pump_map.emplace(p_id.get(i), region_of_pump[i]);
    }

    // ---------------- months ----------------
    const int64_t mfirst = month_index(D0), mlast = month_index(D1 - 1);
    const int64_t M = mlast - mfirst + 1;
    #ifndef CAP_CELLS
#define CAP_CELLS (1ull << 16)
#endif
    const uint64_t CAP = CAP_CELLS;
    const int64_t Mb = std::max<int64_t>(1, std::min<int64_t>(M, (int64_t)(CAP / G1)));

    const bool fast = f_day_sorted && f_state_u8 && f_widths && Tp != nullptr;
    // branchless when the state is neither rare nor near-universal
    double sel = 0.5;
    if (r_state.counts) sel = (double)r_state.counts[state_code] / (double)R.rows;
    const bool branchy = sel < 0.12 || sel > 0.97;

    struct Res { uint32_t g; int64_t m; uint64_t cnt, pw, fl; };
    std::vector<Res> res;
    std::mutex mu;

    // general-path month lookup over [D0, D1)
    std::vector<int32_t> month_of_day;
    if (!fast) {
        month_of_day.resize((size_t)(D1 - D0));
        for (int64_t mi = mfirst; mi <= mlast; mi++) {
            int64_t a = std::max(D0, month_first_day(mi)), b = std::min(D1, month_first_day(mi + 1));
            for (int64_t d = a; d < b; d++) month_of_day[(size_t)(d - D0)] = (int32_t)(mi - mfirst);
        }
    }

    for (int64_t mA = mfirst; mA <= mlast; mA += Mb) {
        const int64_t mB = std::min(mlast + 1, mA + Mb);
        const int64_t nmb = mB - mA;
        const int64_t BD0 = std::max(D0, month_first_day(mA)), BD1 = std::min(D1, month_first_day(mB));
        std::vector<Item> items;
        if (fast) {
            uint64_t tot = lower_row(r_day, BD1) - lower_row(r_day, BD0);
            uint64_t ch = std::max<uint64_t>(8192, std::min<uint64_t>(65536, tot / ((uint64_t)T * 4) + 1));
            for (int64_t mi = mA; mi < mB; mi++) {
                int64_t a = std::max(BD0, month_first_day(mi)), b = std::min(BD1, month_first_day(mi + 1));
                uint64_t ra = lower_row(r_day, a), rb = lower_row(r_day, b);
                for (uint64_t x = ra; x < rb; x += ch) items.push_back({x, std::min(rb, x + ch), (uint32_t)(mi - mA)});
            }
        } else {
            for (uint64_t blk = 0; blk < R.nblocks; blk++) {
                if (r_day.zmax(blk) < BD0 || r_day.zmin(blk) >= BD1) continue;
                items.push_back({R.block_begin(blk), R.block_end(blk), 0});
            }
        }
        std::vector<Cell> glob((size_t)(nmb * G1), Cell{0, 0, 0});
        std::atomic<size_t> next{0};
        auto body = [&](int) {
            std::vector<Cell> A((size_t)(nmb * G1), Cell{0, 0, 0});
            if (fast) {
                const uint8_t* sp = (const uint8_t*)r_state.data;
                const uint8_t sc = (uint8_t)state_code;
                with_u8_u16_u32(r_pump, [&](auto pp) { with_u8_u16_u32(r_power, [&](auto wp) { with_u8_to_u64(r_flow, [&](auto fp) {
                    size_t k;
                    while ((k = next.fetch_add(1, std::memory_order_relaxed)) < items.size()) {
                        const Item& it = items[k];
                        Cell* C = A.data() + (size_t)it.mm * G1;
                        if (branchy) kern_fast<true>(sp, sc, pp, wp, fp, Tp, toff, C, it.b, it.e);
                        else kern_fast<false>(sp, sc, pp, wp, fp, Tp, toff, C, it.b, it.e);
                    }
                }); }); });
            } else {
                const size_t BS = 2048;
                std::vector<int64_t> dd(BS), pk(BS), pw(BS), fl(BS);
                std::vector<uint8_t> ok(BS);
                size_t k;
                while ((k = next.fetch_add(1, std::memory_order_relaxed)) < items.size()) {
                    const Item& it = items[k];
                    for (uint64_t b = it.b; b < it.e; b += BS) {
                        uint64_t e = std::min<uint64_t>(it.e, b + BS), n = e - b;
                        r_day.decode(b, e, dd.data());
                        if (r_state.enc == Enc::Plain) {
                            for (uint64_t i = 0; i < n; i++) ok[i] = r_state.str(b + i) == p_state;
                        } else {
                            for (uint64_t i = 0; i < n; i++) ok[i] = r_state.code(b + i) == (uint32_t)state_code;
                        }
                        r_pump.decode(b, e, pk.data());
                        r_power.decode(b, e, pw.data());
                        r_flow.decode(b, e, fl.data());
                        for (uint64_t i = 0; i < n; i++) {
                            if (!ok[i] || dd[i] < BD0 || dd[i] >= BD1) continue;
                            uint32_t g;
                            if (Tp) g = Tp[pk[i] - r_pump.base - toff];
                            else {
                                auto f = pump_map.find(pk[i]);
                                g = f == pump_map.end() ? G : f->second;
                            }
                            Cell& c = A[(size_t)(month_of_day[(size_t)(dd[i] - D0)] - (mA - mfirst)) * G1 + g];
                            c.cnt++; c.pw += (uint64_t)pw[i]; c.fl += (uint64_t)fl[i];
                        }
                    }
                }
            }
            std::lock_guard<std::mutex> lk(mu);
            for (size_t j = 0; j < A.size(); j++) { glob[j].cnt += A[j].cnt; glob[j].pw += A[j].pw; glob[j].fl += A[j].fl; }
        };
        run_threads(T, items.size(), body);
        for (int64_t mm = 0; mm < nmb; mm++) {
            const Cell& bad = glob[(size_t)mm * G1 + G];
            if (bad.cnt) violated("r_pump references a missing pump");
        }
        // fast path sums are in the stored domain: add base * count
        for (uint32_t g = 0; g < G; g++)
            for (int64_t mm = 0; mm < nmb; mm++) {
                const Cell& c = glob[(size_t)mm * G1 + g];
                if (!c.cnt) continue;
                uint64_t pws = c.pw, fls = c.fl;
                if (fast) { pws += (uint64_t)r_power.base * c.cnt; fls += (uint64_t)r_flow.base * c.cnt; }
                res.push_back({g, mA + mm, c.cnt, pws, fls});
            }
    }
    if (M > Mb) std::stable_sort(res.begin(), res.end(), [](const Res& a, const Res& b) { return a.g != b.g ? a.g < b.g : a.m < b.m; });

    out.reserve(res.size() * 64);
    char buf[64];
    for (const Res& r : res) {
        out.append(region_name[r.g].data(), region_name[r.g].size());
        int64_t y = r.m >= 0 ? r.m / 12 : -((-r.m + 11) / 12);
        int64_t mo = r.m - y * 12 + 1;
        char* p = buf;
        *p++ = '|'; p = format_int(y, p);
        *p++ = '|'; p = format_int(mo, p);
        *p++ = '|'; p = format_int((int64_t)r.cnt, p);
        *p++ = '|'; p = format_int((int64_t)r.pw, p);
        *p++ = '|';
        out.append(buf, (size_t)(p - buf));
        double avg = (double)(int64_t)r.fl / ((double)r.cnt * 100.0);
        int n = snprintf(buf, sizeof buf, "%.17g\n", avg);
        out.append(buf, (size_t)n);
    }
    finish();
}
