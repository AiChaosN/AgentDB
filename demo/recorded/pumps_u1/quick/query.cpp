// query.cpp -- AgentDB query compiler output for template U1:
//   SELECT s_region, year(r_day), month(r_day), count(*), sum(r_power), avg(r_flow)
//   FROM reading JOIN pump ON r_pump = p_id JOIN site ON p_site = s_id
//   WHERE r_state = $1 AND r_day >= $2 AND r_day < $3
//   GROUP BY 1,2,3 ORDER BY 1,2,3
// Usage: ./query <store_dir> <num_threads> <state> <day_from> <day_to>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <immintrin.h>

#include <atomic>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace agentdb;

static constexpr uint32_t BATCH = 2048;

static void path_line(const char* fact, bool fast) {
    fprintf(stderr, "PATH %s=%s\n", fact, fast ? "fast" : "general");
}
[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}
[[noreturn]] static void finish(const std::string& out) {
    if (!out.empty()) fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    fflush(stderr);
    _exit(0);
}

// "[-]Y...-M-D" (DuckDB date literal, validated). Returns false on malformed input.
static bool parse_date(const char* s, int64_t& out) {
    const char* p = s;
    while (*p == ' ') p++;
    bool neg = false;
    if (*p == '-') { neg = true; p++; }
    auto num = [&](int64_t& v, int maxd) {
        int n = 0; v = 0;
        while (*p >= '0' && *p <= '9' && n < maxd) { v = v * 10 + (*p - '0'); p++; n++; }
        return n > 0;
    };
    int64_t y, m, d;
    if (!num(y, 9)) return false;
    if (*p != '-') return false;
    p++;
    if (!num(m, 2)) return false;
    if (*p != '-') return false;
    p++;
    if (!num(d, 2)) return false;
    while (*p == ' ') p++;
    if (*p) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int dim = mdays[m - 1] + (m == 2 && leap);
    if (d > dim) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

static inline int64_t floordiv(int64_t a, int64_t b) { return a / b - ((a % b != 0) && ((a < 0) != (b < 0))); }
static inline int64_t month_index(int64_t day) {   // year*12 + (month-1)
    Ymd c = civil_from_days(day);
    return (int64_t)c.y * 12 + (int64_t)c.m - 1;
}

// Lower bound on a sorted numeric column using the zone maps first (touches one block only).
static uint64_t lb_row(const Table& t, const Column& c, int64_t v) {
    if (t.rows == 0 || v <= c.min) return 0;
    if (v > c.max) return t.rows;
    uint64_t lo = 0, hi = t.nblocks;
    while (lo < hi) { uint64_t mid = (lo + hi) / 2; if (c.zmax(mid) < v) lo = mid + 1; else hi = mid; }
    if (lo >= t.nblocks) return t.rows;
    uint64_t b = t.block_begin(lo), e = t.block_end(lo);
    uint64_t target = (uint64_t)(v - c.base);
    return c.visit([&](auto p) -> uint64_t {
        uint64_t l = b, h = e;
        while (l < h) { uint64_t mid = (l + h) / 2; if ((uint64_t)p[mid] < target) l = mid + 1; else h = mid; }
        return l;
    });
}

// sel[k] = offsets i in [0,n) with st[i] == c ; sel needs room for n + 64 entries.
template <class C>
static inline uint32_t select_eq(const C* st, uint32_t n, C c, uint32_t* sel) {
    uint32_t k = 0, i = 0;
#if defined(__AVX512BW__) && defined(__AVX512F__)
    if constexpr (sizeof(C) == 1) {
        const __m512i vc = _mm512_set1_epi8((char)c);
        const __m512i inc = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
        const __m512i sixteen = _mm512_set1_epi32(16);
        for (; i + 64 <= n; i += 64) {
            __mmask64 m = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)(st + i)), vc);
            __m512i base = _mm512_add_epi32(inc, _mm512_set1_epi32((int)i));
            for (int q = 0; q < 4; q++) {
                __mmask16 mq = (__mmask16)(m >> (16 * q));
                _mm512_storeu_si512((void*)(sel + k), _mm512_maskz_compress_epi32(mq, base));
                k += (uint32_t)__builtin_popcount((unsigned)mq);
                base = _mm512_add_epi32(base, sixteen);
            }
        }
    }
#endif
    for (; i < n; i++) { sel[k] = i; k += (st[i] == c); }
    return k;
}

struct Rec { int64_t month; uint32_t g; int64_t cnt, pw, fl; };  // logical sums of one work item
struct Item { uint64_t b, e; int64_t month; };

struct Acc { int64_t cnt = 0, pw = 0, fl = 0; };

int main(int argc, char** argv) {
    if (argc < 6) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <state> <day_from> <day_to>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const char* p_state = argv[3];
    int64_t lo_day, hi_day;
    if (!parse_date(argv[4], lo_day) || !parse_date(argv[5], hi_day)) {
        fprintf(stderr, "invalid date parameter\n");
        return 2;
    }
    std::string out;
    // Parameter-only emptiness (no store fact involved): state must be exactly one byte, range non-empty.
    if (strlen(p_state) != 1 || hi_day <= lo_day) finish(out);
    const uint8_t sbyte = (uint8_t)p_state[0];

    Store st = Store::open(dir);
    const Table& R = st.table("reading");
    const Table& P = st.table("pump");
    const Table& S = st.table("site");
    const Column& r_pump = R.col("r_pump");
    const Column& r_day = R.col("r_day");
    const Column& r_power = R.col("r_power");
    const Column& r_flow = R.col("r_flow");
    const Column& r_state = R.col("r_state");
    const Column& p_id = P.col("p_id");
    const Column& p_site = P.col("p_site");
    const Column& s_id = S.col("s_id");
    const Column& s_region = S.col("s_region");

    if (R.rows == 0 || P.rows == 0 || S.rows == 0) finish(out);

    // ---- state predicate: code to compare against --------------------------------------------------------------
    uint32_t scode;
    if (r_state.enc == Enc::Char1) {
        scode = sbyte;
        bool absent = r_state.counts[sbyte] == 0;
        path_line("r_state_count_zero", absent);
        if (absent) finish(out);
    } else if (r_state.enc == Enc::Dict) {
        char sb[1] = {(char)sbyte};
        int64_t c = r_state.find_code(std::string_view(sb, 1));
        path_line("r_state_count_zero", c < 0);
        if (c < 0) finish(out);
        scode = (uint32_t)c;
    } else {
        violated("r_state is neither Char1 nor Dict encoded");
    }

    // ---- day range ----------------------------------------------------------------------------------------------
    {
        bool outside = hi_day <= r_day.min || lo_day > r_day.max;
        path_line("r_day_minmax_prune", outside);
        if (outside) finish(out);
    }
#ifdef FORCE_GENERAL
    const bool day_sorted = false;
#else
    const bool day_sorted = r_day.sorted;
#endif
    path_line("r_day_sorted", day_sorted);

    std::vector<Item> items;
    uint64_t work_rows = 0;
    if (day_sorted) {
        uint64_t rlo = lb_row(R, r_day, lo_day), rhi = lb_row(R, r_day, hi_day);
        if (rlo >= rhi) finish(out);
        work_rows = rhi - rlo;
        int Tw = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, work_rows / 40000));
        uint64_t chunk = std::max<uint64_t>(16384, std::min<uint64_t>(1u << 20, work_rows / ((uint64_t)Tw * 6) + 1));
        uint64_t cur = rlo;
        while (cur < rhi) {
            int64_t d = r_day.get(cur);
            Ymd c = civil_from_days(d);
            int64_t next_first = c.m == 12 ? days_from_civil((int64_t)c.y + 1, 1, 1) : days_from_civil(c.y, c.m + 1, 1);
            uint64_t end = std::min(rhi, lb_row(R, r_day, next_first));
            if (end <= cur) violated("r_day not sorted as recorded");
            int64_t mi = (int64_t)c.y * 12 + c.m - 1;
            uint64_t len = end - cur;
            uint64_t nch = (len + chunk - 1) / chunk;
            for (uint64_t k = 0; k < nch; k++)
                items.push_back({cur + len * k / nch, cur + len * (k + 1) / nch, mi});
            cur = end;
        }
    } else {
        work_rows = R.rows;
        uint64_t chunk = 65536;
        for (uint64_t b = 0; b < R.rows; b += chunk) items.push_back({b, std::min(R.rows, b + chunk), 0});
    }
    int Tw = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, work_rows / 40000));
    Tw = (int)std::min<size_t>((size_t)Tw, items.size());
    if (Tw < 1) Tw = 1;

    // ---- regions: rank (sort order) per site row -----------------------------------------------------------------
#ifdef FORCE_GENERAL
    const bool region_dict = false;
#else
    const bool region_dict = s_region.enc == Enc::Dict;
#endif
    path_line("s_region_dict", region_dict);
    uint32_t nreg = 0;
    std::vector<std::string_view> reg_names;   // general path only
    std::vector<uint32_t> site_rank;           // general path only
    if (region_dict) {
        nreg = s_region.dict_size;
    } else {
        std::vector<std::string_view> all(S.rows);
        for (uint64_t i = 0; i < S.rows; i++) all[i] = s_region.str(i);
        reg_names = all;
        std::sort(reg_names.begin(), reg_names.end());   // string_view compare = unsigned bytewise
        reg_names.erase(std::unique(reg_names.begin(), reg_names.end()), reg_names.end());
        nreg = (uint32_t)reg_names.size();
        site_rank.resize(S.rows);
        for (uint64_t i = 0; i < S.rows; i++)
            site_rank[i] = (uint32_t)(std::lower_bound(reg_names.begin(), reg_names.end(), all[i]) - reg_names.begin());
    }
    const uint32_t NONE = nreg;   // group slot for rows without a join partner (never output)

    // site key -> rank
#ifdef FORCE_GENERAL
    const bool sid_dense = false;
#else
    const bool sid_dense = s_id.dense;
#endif
    path_line("s_id_dense", sid_dense);
    std::vector<std::pair<int64_t, uint32_t>> site_by_key;   // general: (s_id, rank) sorted
    if (!sid_dense) {
        site_by_key.resize(S.rows);
        for (uint64_t i = 0; i < S.rows; i++)
            site_by_key[i] = {s_id.get(i), region_dict ? s_region.code(i) : site_rank[i]};
        std::sort(site_by_key.begin(), site_by_key.end());
    }
    auto rank_of_site_row = [&](uint64_t row) -> uint32_t { return region_dict ? s_region.code(row) : site_rank[row]; };
    auto rank_of_site_key = [&](int64_t key) -> uint32_t {
        if (sid_dense) {
            int64_t row = key - s_id.base;
            if (row < 0 || (uint64_t)row >= S.rows) return NONE;
            return rank_of_site_row((uint64_t)row);
        }
        auto it = std::lower_bound(site_by_key.begin(), site_by_key.end(), std::make_pair(key, (uint32_t)0));
        if (it == site_by_key.end() || it->first != key) return NONE;
        return it->second;
    };

    // pump lookup: table indexed by (stored r_pump value - stored min) -> region rank
#ifdef FORCE_GENERAL
    const bool pid_dense = false;
#else
    const bool pid_dense = p_id.dense;
#endif
    path_line("p_id_dense", pid_dense);
    const uint64_t smin = (uint64_t)(r_pump.min - r_pump.base);
    const uint64_t ntab = (uint64_t)(r_pump.max - r_pump.min) + 1;
#ifdef FORCE_GENERAL
    const bool tab_ok = getenv("FORCE_BSEARCH") == nullptr && ntab <= std::max<uint64_t>(1u << 22, 16 * P.rows);
#else
    const bool tab_ok = ntab <= std::max<uint64_t>(1u << 22, 16 * P.rows);
#endif
    path_line("r_pump_range_small", tab_ok);
    std::vector<std::pair<int64_t, uint32_t>> pump_by_key;   // used if !tab_ok, or to fill the table if !pid_dense
    if (!pid_dense || !tab_ok) {
        pump_by_key.resize(P.rows);
        for (uint64_t i = 0; i < P.rows; i++) pump_by_key[i] = {p_id.get(i), rank_of_site_key(p_site.get(i))};
        std::sort(pump_by_key.begin(), pump_by_key.end());
    }
    auto rank_of_pump_key = [&](int64_t key) -> uint32_t {
        if (pid_dense) {
            int64_t row = key - p_id.base;
            if (row < 0 || (uint64_t)row >= P.rows) return NONE;
            return rank_of_site_key(p_site.get((uint64_t)row));
        }
        auto it = std::lower_bound(pump_by_key.begin(), pump_by_key.end(), std::make_pair(key, (uint32_t)0));
        if (it == pump_by_key.end() || it->first != key) return NONE;
        return it->second;
    };
    const bool tab16 = nreg + 1 <= 65536;
    std::vector<uint16_t> tab_16;
    std::vector<uint32_t> tab_32;
    if (tab_ok) { if (tab16) tab_16.resize(ntab); else tab_32.resize(ntab); }
    const uint64_t TAB_CHUNK = 16384;
    const uint64_t n_tab_chunks = tab_ok ? (ntab + TAB_CHUNK - 1) / TAB_CHUNK : 0;

    // general month computation (unsorted path): lookup table over the clamped day range when it is small
    const int64_t dlo = std::max(lo_day, r_day.min), dhi = std::min(hi_day - 1, r_day.max);   // inclusive
    std::vector<int32_t> month_lut;
    if (!day_sorted && dhi - dlo < (1 << 22)) {
        month_lut.resize((size_t)(dhi - dlo + 1));
        for (int64_t d = dlo; d <= dhi; d++) month_lut[(size_t)(d - dlo)] = (int32_t)month_index(d);
    }

    // ---- parallel execution -------------------------------------------------------------------------------------
    std::atomic<uint64_t> next_tab{0}, next_item{0};
    std::atomic<uint64_t> tab_done{0};   // number of finished table chunks (no thread barrier)
    std::vector<std::vector<Rec>> recs(Tw);

    auto worker = [&](int tid) {
        // phase 1: fill the pump -> region table
        if (tab_ok) {
            uint64_t c;
            while ((c = next_tab.fetch_add(1, std::memory_order_relaxed)) < n_tab_chunks) {
                uint64_t b = c * TAB_CHUNK, e = std::min(ntab, b + TAB_CHUNK);
                for (uint64_t s = b; s < e; s++) {
                    uint32_t r = rank_of_pump_key(r_pump.min + (int64_t)s);
                    if (tab16) tab_16[s] = (uint16_t)r; else tab_32[s] = r;
                }
                tab_done.fetch_add(1, std::memory_order_acq_rel);
            }
        }
        // thread-local state
        std::vector<int64_t> cnt(nreg + 1, 0), pw(nreg + 1, 0), fl(nreg + 1, 0);
        std::vector<uint32_t> touched;
        touched.reserve(nreg + 1);
        std::vector<uint32_t> sel(BATCH + 64), g(BATCH + 64);
        std::vector<int32_t> mo(BATCH + 64);
        std::unordered_map<uint64_t, Acc> hm;   // general path: key = (month - mbase) * (nreg+1) + g
        std::vector<Rec>& myrecs = recs[tid];
        const int64_t mbase = month_index(dlo);
        for (int spin = 0; tab_done.load(std::memory_order_acquire) < n_tab_chunks; spin++) {
            if (spin < 256) _mm_pause(); else std::this_thread::yield();
        }

        auto do_regions = [&](uint64_t bb, uint32_t k) {
            if (tab_ok) {
                r_pump.visit([&](auto p) {
                    if (tab16) { const uint16_t* t = tab_16.data(); for (uint32_t j = 0; j < k; j++) g[j] = t[(uint64_t)p[bb + sel[j]] - smin]; }
                    else { const uint32_t* t = tab_32.data(); for (uint32_t j = 0; j < k; j++) g[j] = t[(uint64_t)p[bb + sel[j]] - smin]; }
                });
            } else {
                for (uint32_t j = 0; j < k; j++) g[j] = rank_of_pump_key(r_pump.get(bb + sel[j]));
            }
        };
        auto select = [&](uint64_t bb, uint32_t n) -> uint32_t {
            if (r_state.enc == Enc::Char1 || r_state.width == 1)
                return select_eq<uint8_t>((const uint8_t*)r_state.data + bb, n, (uint8_t)scode, sel.data());
            return select_eq<uint16_t>((const uint16_t*)r_state.data + bb, n, (uint16_t)scode, sel.data());
        };

        uint64_t it;
        while ((it = next_item.fetch_add(1, std::memory_order_relaxed)) < items.size()) {
            const Item I = items[it];
            if (day_sorted) {
                for (uint64_t bb = I.b; bb < I.e; bb += BATCH) {
                    uint32_t n = (uint32_t)std::min<uint64_t>(BATCH, I.e - bb);
                    uint32_t k = select(bb, n);
                    if (!k) continue;
                    do_regions(bb, k);
                    for (uint32_t j = 0; j < k; j++) { uint32_t gg = g[j]; if (cnt[gg]++ == 0) touched.push_back(gg); }
                    r_power.visit([&](auto p) { for (uint32_t j = 0; j < k; j++) pw[g[j]] += (int64_t)p[bb + sel[j]]; });
                    r_flow.visit([&](auto p) { for (uint32_t j = 0; j < k; j++) fl[g[j]] += (int64_t)p[bb + sel[j]]; });
                }
                for (uint32_t gg : touched) {
                    if (gg != NONE)
                        myrecs.push_back({I.month, gg, cnt[gg], pw[gg] + r_power.base * cnt[gg], fl[gg] + r_flow.base * cnt[gg]});
                    cnt[gg] = pw[gg] = fl[gg] = 0;
                }
                touched.clear();
            } else {
                const int64_t dlo_s = dlo - r_day.base, dhi_s = dhi - r_day.base;   // stored domain, inclusive
                for (uint64_t bb = I.b; bb < I.e; bb += BATCH) {
                    uint32_t n = (uint32_t)std::min<uint64_t>(BATCH, I.e - bb);
                    uint32_t k = select(bb, n);
                    if (!k) continue;
                    // day filter + month
                    uint32_t m = 0;
                    r_day.visit([&](auto p) {
                        for (uint32_t j = 0; j < k; j++) {
                            int64_t ds = (int64_t)p[bb + sel[j]];
                            bool keep = ds >= dlo_s && ds <= dhi_s;
                            sel[m] = sel[j];
                            if (keep) {
                                int64_t d = ds + r_day.base;
                                mo[m] = month_lut.empty() ? (int32_t)(month_index(d) - mbase) : (int32_t)(month_lut[(size_t)(d - dlo)] - mbase);
                            }
                            m += keep;
                        }
                    });
                    k = m;
                    if (!k) continue;
                    do_regions(bb, k);
                    r_power.visit([&](auto pp) { r_flow.visit([&](auto pf) {
                        for (uint32_t j = 0; j < k; j++) {
                            Acc& a = hm[(uint64_t)mo[j] * (nreg + 1) + g[j]];
                            a.cnt++;
                            a.pw += (int64_t)pp[bb + sel[j]];
                            a.fl += (int64_t)pf[bb + sel[j]];
                        }
                    }); });
                }
                for (auto& kv : hm) {
                    uint32_t gg = (uint32_t)(kv.first % (nreg + 1));
                    int64_t mi = (int64_t)(kv.first / (nreg + 1)) + mbase;
                    const Acc& a = kv.second;
                    if (gg != NONE) myrecs.push_back({mi, gg, a.cnt, a.pw + r_power.base * a.cnt, a.fl + r_flow.base * a.cnt});
                }
                hm.clear();
            }
        }
    };
    {
        std::vector<std::thread> th;
        th.reserve(Tw);
        for (int t = 1; t < Tw; t++) th.emplace_back(worker, t);
        worker(0);
        for (auto& x : th) x.join();
    }

    // ---- merge and output ---------------------------------------------------------------------------------------
    std::vector<Rec> all;
    for (auto& v : recs) all.insert(all.end(), v.begin(), v.end());
    std::sort(all.begin(), all.end(), [](const Rec& a, const Rec& b) { return a.g != b.g ? a.g < b.g : a.month < b.month; });
    out.reserve(all.size() * 64);
    char buf[128];
    for (size_t i = 0; i < all.size();) {
        size_t j = i;
        int64_t cnt = 0;
        __int128 pw = 0, fl = 0;
        while (j < all.size() && all[j].g == all[i].g && all[j].month == all[i].month) {
            cnt += all[j].cnt; pw += all[j].pw; fl += all[j].fl; j++;
        }
        std::string_view name = region_dict ? s_region.dict_entry(all[i].g) : reg_names[all[i].g];
        out.append(name.data(), name.size());
        out.push_back('|');
        int64_t y = floordiv(all[i].month, 12), m = all[i].month - y * 12 + 1;
        char* e = format_int(y, buf); *e++ = '|';
        e = format_int(m, e); *e++ = '|';
        e = format_int(cnt, e); *e++ = '|';
        // sum(r_power): int128
        {
            unsigned __int128 u = pw < 0 ? (unsigned __int128)(-pw) : (unsigned __int128)pw;
            if (pw < 0) *e++ = '-';
            char tmp[48]; int n = 0;
            do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
            while (n) *e++ = tmp[--n];
        }
        *e++ = '|';
        // avg(r_flow): DuckDB decimal average = (long double)sum / ((long double)count * 100)
        double avg = (double)((long double)fl / ((long double)cnt * 100.0L));
        auto r = std::to_chars(e, buf + sizeof(buf) - 2, avg);
        e = r.ptr;
        *e++ = '\n';
        out.append(buf, (size_t)(e - buf));
        i = j;
    }
    finish(out);
}
