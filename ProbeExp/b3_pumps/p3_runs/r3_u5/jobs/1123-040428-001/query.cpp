// U5: readings whose note contains $1, since day $2, grouped by firmware major version
//     (split_part(p_fw,'.',1)): count(*), count(DISTINCT r_pump), avg(r_pressure).
// Usage: ./query <store_dir> <num_threads> <text> <since YYYY-MM-DD>
#include "store.h"

#include <atomic>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace agentdb;

static const uint32_t CH = 8192;  // rows per work chunk (divides 65536)

static void path(const char* fact, bool fast) { fprintf(stderr, "PATH %s=%s\n", fact, fast ? "fast" : "general"); }
[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}

// "YYYY-MM-DD" (also accepts an optional sign and 1..2-digit month/day); returns false on bad syntax.
static bool parse_date(const char* s, int64_t& out) {
    bool neg = false;
    if (*s == '-' || *s == '+') { neg = *s == '-'; s++; }
    auto num = [&](int64_t& v) { if (*s < '0' || *s > '9') return false; v = 0;
                                 while (*s >= '0' && *s <= '9') v = v * 10 + (*s++ - '0'); return true; };
    int64_t y, m, d;
    if (!num(y) || *s++ != '-' || !num(m) || *s++ != '-' || !num(d)) return false;
    while (*s == ' ') s++;
    if (*s) return false;
    if (m < 1 || m > 12 || d < 1 || d > 31) return false;
    out = days_from_civil(neg ? -y : y, (unsigned)m, (unsigned)d);
    return true;
}

struct Agg {               // per thread, per group (index ngroups = rows whose r_pump has no pump: FK violation)
    std::vector<uint64_t> cnt, psum, pumps;
};

// ---- aggregation of the selected rows of one chunk -------------------------------------------------------------
// k = stored r_pump - koff indexes GG (group per pump key) and seen (pump already counted).
template <bool SEL, class PP, class QP>
static inline void agg_rows(PP pump, QP press, uint64_t b, uint64_t e, const uint32_t* sel, size_t n,
                            uint64_t koff, const uint32_t* GG, std::atomic<uint8_t>* seen,
                            uint64_t* cnt, uint64_t* psum, uint64_t* pumps) {
    size_t m = SEL ? n : (size_t)(e - b);
    for (size_t j = 0; j < m; j++) {
        uint64_t r = SEL ? b + sel[j] : b + j;
        uint64_t k = (uint64_t)pump[r] - koff;
        uint32_t g = GG[k];
        cnt[g]++;
        psum[g] += (uint64_t)press[r];
        if (!seen[k].load(std::memory_order_relaxed)) {
            if (!seen[k].exchange(1, std::memory_order_relaxed)) pumps[g]++;
        }
    }
}

int main(int argc, char** argv) {
    if (argc != 5) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <text> <since YYYY-MM-DD>\n", argv[0]);
        return 2;
    }
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const std::string needle = argv[3];
    int64_t since;
    if (!parse_date(argv[4], since)) { fprintf(stderr, "bad date: %s\n", argv[4]); return 2; }

    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_pressure = R.col("r_pressure"),
                 &r_note = R.col("r_note");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---------------- decisions on store facts (reported once) ----------------
    const bool day_sorted = r_day.sorted;
    const bool note_dict = r_note.enc == Enc::Dict;
    const bool fw_dict = p_fw.enc == Enc::Dict;
    const bool pid_dense = p_id.dense && p_id.enc == Enc::Seq;
    const uint64_t RANGE_LIMIT = 1ull << 27;
    uint64_t krange = R.rows ? (uint64_t)(r_pump.max - r_pump.min) + 1 : 0;
    const bool direct = R.rows == 0 || (krange <= std::max<uint64_t>(1ull << 22, 16 * P.rows) && krange <= RANGE_LIMIT);
#ifdef FORCE_GENERAL   // test-only build: exercise the general paths on a store where the facts hold
    const int FG = FORCE_GENERAL;
    const bool day_sorted_ = false, note_dict_ = false, fw_dict_ = false, pid_dense_ = false, direct_ = FG == 2;
#define day_sorted day_sorted_
#define note_dict note_dict_
#define fw_dict fw_dict_
#define pid_dense pid_dense_
#define direct direct_
#endif
    path("r_day_sorted", day_sorted);
    path("r_note_dict", note_dict);
    path("p_fw_dict", fw_dict);
    path("p_id_dense", pid_dense);
    path("r_pump_range_direct", direct);

    if (R.rows == 0 || P.rows == 0) { fflush(stdout); return 0; }

    // ---------------- note predicate ----------------
    std::vector<uint8_t> note_ok;
    bool all_ok = needle.empty(), none_ok = false;
    if (note_dict) {
        note_ok.assign(r_note.dict_size, 0);
        size_t nok = 0;
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            note_ok[c] = r_note.dict_entry(c).find(needle) != std::string_view::npos;
            nok += note_ok[c];
        }
        // codes with zero rows do not matter
        all_ok = true; none_ok = true;
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            if (r_note.counts[c] == 0) continue;
            if (note_ok[c]) none_ok = false; else all_ok = false;
        }
        (void)nok;
    } else if (!all_ok && needle.size() > r_note.max_len) {
        none_ok = true;
    }
    if (none_ok) { fflush(stdout); return 0; }

    // ---------------- groups: split_part(p_fw, '.', 1) ----------------
    auto major_of = [](std::string_view s) { size_t d = s.find('.'); return d == std::string_view::npos ? s : s.substr(0, d); };
    std::vector<std::string_view> gname;          // group id -> fw_major (sorted, memcmp order)
    std::vector<uint32_t> grp_of_prow(P.rows);    // pump row -> group id
    if (fw_dict) {
        std::vector<std::pair<std::string_view, uint32_t>> v(p_fw.dict_size);
        for (uint32_t c = 0; c < p_fw.dict_size; c++) v[c] = {major_of(p_fw.dict_entry(c)), c};
        std::sort(v.begin(), v.end());
        std::vector<uint32_t> code2g(p_fw.dict_size);
        for (auto& [s, c] : v) {
            if (gname.empty() || gname.back() != s) gname.push_back(s);
            code2g[c] = (uint32_t)gname.size() - 1;
        }
        p_fw.visit_codes([&](auto codes) { for (uint64_t j = 0; j < P.rows; j++) grp_of_prow[j] = code2g[codes[j]]; });
    } else {
        std::unordered_map<std::string_view, uint32_t> m;
        std::vector<uint32_t> tmp(P.rows);
        for (uint64_t j = 0; j < P.rows; j++) {
            auto it = m.emplace(major_of(p_fw.str(j)), (uint32_t)m.size()).first;
            tmp[j] = it->second;
        }
        std::vector<std::pair<std::string_view, uint32_t>> v(m.begin(), m.end());
        std::sort(v.begin(), v.end());
        std::vector<uint32_t> remap(v.size());
        for (size_t i = 0; i < v.size(); i++) { gname.push_back(v[i].first); remap[v[i].second] = (uint32_t)i; }
        for (uint64_t j = 0; j < P.rows; j++) grp_of_prow[j] = remap[tmp[j]];
    }
    const uint32_t NG = (uint32_t)gname.size();
    const uint32_t TRASH = NG;  // r_pump value without a pump row (would violate the FK contract)

    // ---------------- pump key -> group, seen flags ----------------
    // direct: key k = r_pump value - r_pump.min in [0, krange)
    // general (huge key range): hash map r_pump value -> pump row, k = pump row (TRASH key = P.rows)
    std::vector<uint32_t> GG;
    std::unordered_map<int64_t, uint32_t> id2row;
    uint64_t nkeys;
    if (direct) {
        nkeys = krange;
        GG.assign(krange, TRASH);
        if (pid_dense) {
            // pump row of id = id - p_id.base
            for (uint64_t k = 0; k < krange; k++) {
                int64_t row = r_pump.min + (int64_t)k - p_id.base;
                if (row >= 0 && (uint64_t)row < P.rows) GG[k] = grp_of_prow[row];
            }
        } else {
            p_id.visit([&](auto ids) {
                for (uint64_t j = 0; j < P.rows; j++) {
                    int64_t id = p_id.base + (int64_t)ids[j];
                    if (id >= r_pump.min && id <= r_pump.max) GG[(uint64_t)(id - r_pump.min)] = grp_of_prow[j];
                }
            });
        }
    } else {
        nkeys = P.rows + 1;
        GG.assign(nkeys, TRASH);
        id2row.reserve(P.rows * 2);
        for (uint64_t j = 0; j < P.rows; j++) { id2row.emplace(p_id.get(j), (uint32_t)j); GG[j] = grp_of_prow[j]; }
    }
    std::unique_ptr<std::atomic<uint8_t>[]> seen(new std::atomic<uint8_t>[nkeys]);
    std::memset((void*)seen.get(), 0, nkeys);

    // ---------------- row range ----------------
    uint64_t lo = 0, hi = R.rows;
    if (day_sorted) lo = r_day.lower_bound_row(since);
    if (lo >= hi) { fflush(stdout); return 0; }
    const uint64_t nchunks = (hi - lo + CH - 1) / CH;
    const int TT = (int)std::min<uint64_t>((uint64_t)T, nchunks);
    std::vector<Agg> aggs(TT);

    const uint64_t koff = (uint64_t)(r_pump.min - r_pump.base);   // stored-domain offset (direct path)
    std::atomic<uint64_t> next{0};

    auto worker = [&](int tid) {
        Agg& A = aggs[tid];
        A.cnt.assign(NG + 1, 0); A.psum.assign(NG + 1, 0); A.pumps.assign(NG + 1, 0);
        uint64_t* cnt = A.cnt.data(); uint64_t* psum = A.psum.data(); uint64_t* pumps = A.pumps.data();
        std::vector<uint32_t> selv(CH);
        uint32_t* sel = selv.data();
        uint64_t ci;
        while ((ci = next.fetch_add(1, std::memory_order_relaxed)) < nchunks) {
            uint64_t b = lo + ci * CH, e = std::min(hi, b + CH);
            // stage 1: day predicate (only when r_day is not sorted)
            bool use_sel = false;
            size_t n = (size_t)(e - b);
            if (!day_sorted) {
                int64_t zmn = INT64_MAX, zmx = INT64_MIN;
                for (uint64_t blk = b / R.block_rows; blk <= (e - 1) / R.block_rows; blk++) {
                    zmn = std::min(zmn, r_day.zmin(blk)); zmx = std::max(zmx, r_day.zmax(blk));
                }
                if (zmx < since) continue;
                if (zmn < since) {
                    use_sel = true;
                    n = r_day.visit([&](auto day) {
                        size_t c = 0;
                        for (uint64_t i = b; i < e; i++) { sel[c] = (uint32_t)(i - b); c += (r_day.base + (int64_t)day[i]) >= since; }
                        return c;
                    });
                }
            }
            // stage 2: note predicate
            if (!all_ok) {
                if (note_dict) {
                    const uint8_t* ok = note_ok.data();
                    n = r_note.visit_codes([&](auto note) {
                        size_t c = 0;
                        if (use_sel) { for (size_t j = 0; j < n; j++) { uint32_t s = sel[j]; sel[c] = s; c += ok[note[b + s]]; } }
                        else { for (uint64_t i = b; i < e; i++) { sel[c] = (uint32_t)(i - b); c += ok[note[i]]; } }
                        return c;
                    });
                } else {
                    size_t c = 0;
                    for (size_t j = 0; j < n; j++) {
                        uint32_t s = use_sel ? sel[j] : (uint32_t)j;
                        std::string_view v = r_note.str(b + s);
                        sel[c] = s;
                        c += v.find(needle) != std::string_view::npos;
                    }
                    n = c;
                }
                use_sel = true;
            }
            if (use_sel && n == 0) continue;
            // stage 3: aggregate
            if (direct) {
                r_pump.visit([&](auto pump) { r_pressure.visit([&](auto press) {
                    if (use_sel) agg_rows<true>(pump, press, b, e, sel, n, koff, GG.data(), seen.get(), cnt, psum, pumps);
                    else agg_rows<false>(pump, press, b, e, sel, n, koff, GG.data(), seen.get(), cnt, psum, pumps);
                }); });
            } else {
                for (size_t j = 0; j < n; j++) {
                    uint64_t r = use_sel ? b + sel[j] : b + j;
                    auto it = id2row.find(r_pump.get(r));
                    uint64_t k = it == id2row.end() ? P.rows : it->second;
                    uint32_t g = GG[k];
                    cnt[g]++;
                    psum[g] += (uint64_t)(r_pressure.get(r) - r_pressure.base);
                    if (!seen[k].load(std::memory_order_relaxed) && !seen[k].exchange(1, std::memory_order_relaxed)) pumps[g]++;
                }
            }
        }
    };
    {
        std::vector<std::thread> th;
        th.reserve(TT);
        for (int t = 1; t < TT; t++) th.emplace_back(worker, t);
        worker(0);
        for (auto& x : th) x.join();
    }

    // ---------------- merge, order, print ----------------
    struct Row { uint32_t g; uint64_t n, pumps; __int128 sum; };
    std::vector<Row> out;
    uint64_t trash = 0;
    for (auto& A : aggs) trash += A.cnt[TRASH];
    if (trash) violated("r_pump value with no matching p_id (foreign key contract)");
    for (uint32_t g = 0; g < NG; g++) {
        Row x{g, 0, 0, 0};
        unsigned __int128 ps = 0;
        for (auto& A : aggs) { x.n += A.cnt[g]; x.pumps += A.pumps[g]; ps += A.psum[g]; }
        if (!x.n) continue;
        x.sum = (__int128)ps + (__int128)r_pressure.base * (__int128)x.n;
        out.push_back(x);
    }
    std::sort(out.begin(), out.end(), [&](const Row& a, const Row& b) {
        if (a.n != b.n) return a.n > b.n;
        return gname[a.g] < gname[b.g];
    });
    std::string buf;
    buf.reserve(out.size() * 64);
    char tmp[64];
    for (auto& x : out) {
        buf.append(gname[x.g].data(), gname[x.g].size());
        buf.push_back('|');
        buf.append(tmp, format_int((int64_t)x.n, tmp));
        buf.push_back('|');
        buf.append(tmp, format_int((int64_t)x.pumps, tmp));
        buf.push_back('|');
        double avg = (double)x.sum / ((double)x.n * 100.0);   // DuckDB: AVG(DECIMAL(p,2)) = sum / (count * 10^2)
        auto res = std::to_chars(tmp, tmp + sizeof tmp, avg);
        buf.append(tmp, res.ptr);
        buf.push_back('\n');
    }
    fwrite(buf.data(), 1, buf.size(), stdout);
    fflush(stdout);
    fflush(stderr);
    _exit(0);
}
