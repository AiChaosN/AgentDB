// U4: per pump of one site and per day in [$2,$3): count, avg(r_flow), max(r_pressure), sum(r_power).
// Usage: ./query <store_dir> <num_threads> <site_id> <day_from> <day_to_excl>
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cinttypes>

using namespace agentdb;

[[noreturn]] static void die(int code, const char* msg) {
    fprintf(stderr, "%s\n", msg);
    fflush(stderr);
    _exit(code);
}

// ---------------------------------------------------------------- parameter parsing (DuckDB CAST semantics)
static std::string_view trim(std::string_view s) {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t' || s.front() == '\n' || s.front() == '\r')) s.remove_prefix(1);
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\n' || s.back() == '\r')) s.remove_suffix(1);
    return s;
}
static bool parse_i64(std::string_view s, int64_t& out) {
    s = trim(s);
    if (!s.empty() && s.front() == '+') s.remove_prefix(1);
    if (s.empty()) return false;
    auto r = std::from_chars(s.data(), s.data() + s.size(), out);
    return r.ec == std::errc() && r.ptr == s.data() + s.size();
}
static bool parse_date(std::string_view s, int64_t& out) {
    s = trim(s);
    // Y+-M{1,2}-D{1,2}
    size_t p1 = s.find('-'), p2 = p1 == std::string_view::npos ? p1 : s.find('-', p1 + 1);
    if (p1 == std::string_view::npos || p2 == std::string_view::npos || p1 == 0) return false;
    int64_t y, m, d;
    auto num = [](std::string_view t, int64_t& v) {
        if (t.empty() || t.size() > 9) return false;
        auto r = std::from_chars(t.data(), t.data() + t.size(), v);
        return r.ec == std::errc() && r.ptr == t.data() + t.size() && v >= 0;
    };
    if (!num(s.substr(0, p1), y) || !num(s.substr(p1 + 1, p2 - p1 - 1), m) || !num(s.substr(p2 + 1), d)) return false;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int dm = mdays[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > dm) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

// ---------------------------------------------------------------- output helpers
static char* fmt_i128(__int128 v, char* o) {
    unsigned __int128 u = v < 0 ? (unsigned __int128)0 - (unsigned __int128)v : (unsigned __int128)v;
    if (v < 0) *o++ = '-';
    char tmp[48];
    int n = 0;
    do { tmp[n++] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}

struct Group {
    int64_t day;
    uint32_t lp;      // rank of the pump id among the site's pumps (ascending p_id)
    int64_t cnt;
    __int128 sflow;   // cents
    int64_t maxp;     // cents
    __int128 spow;
};

int main(int argc, char** argv) {
    if (argc != 6) die(2, "usage: ./query <store_dir> <num_threads> <site_id> <day_from> <day_to_excl>");
    int nthreads = atoi(argv[2]);
    if (nthreads < 1) nthreads = 1;
    int64_t site, d_from, d_to;
    if (!parse_i64(argv[3], site)) die(2, "Conversion Error: $1 is not a BIGINT");
    if (!parse_date(argv[4], d_from)) die(2, "Conversion Error: $2 is not a DATE");
    if (!parse_date(argv[5], d_to)) die(2, "Conversion Error: $3 is not a DATE");

    Store st = Store::open(argv[1]);
    const Table& P = st.table("pump");
    const Table& R = st.table("reading");
    const Column& p_id = P.col("p_id");
    const Column& p_site = P.col("p_site");
    const Column& r_pump = R.col("r_pump");
    const Column& r_day = R.col("r_day");
    const Column& r_flow = R.col("r_flow");
    const Column& r_pres = R.col("r_pressure");
    const Column& r_pow = R.col("r_power");

    // ---- facts (read from this store) ----
    const bool fact_day_sorted = r_day.sorted;                 // reading sort key starts with r_day
    const bool fact_pid_dense = p_id.dense && p_id.enc == Enc::Seq;
    fprintf(stderr, "PATH r_day_sorted=%s\n", fact_day_sorted ? "fast" : "general");
    fprintf(stderr, "PATH p_id_dense=%s\n", fact_pid_dense ? "fast" : "general");

    std::string out;
    auto finish = [&]() {
        if (!out.empty()) fwrite(out.data(), 1, out.size(), stdout);
        fflush(stdout);
        fflush(stderr);
        _exit(0);
    };

    // ---- 1. pumps of the site (pump rows, sorted by p_id) ----
    std::vector<std::pair<int64_t, uint64_t>> sel;  // (p_id, pump row)
    if (P.rows > 0 && site >= p_site.min && site <= p_site.max) {
        uint64_t target = (uint64_t)(site - p_site.base);
        p_site.visit([&](auto p) {
            for (uint64_t i = 0; i < P.rows; i++)
                if ((uint64_t)p[i] == target) sel.emplace_back(p_id.get(i), i);
        });
    }
    if (sel.empty() || d_to <= d_from || R.rows == 0) finish();
    std::sort(sel.begin(), sel.end());
    const uint32_t K = (uint32_t)sel.size();

    // ---- 2. reading row range ----
    uint64_t rlo = 0, rhi = R.rows;
    if (fact_day_sorted) {
        rlo = r_day.lower_bound_row(d_from);
        rhi = r_day.lower_bound_row(d_to);
        if (rhi <= rlo) finish();
    } else {
        if (d_from > r_day.max || d_to <= r_day.min) finish();
    }

    // ---- 3. pump membership: stored r_pump value -> lp ----
    // fast: p_id dense -> pump row = r_pump + (r_pump.base - p_id.base); bitmap over pump rows + lp per row.
    std::vector<uint64_t> bitmap;
    std::unique_ptr<uint32_t[]> lp_of_row;
    int64_t row_off = 0;
    // general: open-addressing hash on the stored r_pump value
    std::vector<uint64_t> hkeys;
    std::vector<uint32_t> hvals;
    uint64_t hmask = 0;
    uint64_t sel_lo = UINT64_MAX, sel_hi = 0;  // stored-domain bounds of selected pumps (general)
    if (fact_pid_dense) {
        if (r_pump.min < p_id.min || r_pump.max > p_id.max)
            die(3, "ASSUMPTION VIOLATED: r_pump values outside [p_id.min, p_id.max] (foreign key)");
        row_off = r_pump.base - p_id.base;
        bitmap.assign((P.rows + 63) / 64, 0);
        lp_of_row.reset(new uint32_t[P.rows]);
        for (uint32_t k = 0; k < K; k++) {
            uint64_t row = sel[k].second;
            bitmap[row >> 6] |= 1ull << (row & 63);
            lp_of_row[row] = k;
        }
    } else {
        uint64_t cap = 16;
        while (cap < 4ull * K) cap <<= 1;
        hmask = cap - 1;
        hkeys.assign(cap, UINT64_MAX);
        hvals.assign(cap, 0);
        for (uint32_t k = 0; k < K; k++) {
            int64_t pid = sel[k].first;
            if (pid < r_pump.min || pid > r_pump.max) continue;  // no reading references it
            uint64_t key = (uint64_t)(pid - r_pump.base);
            sel_lo = std::min(sel_lo, key);
            sel_hi = std::max(sel_hi, key);
            uint64_t h = (key * 0x9E3779B97F4A7C15ull) >> 20 & hmask;
            while (hkeys[h] != UINT64_MAX) h = (h + 1) & hmask;
            hkeys[h] = key;
            hvals[h] = k;
        }
        if (sel_lo == UINT64_MAX) finish();
    }

    // ---- 4. scan ----
    const uint64_t N = rhi - rlo;
    const uint64_t CH = 65536;
    const uint64_t nchunks = (N + CH - 1) / CH;
    int T = (int)std::min<uint64_t>((uint64_t)nthreads, std::max<uint64_t>(1, N / (2 * CH)));
    std::vector<std::vector<Group>> res(T);
    const int64_t day_lo_s = d_from - r_day.base, day_hi_s = d_to - r_day.base;  // stored-domain day bounds

    auto worker = [&](int tid, auto pump, auto dayp, auto flow, auto pres, auto pw, auto&& chunk_src) {
        std::vector<Group>& G = res[tid];
        std::vector<int64_t> last(K, INT64_MIN);
        std::vector<uint32_t> gi(K, 0);
        auto hit = [&](uint64_t i, uint32_t lp) {
            int64_t day = r_day.base + (int64_t)dayp[i];
            int64_t f = r_flow.base + (int64_t)flow[i];
            int64_t pr = r_pres.base + (int64_t)pres[i];
            int64_t w = r_pow.base + (int64_t)pw[i];
            if (last[lp] == day) {
                Group& g = G[gi[lp]];
                g.cnt++;
                g.sflow += f;
                if (pr > g.maxp) g.maxp = pr;
                g.spow += w;
            } else {
                last[lp] = day;
                gi[lp] = (uint32_t)G.size();
                G.push_back(Group{day, lp, 1, f, pr, w});
            }
        };
        uint64_t c;
        while (chunk_src(c)) {
            uint64_t b = rlo + c * CH, e = std::min(rhi, b + CH);
            if (fact_pid_dense) {
                const uint64_t* bm = bitmap.data();
                const int64_t off = row_off;
                if (fact_day_sorted) {
                    for (uint64_t i = b; i < e; i++) {
                        uint64_t row = (uint64_t)((int64_t)pump[i] + off);
                        if (__builtin_expect((bm[row >> 6] >> (row & 63)) & 1, 0)) hit(i, lp_of_row[row]);
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) {
                        uint64_t row = (uint64_t)((int64_t)pump[i] + off);
                        if (__builtin_expect((bm[row >> 6] >> (row & 63)) & 1, 0)) {
                            int64_t ds = (int64_t)dayp[i];
                            if (ds >= day_lo_s && ds < day_hi_s) hit(i, lp_of_row[row]);
                        }
                    }
                }
            } else {
                for (uint64_t i = b; i < e; i++) {
                    uint64_t key = (uint64_t)pump[i];
                    if (key < sel_lo || key > sel_hi) continue;
                    uint64_t h = (key * 0x9E3779B97F4A7C15ull) >> 20 & hmask;
                    while (hkeys[h] != UINT64_MAX && hkeys[h] != key) h = (h + 1) & hmask;
                    if (hkeys[h] != key) continue;
                    if (!fact_day_sorted) {
                        int64_t ds = (int64_t)dayp[i];
                        if (ds < day_lo_s || ds >= day_hi_s) continue;
                    }
                    hit(i, hvals[h]);
                }
            }
        }
    };

    std::atomic<uint64_t> next{0};
    auto run = [&](int tid) {
        auto src = [&](uint64_t& c) { c = next.fetch_add(1, std::memory_order_relaxed); return c < nchunks; };
        r_pump.visit([&](auto pump) {
            r_day.visit([&](auto dayp) {
                r_flow.visit([&](auto flow) {
                    r_pres.visit([&](auto pres) {
                        r_pow.visit([&](auto pw) { worker(tid, pump, dayp, flow, pres, pw, src); });
                    });
                });
            });
        });
    };
    {
        std::vector<std::thread> th;
        for (int t = 1; t < T; t++) th.emplace_back(run, t);
        run(0);
        for (auto& x : th) x.join();
    }

    // ---- 5. merge, order by (p_id, day), format ----
    std::vector<Group> all;
    if (T == 1) all.swap(res[0]);
    else {
        size_t tot = 0;
        for (auto& v : res) tot += v.size();
        all.reserve(tot);
        for (auto& v : res) all.insert(all.end(), v.begin(), v.end());
    }
    std::sort(all.begin(), all.end(), [](const Group& a, const Group& b) {
        return a.lp != b.lp ? a.lp < b.lp : a.day < b.day;
    });
    out.reserve(all.size() * 80 + 64);
    char buf[256];
    for (size_t i = 0; i < all.size();) {
        Group g = all[i];
        size_t j = i + 1;
        for (; j < all.size() && all[j].lp == g.lp && all[j].day == g.day; j++) {
            g.cnt += all[j].cnt;
            g.sflow += all[j].sflow;
            if (all[j].maxp > g.maxp) g.maxp = all[j].maxp;
            g.spow += all[j].spow;
        }
        i = j;
        char* o = buf;
        o = format_int(sel[g.lp].first, o);
        *o++ = '|';
        o = format_date(g.day, o);
        *o++ = '|';
        o = format_int(g.cnt, o);
        *o++ = '|';
        // DuckDB AVG(DECIMAL(p,2)) on int64 storage: long double sum / (count * 100)
        double avg = (double)((long double)g.sflow / ((long double)g.cnt * 100.0L));
        o = std::to_chars(o, buf + sizeof(buf), avg).ptr;
        *o++ = '|';
        o = format_decimal(g.maxp, o);
        *o++ = '|';
        o = fmt_i128(g.spow, o);
        *o++ = '\n';
        out.append(buf, (size_t)(o - buf));
    }
    finish();
}
