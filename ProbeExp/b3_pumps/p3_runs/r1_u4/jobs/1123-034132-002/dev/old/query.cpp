// U4: per pump of site $1 and day in [$2,$3): count, avg(r_flow), max(r_pressure), sum(r_power)
// ORDER BY p_id, r_day.
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cerrno>

using namespace agentdb;

namespace {

struct Tup {            // one (partial) group
    uint32_t pidx;      // local pump index (ordered by p_id)
    int32_t day_unused; // padding
    int64_t day;
    int64_t cnt, flow, pmax, power;   // stored-domain sums / max (base added at output)
};

// Parse a date "YYYY-MM-DD" strictly; returns false on malformed text.
bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9}) if (s[i] < '0' || s[i] > '9') return false;
    out = date(s);
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: %s <store_dir> <num_threads> <site> <day_from> <day_to>\n", argv[0]); return 2; }
    const std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));

    // ---- parameters ----
    errno = 0;
    char* endp = nullptr;
    long long site_ll = strtoll(argv[3], &endp, 10);
    bool site_ok = (errno == 0 && endp != argv[3] && *endp == 0);
    int64_t d_lo, d_hi;
    if (!parse_date(argv[4], d_lo) || !parse_date(argv[5], d_hi)) {
        fprintf(stderr, "bad date parameter\n"); return 2;
    }
    if (!site_ok) { fprintf(stderr, "bad site parameter\n"); return 2; }
    const int64_t site = (int64_t)site_ll;

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_flow = R.col("r_flow"),
                 &r_pres = R.col("r_pressure"), &r_power = R.col("r_power");
    const Column &p_id = P.col("p_id"), &p_site = P.col("p_site");

    // ---- facts ----
    const bool day_sorted = r_day.sorted && !R.sort_key.empty() && R.sort_key[0] == "r_day";
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");

    // ---- pumps of the site (p_id values, sorted) ----
    std::vector<int64_t> pids;
    if (P.rows && site >= p_site.min && site <= p_site.max) {
        const uint64_t target = (uint64_t)(site - p_site.base);
        p_site.visit([&](auto ps) {
            p_id.visit([&](auto pi) {
                for (uint64_t i = 0; i < P.rows; i++)
                    if ((uint64_t)ps[i] == target) pids.push_back(p_id.base + (int64_t)pi[i]);
            });
        });
    }
    std::sort(pids.begin(), pids.end());   // p_id is a PK: unique by contract

    // keep only pumps that can occur in r_pump, translate to the stored domain of r_pump
    std::vector<uint64_t> sel;   // stored r_pump values, ascending (monotone map preserves p_id order)
    if (R.rows) for (int64_t v : pids) if (v >= r_pump.min && v <= r_pump.max) sel.push_back((uint64_t)(v - r_pump.base));

    // ---- row range ----
    uint64_t lo = 0, hi = 0;
    if (d_lo < d_hi && !sel.empty() && R.rows) {
        if (day_sorted) { lo = r_day.lower_bound_row(d_lo); hi = r_day.lower_bound_row(d_hi); }
        else { lo = 0; hi = R.rows; }
    }

    std::vector<Tup> result;
    if (lo < hi) {
        const uint64_t smin = sel.front(), smax = sel.back();
        const uint64_t span = smax - smin + 1;
        const bool small_span = span <= (uint64_t(1) << 28);
        fprintf(stderr, "PATH r_pump_span_small=%s\n", small_span ? "fast" : "general");
        std::vector<uint64_t> bitmap;
        if (small_span) {
            bitmap.assign((span + 63) / 64, 0);
            for (uint64_t s : sel) { uint64_t o = s - smin; bitmap[o >> 6] |= uint64_t(1) << (o & 63); }
        }
        const uint32_t K = (uint32_t)sel.size();
        // stored-domain day bounds (for the general path or as a cheap safety filter)
        const int64_t dl = std::max(d_lo, r_day.min), dh = std::min(d_hi - 1, r_day.max);   // inclusive logical

        // work chunks: 64K rows aligned to blocks (zone maps of r_pump can skip blocks)
        const uint64_t CH = R.block_rows ? R.block_rows : 65536;
        const uint64_t b0 = lo / CH, b1 = (hi - 1) / CH + 1;
        const uint64_t nchunks = b1 - b0;
        int nth = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, (hi - lo + 2 * CH - 1) / (2 * CH)));
        nth = std::max(1, std::min<int>(nth, (int)nchunks));
        std::vector<std::vector<Tup>> out(nth);

        const int64_t pmin_l = r_pump.base + (int64_t)smin, pmax_l = r_pump.base + (int64_t)smax;
        const bool use_zmap = r_pump.zmap != nullptr && R.block_rows == CH;
        const bool use_dzmap = r_day.zmap != nullptr && R.block_rows == CH;

        auto worker = [&](auto pp) {
            parallel_for(nchunks, nth, [&](size_t c, int tid) {
                const uint64_t blk = b0 + c;
                if (use_zmap && (r_pump.zmax(blk) < pmin_l || r_pump.zmin(blk) > pmax_l)) return;
                if (use_dzmap && (r_day.zmax(blk) < dl || r_day.zmin(blk) > dh)) return;
                const uint64_t b = std::max(lo, blk * CH), e = std::min(hi, (blk + 1) * CH);
                std::vector<Tup>& o = out[tid];
                // per-day accumulator over local pump index with a touched list
                thread_local std::vector<Tup> acc;
                thread_local std::vector<uint32_t> touched;
                if (acc.size() < K) { acc.assign(K, Tup{0, 0, 0, 0, 0, 0, 0}); }
                touched.clear();
                int64_t cur_day = INT64_MIN;
                auto flush = [&]() {
                    for (uint32_t k : touched) { o.push_back(acc[k]); acc[k].cnt = 0; }
                    touched.clear();
                };
                for (uint64_t i = b; i < e; i++) {
                    const uint64_t s = (uint64_t)pp[i];
                    bool hit;
                    if (small_span) {
                        const uint64_t off = s - smin;   // wraps for s < smin -> fails range test
                        hit = off < span && ((bitmap[off >> 6] >> (off & 63)) & 1);
                    } else {
                        hit = s >= smin && s <= smax && std::binary_search(sel.begin(), sel.end(), s);
                    }
                    if (!hit) continue;
                    const int64_t day = r_day.get(i);
                    if (day < d_lo || day >= d_hi) continue;           // always true on the sorted path
                    if (day != cur_day) { flush(); cur_day = day; }
                    const uint32_t k = (uint32_t)(std::lower_bound(sel.begin(), sel.end(), s) - sel.begin());
                    Tup& a = acc[k];
                    const int64_t pr = r_pres.get(i) - r_pres.base;
                    const int64_t fl = r_flow.get(i) - r_flow.base, pw = r_power.get(i) - r_power.base;
                    if (a.cnt == 0) {
                        a.pidx = k; a.day = day; a.cnt = 1; a.flow = fl; a.pmax = pr; a.power = pw;
                        touched.push_back(k);
                    } else {
                        a.cnt++; a.flow += fl; if (pr > a.pmax) a.pmax = pr; a.power += pw;
                    }
                }
                flush();
            });
        };
        r_pump.visit([&](auto pp) { worker(pp); });

        size_t tot = 0;
        for (auto& v : out) tot += v.size();
        result.reserve(tot);
        for (auto& v : out) result.insert(result.end(), v.begin(), v.end());
        std::sort(result.begin(), result.end(), [](const Tup& a, const Tup& b) {
            return a.pidx != b.pidx ? a.pidx < b.pidx : a.day < b.day;
        });
        // merge partial groups with equal key
        size_t w = 0;
        for (size_t r = 0; r < result.size(); r++) {
            if (w > 0 && result[w - 1].pidx == result[r].pidx && result[w - 1].day == result[r].day) {
                Tup& a = result[w - 1]; const Tup& x = result[r];
                a.cnt += x.cnt; a.flow += x.flow; a.power += x.power; if (x.pmax > a.pmax) a.pmax = x.pmax;
            } else result[w++] = result[r];
        }
        result.resize(w);
    } else {
        fprintf(stderr, "PATH r_pump_span_small=fast\n");
    }

    // ---- output ----
    std::string buf;
    buf.reserve(result.size() * 64 + 16);
    char tmp[64];
    for (const Tup& a : result) {
        const int64_t pid = r_pump.base + (int64_t)sel[a.pidx];
        char* o = format_int(pid, tmp); *o++ = '|';
        o = format_date(a.day, o); *o++ = '|';
        o = format_int(a.cnt, o); *o++ = '|';
        const int64_t flow_sum = a.flow + r_flow.base * a.cnt;           // cents
        const double avg = (double)((long double)flow_sum / ((long double)a.cnt * 100.0L));
        o = std::to_chars(o, tmp + sizeof(tmp), avg).ptr; *o++ = '|';
        o = format_decimal(r_pres.base + a.pmax, o); *o++ = '|';
        o = format_int(a.power + r_power.base * a.cnt, o); *o++ = '\n';
        buf.append(tmp, o - tmp);
    }
    fwrite(buf.data(), 1, buf.size(), stdout);
    return 0;
}
