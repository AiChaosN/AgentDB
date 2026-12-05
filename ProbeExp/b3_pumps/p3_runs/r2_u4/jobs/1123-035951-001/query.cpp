// U4: per pump of one site and per day in [$2,$3): count, avg(flow), max(pressure), sum(power).
// See REPORT.md for the plan and the store facts used.
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cerrno>
#include <cinttypes>
#include <thread>

using namespace agentdb;

// ---------------------------------------------------------------------------------------------
// Lean loader: parses meta.txt and maps only the files of the columns this query touches.
// Fills agentdb::Column exactly as store.h's Store::load_meta would (same field semantics).
// ---------------------------------------------------------------------------------------------
struct Lean {
    std::string dir;
    struct T { std::string name; uint64_t rows = 0, block_rows = 65536, nblocks = 0; std::string sort_key; };
    std::vector<T> tables;
    std::vector<std::pair<int, std::string>> collines;   // (table index, line)

    static const void* map_file(const std::string& path) {
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) { fprintf(stderr, "cannot open %s\n", path.c_str()); exit(4); }
        struct stat st; fstat(fd, &st);
        size_t n = (size_t)st.st_size;
        if (n == 0) { ::close(fd); return nullptr; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) { fprintf(stderr, "mmap failed %s\n", path.c_str()); exit(4); }
        return p;
    }
    static std::string val(const std::string& line, const char* key) {
        std::string k = std::string(" ") + key + "=";
        size_t p = line.find(k);
        if (p == std::string::npos) return std::string();
        p += k.size();
        size_t e = p;
        while (e < line.size() && line[e] != ' ' && line[e] != '\t' && line[e] != '\r') e++;
        return line.substr(p, e - p);
    }
    static int64_t ival(const std::string& line, const char* key, int64_t def = 0) {
        std::string v = val(line, key);
        return v.empty() ? def : strtoll(v.c_str(), nullptr, 10);
    }
    void open(const std::string& d) {
        dir = d;
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY);
        if (fd < 0) { fprintf(stderr, "cannot open meta.txt\n"); exit(4); }
        std::string buf; char tmp[65536]; ssize_t n;
        while ((n = ::read(fd, tmp, sizeof tmp)) > 0) buf.append(tmp, (size_t)n);
        ::close(fd);
        size_t pos = 0;
        while (pos < buf.size()) {
            size_t e = buf.find('\n', pos); if (e == std::string::npos) e = buf.size();
            std::string line = buf.substr(pos, e - pos); pos = e + 1;
            if (line.empty() || line[0] == '#') continue;
            for (char& c : line) if (c == '\t') c = ' ';
            if (line.compare(0, 6, "table ") == 0) {
                T t; t.name = val(line, "name"); t.rows = (uint64_t)ival(line, "rows");
                t.block_rows = (uint64_t)ival(line, "block_rows", 65536); t.nblocks = (uint64_t)ival(line, "nblocks");
                t.sort_key = val(line, "sort_key");
                tables.push_back(t);
            } else if (line.compare(0, 4, "col ") == 0 && !tables.empty()) {
                collines.emplace_back((int)tables.size() - 1, line);
            }
        }
    }
    const T& table(const char* name) const {
        for (auto& t : tables) if (t.name == name) return t;
        fprintf(stderr, "no table %s\n", name); exit(4);
    }
    Column col(const char* tname, const char* cname) const {
        for (auto& [ti, line] : collines) {
            if (tables[ti].name != tname || val(line, "name") != cname) continue;
            const T& t = tables[ti];
            Column c;
            c.table = t.name; c.name = cname; c.type = val(line, "type");
            c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
            std::string k = val(line, "kind"), e = val(line, "enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                  : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)ival(line, "width");
            c.base = ival(line, "base"); c.min = ival(line, "min"); c.max = ival(line, "max"); c.ndv = ival(line, "ndv", -1);
            c.sorted = ival(line, "sorted"); c.strict = ival(line, "strict"); c.unique = ival(line, "unique");
            c.dense = ival(line, "dense");
            std::string pre = dir + "/" + t.name + "/" + cname;
            if (c.enc == Enc::For) c.data = map_file(pre + ".data");
            if (c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap");
            if (!c.is_numeric() || (c.enc != Enc::For && c.enc != Enc::Seq)) {
                fprintf(stderr, "ASSUMPTION VIOLATED: column %s.%s is not a numeric For/Seq column\n", tname, cname);
                exit(3);
            }
            if (c.enc == Enc::For && c.rows > 0 && !c.data) {
                fprintf(stderr, "ASSUMPTION VIOLATED: %s.%s data file empty\n", tname, cname); exit(3);
            }
            return c;
        }
        fprintf(stderr, "no column %s.%s\n", tname, cname); exit(4);
    }
};

// ---------------------------------------------------------------------------------------------
// Parameter parsing
// ---------------------------------------------------------------------------------------------
static bool parse_int(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    if (!*s) return false;
    errno = 0; char* e;
    long long v = strtoll(s, &e, 10);
    while (*e == ' ') e++;
    if (*e || errno) return false;
    out = v; return true;
}
static bool parse_date(const char* s, int64_t& out) {
    while (*s == ' ') s++;
    long y = 0, m = 0, d = 0; int ny = 0, nm = 0, nd = 0; bool neg = false;
    if (*s == '-') { neg = true; s++; }
    while (*s >= '0' && *s <= '9') { y = y * 10 + (*s++ - '0'); ny++; }
    if (*s++ != '-') return false;
    while (*s >= '0' && *s <= '9') { m = m * 10 + (*s++ - '0'); nm++; }
    if (*s++ != '-') return false;
    while (*s >= '0' && *s <= '9') { d = d * 10 + (*s++ - '0'); nd++; }
    while (*s == ' ') s++;
    if (*s || !ny || !nm || !nd || ny > 9 || nm > 2 || nd > 2) return false;
    if (neg) y = -y;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int mdays[] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int md = mdays[m - 1] + (m == 2 && leap);
    if (d > md) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

#include <immintrin.h>

// Prefault the page range of p[b..e) with one syscall (Linux >= 5.14); silently ignored if unsupported.
template <class E> static void populate(const E* p, uint64_t b, uint64_t e) {
#if defined(MADV_POPULATE_READ) && !defined(NO_POPULATE)
    if (!p || b >= e) return;
    uintptr_t s = (uintptr_t)(p + b) & ~(uintptr_t)4095, t = (uintptr_t)(p + e);
    madvise((void*)s, t - s, MADV_POPULATE_READ);
#else
    (void)p; (void)b; (void)e;
#endif
}
static void populate(SeqAcc, uint64_t, uint64_t) {}

// rows i in [b,e) whose stored value equals one of ids[0..K) (stored domain), appended in row order.
template <class E> static void scan_cmp(const E* p, uint64_t b, uint64_t e, const E* ids, uint32_t K,
                                        std::vector<uint64_t>& h) {
    uint64_t i = b;
#ifdef __AVX512BW__
    constexpr uint64_t L = 64 / sizeof(E);
    __m512i v[64];
    for (uint32_t k = 0; k < K; k++) {
        if constexpr (sizeof(E) == 1) v[k] = _mm512_set1_epi8((char)ids[k]);
        else if constexpr (sizeof(E) == 2) v[k] = _mm512_set1_epi16((short)ids[k]);
        else if constexpr (sizeof(E) == 4) v[k] = _mm512_set1_epi32((int)ids[k]);
        else v[k] = _mm512_set1_epi64((long long)ids[k]);
    }
    for (; i + L <= e; i += L) {
        __m512i x = _mm512_loadu_si512((const void*)(p + i));
        uint64_t m = 0;
        for (uint32_t k = 0; k < K; k++) {
            if constexpr (sizeof(E) == 1) m |= (uint64_t)_mm512_cmpeq_epi8_mask(x, v[k]);
            else if constexpr (sizeof(E) == 2) m |= (uint64_t)_mm512_cmpeq_epi16_mask(x, v[k]);
            else if constexpr (sizeof(E) == 4) m |= (uint64_t)_mm512_cmpeq_epi32_mask(x, v[k]);
            else m |= (uint64_t)_mm512_cmpeq_epi64_mask(x, v[k]);
        }
        while (m) { h.push_back(i + (uint64_t)__builtin_ctzll(m)); m &= m - 1; }
    }
#endif
    for (; i < e; i++) {
        E x = p[i];
        for (uint32_t k = 0; k < K; k++) if (x == ids[k]) { h.push_back(i); break; }
    }
}

struct Rec { uint32_t slot; int64_t day; int64_t flow, press, power; };

int main(int argc, char** argv) {
    if (argc < 6) { fprintf(stderr, "usage: %s <store_dir> <num_threads> <site> <day_from> <day_to>\n", argv[0]); return 2; }
    std::string dir = argv[1];
    int T = atoi(argv[2]); if (T < 1) T = 1;
    int64_t site, d_lo, d_hi;
    if (!parse_int(argv[3], site)) { fprintf(stderr, "invalid BIGINT parameter $1: '%s'\n", argv[3]); return 2; }
    if (!parse_date(argv[4], d_lo)) { fprintf(stderr, "invalid DATE parameter $2: '%s'\n", argv[4]); return 2; }
    if (!parse_date(argv[5], d_hi)) { fprintf(stderr, "invalid DATE parameter $3: '%s'\n", argv[5]); return 2; }

    Lean st; st.open(dir);
    const auto& PT = st.table("pump");
    const auto& RT = st.table("reading");
    Column p_id = st.col("pump", "p_id"), p_site = st.col("pump", "p_site");
    Column r_day = st.col("reading", "r_day"), r_pump = st.col("reading", "r_pump");

    // ---- fact: r_day sorted (guaranteed by sort_key r_day,...; read per store) ----
    bool day_sorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");

    std::string out;
    auto finish = [&]() { fwrite(out.data(), 1, out.size(), stdout); fflush(stdout); return 0; };

    // ---- 1. pumps of the site (sorted p_id list) ----
    std::vector<int64_t> pids;
    if (PT.rows > 0 && site >= p_site.min && site <= p_site.max) {
        uint64_t n = PT.rows;
        p_site.visit([&](auto ps) {
            int64_t target = site - p_site.base;   // >= 0 since site >= min >= base
            for (uint64_t i = 0; i < n; i++)
                if ((int64_t)ps[i] == target) pids.push_back(p_id.get(i));
        });
    }
    std::sort(pids.begin(), pids.end());
    // p_id is a primary key (unique by contract); keep the list a set anyway.
    pids.erase(std::unique(pids.begin(), pids.end()), pids.end());
    if (pids.empty() || RT.rows == 0 || d_lo >= d_hi || d_lo > r_day.max || d_hi <= r_day.min) {
        fprintf(stderr, "PATH pump_bitmap=fast\n");
        return finish();
    }
    const uint32_t K = (uint32_t)pids.size();

    // ---- 2. pump filter: bitmap over [lo, hi] of selected p_id values, clamped to r_pump [min,max] ----
    int64_t lo = std::max(pids.front(), r_pump.min), hi = std::min(pids.back(), r_pump.max);
    if (lo > hi) { fprintf(stderr, "PATH pump_bitmap=fast\n"); return finish(); }
    uint64_t span = (uint64_t)(hi - lo) + 1;
    bool use_bitmap = span <= (1ull << 32);
    fprintf(stderr, "PATH pump_bitmap=%s\n", use_bitmap ? "fast" : "general");
    std::vector<uint64_t> bm;
    if (use_bitmap) {
        bm.assign((span + 63) / 64, 0);
        for (int64_t v : pids) if (v >= lo && v <= hi) { uint64_t o = (uint64_t)(v - lo); bm[o >> 6] |= 1ull << (o & 63); }
    }
    const int64_t slo = lo - r_pump.base;   // compare in the stored domain: stored - slo == value - lo

    // selected ids in r_pump's stored domain (only those inside [r_pump.min, r_pump.max] can match)
    std::vector<uint64_t> sids;
    for (int64_t v : pids) if (v >= r_pump.min && v <= r_pump.max) sids.push_back((uint64_t)(v - r_pump.base));
    const bool use_cmp = day_sorted && r_pump.enc == Enc::For && !sids.empty() && sids.size() <= 64;
    fprintf(stderr, "PATH pump_simd_compare=%s\n", use_cmp ? "fast" : "general");

    // ---- 3. row range ----
    uint64_t rb = 0, re = RT.rows;
    if (day_sorted) { rb = r_day.lower_bound_row(d_lo); re = r_day.lower_bound_row(d_hi); }
    if (rb >= re) return finish();

    // ---- 4. parallel scan: collect matching row ids ----
    uint64_t nrows = re - rb;
#ifndef ROWS_PER_THREAD_LOG2
#define ROWS_PER_THREAD_LOG2 18
#endif
    const uint64_t MIN_ROWS_PER_THREAD = 1ull << ROWS_PER_THREAD_LOG2;
    int TE = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, (nrows + MIN_ROWS_PER_THREAD - 1) / MIN_ROWS_PER_THREAD));
    const int64_t* pidp = pids.data();
    std::vector<std::vector<uint64_t>> hits(TE);
    std::vector<std::vector<Rec>> trecs(TE);
    Column r_flow = st.col("reading", "r_flow"), r_press = st.col("reading", "r_pressure"),
           r_power = st.col("reading", "r_power");
    // gather the payload of the matched rows of one thread (row order), page faults happen in parallel
    auto gather = [&](const std::vector<uint64_t>& h, std::vector<Rec>& recs) {
        recs.resize(h.size());
        if (h.empty()) return;
        r_pump.visit([&](auto pp) {
            for (size_t k = 0; k < h.size(); k++) {
                int64_t v = r_pump.base + (int64_t)pp[h[k]];
                recs[k].slot = (uint32_t)(std::lower_bound(pidp, pidp + K, v) - pidp);
            }
        });
        r_flow.visit([&](auto p) { for (size_t k = 0; k < h.size(); k++) recs[k].flow = r_flow.base + (int64_t)p[h[k]]; });
        r_press.visit([&](auto p) { for (size_t k = 0; k < h.size(); k++) recs[k].press = r_press.base + (int64_t)p[h[k]]; });
        r_power.visit([&](auto p) { for (size_t k = 0; k < h.size(); k++) recs[k].power = r_power.base + (int64_t)p[h[k]]; });
        r_day.visit([&](auto p) { for (size_t k = 0; k < h.size(); k++) recs[k].day = r_day.base + (int64_t)p[h[k]]; });
    };
    const uint64_t* bmp = bm.data();

    auto scan = [&](int t) {
        uint64_t b = rb + nrows * (uint64_t)t / (uint64_t)TE, e = rb + nrows * (uint64_t)(t + 1) / (uint64_t)TE;
        auto& h = hits[t];
        auto match_pid = [&](int64_t stored) -> bool {
            uint64_t o = (uint64_t)(stored - slo);
            if (o >= span) return false;
            if (use_bitmap) return (bmp[o >> 6] >> (o & 63)) & 1;
            return std::binary_search(pidp, pidp + K, (int64_t)o + lo);
        };
        if (day_sorted) {
            r_pump.visit([&](auto pp) {
                populate(pp, b, e);
                if constexpr (!std::is_same_v<std::decay_t<decltype(pp)>, SeqAcc>) {
                    if (use_cmp) {
                        using E = std::remove_cv_t<std::remove_pointer_t<std::decay_t<decltype(pp)>>>;
                        E ids[64];
                        for (size_t k = 0; k < sids.size(); k++) ids[k] = (E)sids[k];
                        scan_cmp<E>(pp, b, e, ids, (uint32_t)sids.size(), h);
                        return;
                    }
                }
                if (use_bitmap) {
                    for (uint64_t i = b; i < e; i++) {
                        uint64_t o = (uint64_t)((int64_t)pp[i] - slo);
                        if (o < span && ((bmp[o >> 6] >> (o & 63)) & 1)) h.push_back(i);
                    }
                } else {
                    for (uint64_t i = b; i < e; i++) if (match_pid((int64_t)pp[i])) h.push_back(i);
                }
            });
        } else {
            // general: whole table, blocks skipped by the r_day / r_pump zone maps
            const int64_t dlo = d_lo - r_day.base, dhi = d_hi - r_day.base;   // stored day in [dlo, dhi)
            uint64_t BR = RT.block_rows ? RT.block_rows : 65536;
            uint64_t b0 = b / BR;
            for (uint64_t blk = b0; blk * BR < e; blk++) {
                uint64_t bb = std::max(b, blk * BR), be = std::min(e, (blk + 1) * BR);
                if (blk < RT.nblocks) {
                    if (r_day.zmax(blk) < d_lo || r_day.zmin(blk) >= d_hi) continue;
                    if (r_pump.zmax(blk) < lo || r_pump.zmin(blk) > hi) continue;
                }
                r_pump.visit([&](auto pp) { r_day.visit([&](auto dd) {
                    for (uint64_t i = bb; i < be; i++) {
                        int64_t dv = (int64_t)dd[i];
                        if (dv < dlo || dv >= dhi) continue;
                        if (match_pid((int64_t)pp[i])) h.push_back(i);
                    }
                }); });
            }
        }
        gather(h, trecs[t]);
    };
    if (TE == 1) scan(0);
    else {
        std::vector<std::thread> th;
        for (int t = 1; t < TE; t++) th.emplace_back(scan, t);
        scan(0);
        for (auto& x : th) x.join();
    }

    size_t nh = 0;
    for (auto& r : trecs) nh += r.size();
    if (nh == 0) return finish();
    std::vector<Rec> recs;
    recs.reserve(nh);
    for (auto& r : trecs) recs.insert(recs.end(), r.begin(), r.end());   // thread order = row order

    // ---- 6. order by (p_id, day) ----
    std::vector<Rec> sorted(nh);
    if (day_sorted) {
        // rows ascending => days non-decreasing; stable counting sort by slot gives (slot, day) order
        std::vector<size_t> cnt(K + 1, 0);
        for (auto& r : recs) cnt[r.slot + 1]++;
        for (uint32_t s = 0; s < K; s++) cnt[s + 1] += cnt[s];
        for (auto& r : recs) sorted[cnt[r.slot]++] = r;
    } else {
        sorted = recs;
        std::sort(sorted.begin(), sorted.end(), [](const Rec& a, const Rec& b) {
            return a.slot != b.slot ? a.slot < b.slot : a.day < b.day;
        });
    }

    // ---- 7. aggregate runs and print ----
    out.reserve(nh * 64);
    char buf[512];
    for (size_t i = 0; i < nh;) {
        size_t j = i;
        int64_t c = 0, sf = 0, mp = INT64_MIN, sp = 0;
        while (j < nh && sorted[j].slot == sorted[i].slot && sorted[j].day == sorted[i].day) {
            c++; sf += sorted[j].flow; sp += sorted[j].power; if (sorted[j].press > mp) mp = sorted[j].press; j++;
        }
        char* o = buf;
        o = format_int(pids[sorted[i].slot], o); *o++ = '|';
        o = format_date(sorted[i].day, o); *o++ = '|';
        o = format_int(c, o); *o++ = '|';
        double avg = (double)((long double)sf / ((long double)c * 100.0L));
        // shortest round-trip decimal (identifies the double exactly), fixed notation
        o = std::to_chars(o, buf + sizeof buf, avg, std::chars_format::fixed).ptr; *o++ = '|';
        o = format_decimal(mp, o); *o++ = '|';
        o = format_int(sp, o); *o++ = '\n';
        out.append(buf, (size_t)(o - buf));
        i = j;
    }
    return finish();
}
