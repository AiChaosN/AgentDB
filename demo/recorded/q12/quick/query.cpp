// AgentDB P1 query program for template t-066b3b (TPC-H Q12-style, parameterised).
#include "store.h"   // copy of published/store.h + lazy-open extension
#include <atomic>
#include <thread>
#include <string>
#include <vector>
#include <cstdio>
#include <cstring>
#include <climits>
#ifdef __AVX512BW__
#include <immintrin.h>
#endif

static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// Parse a DATE literal "Y-M-D" (DuckDB CAST): year digits, month 1..12, day valid for month.
static bool parse_date(const char* s, int64_t& out) {
    std::string t(s);
    while (!t.empty() && (t.back() == ' ')) t.pop_back();
    size_t p = 0; while (p < t.size() && t[p] == ' ') p++;
    long y = 0, m = 0, d = 0; int ny = 0, nm = 0, nd = 0;
    while (p < t.size() && isdigit((unsigned char)t[p])) { y = y * 10 + (t[p] - '0'); p++; if (++ny > 6) return false; }
    if (p >= t.size() || t[p] != '-' || ny == 0) return false; p++;
    while (p < t.size() && isdigit((unsigned char)t[p])) { m = m * 10 + (t[p] - '0'); p++; if (++nm > 2) return false; }
    if (p >= t.size() || t[p] != '-' || nm == 0) return false; p++;
    while (p < t.size() && isdigit((unsigned char)t[p])) { d = d * 10 + (t[p] - '0'); p++; if (++nd > 2) return false; }
    if (p != t.size() || nd == 0) return false;
    if (m < 1 || m > 12 || d < 1) return false;
    static const int md[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    int lim = md[m - 1] + (m == 2 && leap ? 1 : 0);
    if (d > lim) return false;
    out = adb::days_from_civil((int)y, (unsigned)m, (unsigned)d);
    return true;
}

struct Counts { int64_t c[3][2]; };

int main(int argc, char** argv) {
    if (argc != 7) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads> <shipmode1> <shipmode2> <date_from> <date_to>\n", argv[0]); return 2; }
    int T = std::atoi(argv[2]); if (T < 1) T = 1;
    const std::string p1 = argv[3], p2 = argv[4];
    int64_t A, B;
    if (!parse_date(argv[5], A) || !parse_date(argv[6], B)) { std::fprintf(stderr, "bad date parameter\n"); return 2; }

    adb::Store st(argv[1], {"lineitem/l_shipmode", "lineitem/l_shipdate", "lineitem/l_commitdate", "lineitem/l_receiptdate",
                            "lineitem/l_orderkey_row", "orders/o_orderpriority"});
    const adb::Table& L = st.table("lineitem");
    const adb::Table& O = st.table("orders");
    const int64_t nL = L.rows, nO = O.rows;
    if (!L.has("l_orderkey_row")) violated("lineitem.l_orderkey_row missing");
    // o_orderkey unique => the rowid join equals the SQL join (at most one order per lineitem).
    if (!O.fact_true("pk_unique") || O.fact("pk") != "o_orderkey") violated("orders.o_orderkey not verified unique");
    const adb::Column& SM = L.col("l_shipmode");
    const adb::Column& SD = L.col("l_shipdate");
    const adb::Column& CD = L.col("l_commitdate");
    const adb::Column& RD = L.col("l_receiptdate");
    const adb::Column& OKR = L.col("l_orderkey_row");
    const adb::Column& OP = O.col("o_orderpriority");
    if (OKR.enc != adb::Enc::Int || OKR.width != 4) violated("l_orderkey_row not int32");
    const int32_t* okr = OKR.data<int32_t>();

    // Groups: 1 = rows with shipmode == p1, 2 = shipmode == p2 (only if p2 != p1).
    const bool same = (p1 == p2);
    std::string gname[3] = {"", p1, p2};
    const int64_t BR = L.block_rows > 0 ? L.block_rows : 16384;
    const int64_t nblk = (nL + BR - 1) / BR;

    // Priority classification per order (dict fast path: lut by code).
    auto is_high = [](std::string_view s) { return s == "1-URGENT" || s == "2-HIGH"; };

    // Candidate blocks via zone maps (always valid if present: exact min/max per block).
    const bool zr = RD.zone && RD.nblocks == nblk;
    std::vector<int32_t> blocks; blocks.reserve(nblk);
    for (int64_t b = 0; b < nblk; b++) {
        if (zr && (RD.zone_max(b) < A || RD.zone_min(b) >= B)) continue;
        blocks.push_back((int32_t)b);
    }

    const bool fast = SM.enc == adb::Enc::Dict && SM.width == 1 && OP.enc == adb::Enc::Dict && OP.width == 1 &&
                      SD.enc == adb::Enc::Int && SD.width == 2 && CD.enc == adb::Enc::Int && CD.width == 2 &&
                      RD.enc == adb::Enc::Int && RD.width == 2 && zr;

    Counts total{}; 
    std::atomic<int64_t> next{0};
    const int64_t nb = (int64_t)blocks.size();
    // Thread spawn (~tens of us) only pays off with several blocks (~8 us each) per thread.
    const int64_t kMinBlocksPerThread = 12;
    int nt = (int)std::min<int64_t>(T, std::max<int64_t>(1, (nb + kMinBlocksPerThread - 1) / kMinBlocksPerThread));
    std::vector<Counts> part(nt);

    if (fast) {
        int64_t c1 = SM.dict_find(p1), c2 = SM.dict_find(p2);
        if (c1 < 0 && c2 < 0) { std::fflush(stdout); _exit(0); }          // no row can match: empty result
        if (c1 < 0) { c1 = c2; gname[1] = gname[2]; }   // map the only present value to group 1
        else if (c2 < 0) c2 = c1;
        uint8_t glut[256] = {0};
        glut[c1] = 1; if (c2 != c1 && !same) glut[c2] = 2;
        uint8_t hlut[256] = {0};
        for (uint32_t c = 0; c < OP.dict_n && c < 256; c++) hlut[c] = is_high(OP.dict_value(c)) ? 1 : 0;
        const uint8_t* sm = SM.data<uint8_t>();
        const int16_t* sd = SD.data<int16_t>();
        const int16_t* cd = CD.data<int16_t>();
        const int16_t* rd = RD.data<int16_t>();
        const uint8_t* op = OP.data<uint8_t>();
        const uint8_t smc1 = (uint8_t)c1, smc2 = (uint8_t)c2;
        const bool zs = SM.zone && SM.nblocks == nblk;
        auto worker = [&](int t) {
            int64_t cnt[3][2] = {{0, 0}, {0, 0}, {0, 0}};
            for (;;) {
                int64_t k = next.fetch_add(1, std::memory_order_relaxed);
                if (k >= nb) break;
                int64_t b = blocks[k];
                if (zs && (std::max(c1, c2) < SM.zone_min(b) || std::min(c1, c2) > SM.zone_max(b))) continue;
                int64_t b0 = b * BR, b1 = std::min(nL, b0 + BR);
                // Thresholds only needed if the block straddles them; then A/B lie in (zmin, zmax] => fit int16.
                const bool needLo = RD.zone_min(b) < A, needHi = RD.zone_max(b) >= B;
                const int16_t A16 = needLo ? (int16_t)A : 0, B16 = needHi ? (int16_t)B : 0;
                auto hit = [&](int64_t i) {
                    int32_t r = okr[i];
                    if ((uint32_t)r < (uint32_t)nO) cnt[glut[sm[i]]][hlut[op[r]]]++;
                };
#ifdef __AVX512BW__
                const __m256i v1 = _mm256_set1_epi8((char)smc1), v2 = _mm256_set1_epi8((char)smc2);
                const __m512i vA = _mm512_set1_epi16(A16), vB = _mm512_set1_epi16(B16);
                for (int64_t i = b0; i < b1; i += 32) {
                    int64_t rem = b1 - i;
                    __mmask32 lm = rem >= 32 ? (__mmask32)0xFFFFFFFFu : (__mmask32)((1u << rem) - 1);
                    __m256i s = _mm256_maskz_loadu_epi8(lm, sm + i);
                    __mmask32 m = (_mm256_cmpeq_epi8_mask(s, v1) | _mm256_cmpeq_epi8_mask(s, v2)) & lm;
                    if (!m) continue;
                    __m512i vs = _mm512_maskz_loadu_epi16(lm, sd + i);
                    __m512i vc = _mm512_maskz_loadu_epi16(lm, cd + i);
                    __m512i vr = _mm512_maskz_loadu_epi16(lm, rd + i);
                    m &= _mm512_cmplt_epi16_mask(vc, vr) & _mm512_cmplt_epi16_mask(vs, vc);
                    if (needLo) m &= _mm512_cmpge_epi16_mask(vr, vA);
                    if (needHi) m &= _mm512_cmplt_epi16_mask(vr, vB);
                    while (m) { int j = __builtin_ctz(m); m &= m - 1; hit(i + j); }
                }
#else
                for (int64_t i = b0; i < b1; i++) {
                    uint8_t s = sm[i];
                    bool ok = (s == smc1 || s == smc2) && cd[i] < rd[i] && sd[i] < cd[i] &&
                              (!needLo || rd[i] >= A16) && (!needHi || rd[i] < B16);
                    if (ok) hit(i);
                }
#endif
            }
            std::memcpy(part[t].c, cnt, sizeof cnt);
        };
        std::vector<std::thread> th;
        for (int t = 1; t < nt; t++) th.emplace_back(worker, t);
        worker(0);
        for (auto& x : th) x.join();
    } else {
        // Generic path: any encodings/widths, values via get()/str().
        std::vector<uint8_t> glut, hlut;
        if (SM.enc == adb::Enc::Dict) {
            glut.assign(SM.dict_n, 0);
            int64_t c1 = SM.dict_find(p1), c2 = SM.dict_find(p2);
            if (c2 >= 0 && !same) glut[c2] = 2;
            if (c1 >= 0) glut[c1] = 1;
        }
        if (OP.enc == adb::Enc::Dict) {
            hlut.resize(OP.dict_n);
            for (uint32_t c = 0; c < OP.dict_n; c++) hlut[c] = is_high(OP.dict_value(c)) ? 1 : 0;
        }
        auto worker = [&](int t) {
            int64_t cnt[3][2] = {{0, 0}, {0, 0}, {0, 0}};
            for (;;) {
                int64_t k = next.fetch_add(1, std::memory_order_relaxed);
                if (k >= nb) break;
                int64_t b = blocks[k];
                int64_t b0 = b * BR, b1 = std::min(nL, b0 + BR);
                for (int64_t i = b0; i < b1; i++) {
                    int64_t r = RD.get(i);
                    if (r < A || r >= B) continue;
                    int64_t c = CD.get(i);
                    if (!(c < r) || !(SD.get(i) < c)) continue;
                    int g;
                    if (SM.enc == adb::Enc::Dict) g = glut[SM.get(i)];
                    else { std::string_view s = SM.str(i); g = s == p1 ? 1 : (s == p2 ? 2 : 0); }
                    if (!g) continue;
                    int64_t o = okr[i];
                    if (o < 0 || o >= nO) continue;
                    int h = OP.enc == adb::Enc::Dict ? hlut[OP.get(o)] : (is_high(OP.str(o)) ? 1 : 0);
                    cnt[g][h]++;
                }
            }
            std::memcpy(part[t].c, cnt, sizeof cnt);
        };
        std::vector<std::thread> th;
        for (int t = 1; t < nt; t++) th.emplace_back(worker, t);
        worker(0);
        for (auto& x : th) x.join();
    }
    for (int t = 0; t < nt; t++)
        for (int g = 0; g < 3; g++)
            for (int h = 0; h < 2; h++) total.c[g][h] += part[t].c[g][h];

    // Output groups with at least one row, ordered by shipmode bytes.
    struct Row { std::string k; int64_t hi, lo; };
    std::vector<Row> out;
    for (int g = 1; g <= 2; g++)
        if (total.c[g][0] + total.c[g][1] > 0) out.push_back({gname[g], total.c[g][1], total.c[g][0]});
    if (out.size() == 2 && out[1].k < out[0].k) std::swap(out[0], out[1]);
    std::string s;
    for (auto& r : out) { s += r.k; s += '|'; s += std::to_string(r.hi); s += '|'; s += std::to_string(r.lo); s += '\n'; }
    std::fwrite(s.data(), 1, s.size(), stdout);
    std::fflush(stdout);
    _exit(0);   // skip unmapping / destructors
}
