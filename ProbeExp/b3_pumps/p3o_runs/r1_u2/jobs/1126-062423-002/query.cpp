#include "store.h"
#include <unordered_map>
#include <atomic>
#include <thread>
#include <functional>
#include <immintrin.h>
#include <sys/mman.h>
using namespace agentdb;



// load 16 consecutive values of width 1/2/4 bytes, zero-extended to u32 lanes
template <class U> static inline __m512i load16_u32(const U* p) {
    if constexpr (sizeof(U) == 1) return _mm512_cvtepu8_epi32(_mm_loadu_si128((const __m128i*)p));
    else if constexpr (sizeof(U) == 2) return _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)p));
    else return _mm512_loadu_si512((const void*)p);
}
// buf <- stored r_pump of rows in [lo,hi) with stored pressure > pt; returns count
template <class PR, class PP> static inline size_t compact_rows(const PR* pr, const PP* pp, uint64_t lo, uint64_t hi, int64_t pt, uint32_t* buf) {
    size_t n = 0; uint64_t i = lo;
#if defined(__AVX512F__)
    if constexpr (sizeof(PR) <= 4 && sizeof(PP) <= 4) {
        if (pt < 0) {  // every row passes
            for (; i + 16 <= hi; i += 16) { _mm512_storeu_si512((void*)(buf + n), load16_u32(pp + i)); n += 16; }
        } else {
            const __m512i th = _mm512_set1_epi32((uint32_t)pt);  // pt <= max stored value, fits the width
            for (; i + 16 <= hi; i += 16) {
                __mmask16 m = _mm512_cmpgt_epu32_mask(load16_u32(pr + i), th);
                _mm512_storeu_si512((void*)(buf + n), _mm512_maskz_compress_epi32(m, load16_u32(pp + i)));
                n += __builtin_popcount((unsigned)m);
            }
        }
    }
#endif
    for (; i < hi; i++) { buf[n] = (uint32_t)pp[i]; n += ((int64_t)pr[i] > pt); }
    return n;
}
// pointer columns of width <= 4: vectorised compaction then increments; returns false if not applicable
template <class PR, class PP> static inline bool try_compact(const PR* pr, const PP* pp, uint64_t lo, uint64_t hi, int64_t pt, int64_t poff, uint32_t* buf, uint32_t* cc) {
    if (sizeof(PP) > 4) return false;
    size_t n = compact_rows(pr, pp, lo, hi, pt, buf);
    for (size_t j = 0; j < n; j++) cc[(int64_t)buf[j] - poff]++;
    return true;
}
template <class A, class B> static inline bool try_compact(A, B, uint64_t, uint64_t, int64_t, int64_t, uint32_t*, uint32_t*) { return false; }

// DECIMAL(p,2) cast of a string: [ws][+-]digits[.digits][e[+-]digits][ws] -> cents, rounded half away from zero
// (DuckDB's VARCHAR -> DECIMAL cast rounds). Magnitudes beyond 10^15 saturate (they compare beyond every stored value).
static bool parse_dec(const char* s, int64_t& out) {
    while (*s == ' ' || *s == '\t') s++;
    bool neg = false; if (*s == '-') { neg = true; s++; } else if (*s == '+') s++;
    std::string dig; long nfrac = 0; bool any = false;
    while (*s >= '0' && *s <= '9') { dig += *s++; any = true; }
    if (*s == '.') { s++; while (*s >= '0' && *s <= '9') { dig += *s++; nfrac++; any = true; } }
    if (!any) return false;
    long ex = 0;
    if (*s == 'e' || *s == 'E') {
        s++; bool en = false; if (*s == '-') { en = true; s++; } else if (*s == '+') s++;
        if (!(*s >= '0' && *s <= '9')) return false;
        while (*s >= '0' && *s <= '9') { if (ex < 100000) ex = ex * 10 + (*s - '0'); s++; }
        if (en) ex = -ex;
    }
    while (*s == ' ' || *s == '\t') s++;
    if (*s) return false;
    size_t z = 0; while (z + 1 < dig.size() && dig[z] == '0') z++;
    dig = dig.substr(z);                                   // strip leading zeros (keep one digit)
    long k = ex - nfrac + 2;                               // cents = dig * 10^k
    const int64_t SAT = (int64_t)1e17;
    int64_t v = 0; bool sat = false;
    long keep = (long)dig.size() + std::min<long>(k, 0);   // digits forming the integer number of cents
    for (long i = 0; i < keep; i++) { v = v * 10 + (dig[i] - '0'); if (v > SAT) { sat = true; break; } }
    if (!sat && k > 0) for (long i = 0; i < k; i++) { v *= 10; if (v > SAT) { sat = true; break; } }
    if (sat) v = SAT;
    else if (k < 0 && keep >= 0 && keep < (long)dig.size() && dig[keep] >= '5') v++;  // round half away from zero
    if (dig == "0") v = 0;
    out = neg ? -v : v; return true;
}

int main(int argc, char** argv) {
    if (argc < 8) { fprintf(stderr, "usage: query <store> <threads> p1..p5\n"); return 2; }
    std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    std::string_view prefix(argv[3]);
    const char* ds = argv[4];
    if (strlen(ds) != 10) { fprintf(stderr, "bad date\n"); return 2; }
    int64_t inst_before = date(ds);
    int64_t pthr, cthr;
    if (!parse_dec(argv[5], pthr) || !parse_dec(argv[7], cthr)) { fprintf(stderr, "bad decimal\n"); return 2; }
    std::string_view kind(argv[6]);

    Store st = Store::open(dir);
    const Table &P = st.table("pump"), &R = st.table("reading"), &V = st.table("service");
    const Column &p_id = P.col("p_id"), &p_model = P.col("p_model"), &p_inst = P.col("p_installed");
    const Column &r_pump = R.col("r_pump"), &r_pres = R.col("r_pressure");
    const Column &v_pump = V.col("v_pump"), &v_kind = V.col("v_kind"), &v_cost = V.col("v_cost");

    bool model_dict = p_model.enc == Enc::Dict;
    bool pid_dense = p_id.dense;
    int64_t pmin = p_id.min;
    uint64_t prange = P.rows ? (uint64_t)(p_id.max - p_id.min) + 1 : 0;
    bool arr_map = pid_dense || (P.rows && prange <= 4 * P.rows + (1u << 20));
    bool kind_dict = v_kind.enc == Enc::Dict;
    fprintf(stderr, "PATH p_model_dict=%s\n", model_dict ? "fast" : "general");
    fprintf(stderr, "PATH p_id_dense=%s\n", pid_dense ? "fast" : "general");
    if (!pid_dense) fprintf(stderr, "PATH p_id_small_range=%s\n", arr_map ? "fast" : "general");
    fprintf(stderr, "PATH v_kind_dict=%s\n", kind_dict ? "fast" : "general");

    // ---- id -> pump row mapping (non-dense only) ----
    std::vector<uint32_t> id2row;  // row+1, 0 = none
    std::unordered_map<int64_t, uint32_t> id2row_h;
    if (!pid_dense) {
        if (arr_map) { id2row.assign(prange, 0); for (uint64_t i = 0; i < P.rows; i++) id2row[p_id.get(i) - pmin] = (uint32_t)(i + 1); }
        else { id2row_h.reserve(P.rows * 2); for (uint64_t i = 0; i < P.rows; i++) id2row_h[p_id.get(i)] = (uint32_t)i; }
    }
    auto row_of = [&](int64_t id) -> int64_t {
        if (pid_dense) return id - pmin;
        if (arr_map) { int64_t k = id - pmin; if (k < 0 || (uint64_t)k >= prange) return -1; return (int64_t)id2row[k] - 1; }
        auto it = id2row_h.find(id); return it == id2row_h.end() ? -1 : it->second;
    };

    // ---- service semi-join setup ----
    bool svc_possible = V.rows && cthr < v_cost.max;
    int64_t kc = -1;
    if (svc_possible && kind_dict) { kc = v_kind.find_code(kind); if (kc < 0) svc_possible = false; }
    std::unique_ptr<std::atomic<uint8_t>[]> svc(new std::atomic<uint8_t>[P.rows ? P.rows : 1]);
    memset((void*)svc.get(), 0, P.rows);
    const int64_t ct = std::max(cthr, v_cost.min - 1) - v_cost.base;  // stored > ct  <=> cost > cthr
    const uint64_t SV_CH = 8192;
    const uint64_t sv_chunks = svc_possible ? (V.rows + SV_CH - 1) / SV_CH : 0;

    // ---- reading scan setup ----
    // counts per slot: slot = id - pmin (idarr paths) or pump row (hash path). One array per thread,
    // merged by a binary tree at join time. Every reading row is counted, the pump predicate and the
    // service semi-join are applied afterwards (so scan and service phase need no barrier).
    const bool do_scan = R.rows && P.rows && pthr < r_pres.max;
    const int64_t pt = std::max(pthr, r_pres.min - 1) - r_pres.base;  // stored > pt
    const uint64_t RD_CH = 16384;
    const uint64_t rd_chunks = do_scan ? (R.rows + RD_CH - 1) / RD_CH : 0;
    const bool idarr = pid_dense || arr_map;
    const int64_t poff = pmin - r_pump.base;  // stored r_pump - poff = id - pmin
    const size_t nslots = idarr ? prange : P.rows;

    std::vector<uint8_t> pok(P.rows, 0);
    // more threads than ~1 per million reading rows only adds spawn/merge overhead
    const int TT = (int)std::max<uint64_t>(1, std::min<uint64_t>((uint64_t)T, (R.rows + 999999) / 1000000));
    std::vector<uint32_t*> cnts(TT, nullptr);
    std::vector<uint8_t> used(TT, 0);
    // one lazily-zeroed anonymous mapping, a slice of nslots counters per thread (never freed before exit)
    uint32_t* slab = nullptr;
    if (rd_chunks) {
        size_t bytes = (size_t)TT * nslots * sizeof(uint32_t);
        void* m = mmap(nullptr, bytes ? bytes : 4096, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (m == MAP_FAILED) { fprintf(stderr, "mmap failed\n"); return 1; }
        slab = (uint32_t*)m;
    }
    std::atomic<uint64_t> sv_next{0}, rd_next{0};

    std::function<void(int)> worker = [&](int tid) {
        // spawn children of the binary tree
        std::thread ch[2]; int nch = 0;
        for (int k = 1; k <= 2; k++) { int c = 2 * tid + k; if (c < TT) ch[nch++] = std::thread(worker, c); }
        if (tid == 0) {  // pump predicate
            auto sw = [&](std::string_view m) { return m.size() >= prefix.size() && memcmp(m.data(), prefix.data(), prefix.size()) == 0; };
            if (model_dict) {
                std::vector<uint8_t> cok(p_model.dict_size);
                for (uint32_t c = 0; c < p_model.dict_size; c++) cok[c] = sw(p_model.dict_entry(c));
                p_model.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) pok[i] = cok[codes[i]]; });
            } else {
                for (uint64_t i = 0; i < P.rows; i++) pok[i] = sw(p_model.str(i));
            }
            p_inst.visit([&](auto p) {
                for (uint64_t i = 0; i < P.rows; i++) pok[i] &= (p_inst.base + (int64_t)p[i]) < inst_before;
            });
        }
        if (sv_chunks) {
            std::vector<int64_t> hits(SV_CH);
            v_cost.visit([&](auto cp) { v_pump.visit([&](auto vp) {
                auto body = [&](auto kcodes) {
                    for (;;) {
                        uint64_t c = sv_next.fetch_add(1, std::memory_order_relaxed);
                        if (c >= sv_chunks) break;
                        uint64_t lo = c * SV_CH, hi = std::min(V.rows, lo + SV_CH);
                        size_t n = 0;
                        for (uint64_t i = lo; i < hi; i++) {
                            bool f = (int64_t)cp[i] > ct;
                            if constexpr (!std::is_same_v<decltype(kcodes), std::nullptr_t>) {
                                f &= (int64_t)kcodes[i] == kc;
                                hits[n] = (int64_t)vp[i]; n += f;
                            } else {
                                if (f && v_kind.str(i) == kind) hits[n++] = (int64_t)vp[i];
                            }
                        }
                        for (size_t j = 0; j < n; j++) {
                            int64_t r = row_of(v_pump.base + hits[j]);
                            if (r >= 0) svc[r].store(1, std::memory_order_relaxed);
                        }
                    }
                };
                if (kind_dict) v_kind.visit_codes(body); else body(nullptr);
            }); });
        }
        uint32_t* cc = nullptr;
        if (rd_chunks) {
            std::vector<uint32_t> buf(RD_CH + 16);
            r_pres.visit([&](auto pr) { r_pump.visit([&](auto pp) {
                for (;;) {
                    uint64_t chn = rd_next.fetch_add(1, std::memory_order_relaxed);
                    if (chn >= rd_chunks) break;
                    uint64_t lo = chn * RD_CH, hi = std::min(R.rows, lo + RD_CH);
                    if (r_pres.zmax(lo / R.block_rows) <= pthr) continue;
                    if (!cc) { cc = slab + (size_t)tid * nslots; used[tid] = 1; }
                    if (idarr && try_compact(pr, pp, lo, hi, pt, poff, buf.data(), cc)) continue;
                    if (idarr) {
                        for (uint64_t i = lo; i < hi; i++) cc[(int64_t)pp[i] - poff] += ((int64_t)pr[i] > pt);
                    } else {
                        for (uint64_t i = lo; i < hi; i++) {
                            if ((int64_t)pr[i] <= pt) continue;
                            int64_t r = row_of(r_pump.base + (int64_t)pp[i]);
                            if (r >= 0) cc[r]++;
                        }
                    }
                }
            }); });
        }
        // join children, merge their counts into ours
        for (int k = 0; k < nch; k++) {
            ch[k].join();
            int c = 2 * tid + 1 + k;
            uint32_t* o = cnts[c];
            if (!o) continue;
            if (!cc) { cc = o; continue; }
            for (size_t j = 0; j < nslots; j++) cc[j] += o[j];
        }
        cnts[tid] = cc;
    };
    worker(0);
    const uint32_t* total = cnts[0];

    // ---- qualifying pumps with a non-zero count ----
    std::vector<std::pair<uint64_t, uint32_t>> res;  // count, pump row
    if (total) {
        auto slot_of = [&](uint64_t i) -> size_t { return pid_dense ? i : (arr_map ? (size_t)(p_id.get(i) - pmin) : i); };
        for (uint64_t i = 0; i < P.rows; i++) {
            if (!pok[i] || !svc[i].load(std::memory_order_relaxed)) continue;
            uint32_t c = total[slot_of(i)];
            if (c) res.push_back({c, (uint32_t)i});
        }
    }
    // ---- top 20 by count desc, p_id asc ----
    auto cmp = [&](const std::pair<uint64_t, uint32_t>& a, const std::pair<uint64_t, uint32_t>& b) {
        if (a.first != b.first) return a.first > b.first;
        return p_id.get(a.second) < p_id.get(b.second);
    };
    size_t L = std::min<size_t>(20, res.size());
    std::partial_sort(res.begin(), res.begin() + L, res.end(), cmp);
    std::string out;
    char buf[64];
    for (size_t j = 0; j < L; j++) {
        uint32_t row = res[j].second;
        out.append(buf, format_int(p_id.get(row), buf) - buf);
        out += '|';
        out += p_model.str(row);
        out += '|';
        out.append(buf, format_int((int64_t)res[j].first, buf) - buf);
        out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
