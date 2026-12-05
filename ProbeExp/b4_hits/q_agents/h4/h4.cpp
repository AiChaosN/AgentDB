// h4: top-10 URLs by pageviews for one CounterID in an EventDate range.
//   SELECT URL, count(*) FROM hits WHERE CounterID=$1 AND EventDate BETWEEN $2 AND $3
//     AND DontCountHits=0 AND IsRefresh=0 AND URL<>'' GROUP BY URL ORDER BY 2 DESC, URL LIMIT 10
// Usage: ./h4 <store_dir> <num_threads> <CounterID> <first DATE> <last DATE>
#include "store.h"
#include "fastmeta.h"

#include <atomic>
#include <cctype>
#include <climits>
#include <cstdlib>
#include <sched.h>
#include <thread>
#include <functional>
#include <pthread.h>
#include <immintrin.h>

using namespace adb;

#ifdef H4_TIMING
#include <chrono>
static auto g_t0 = std::chrono::steady_clock::now();
static double g_ts[256][4];
static double now_us() { return std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - g_t0).count(); }
#define TT(t, i) (g_ts[(t) & 255][i] = now_us())
#define TS(label) fprintf(stderr, "%-12s %8.1f us\n", label, std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - g_t0).count())
#else
#define TS(label) ((void)0)
#define TT(t, i) ((void)0)
#endif

namespace {

[[noreturn]] void die(const char* msg, int code = 1) {
  fprintf(stderr, "%s\n", msg);
  fflush(stderr);
  _exit(code);
}
[[noreturn]] void violated(const char* what) {
  fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
  fflush(stderr);
  _exit(3);
}

// ---------------------------------------------------------------- parameter parsing (DuckDB-like casts)
bool parse_int32(const char* s, int64_t& out) {
  while (isspace((unsigned char)*s)) s++;
  bool neg = false;
  if (*s == '+' || *s == '-') { neg = *s == '-'; s++; }
  if (!isdigit((unsigned char)*s)) return false;
  int64_t v = 0;
  while (isdigit((unsigned char)*s)) { v = v * 10 + (*s - '0'); if (v > (int64_t)1 << 40) return false; s++; }
  while (isspace((unsigned char)*s)) s++;
  if (*s) return false;
  v = neg ? -v : v;
  if (v < INT32_MIN || v > INT32_MAX) return false;
  out = v;
  return true;
}
// "YYYY-MM-DD" (also Y-M-D with 1-2 digit month/day), surrounding whitespace allowed.
bool parse_date_lenient(const char* s, int64_t& days) {
  while (isspace((unsigned char)*s)) s++;
  auto num = [&](int maxd, int64_t& v) {
    int n = 0; v = 0;
    while (isdigit((unsigned char)*s) && n < maxd) { v = v * 10 + (*s - '0'); s++; n++; }
    return n > 0;
  };
  int64_t y, m, d;
  if (!num(9, y) || *s != '-') return false;
  s++;
  if (!num(2, m) || *s != '-') return false;
  s++;
  if (!num(2, d)) return false;
  while (isspace((unsigned char)*s)) s++;
  if (*s) return false;
  if (m < 1 || m > 12 || d < 1) return false;
  static const int mdays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  bool leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
  int lim = mdays[m - 1] + (m == 2 && leap);
  if (d > lim) return false;
  days = days_from_civil(y, (unsigned)m, (unsigned)d);
  return true;
}

// ---------------------------------------------------------------- top-k
constexpr int K = 10;
struct Cand { uint64_t cnt; uint32_t code; };
inline bool better(const Cand& a, const Cand& b) { return a.cnt != b.cnt ? a.cnt > b.cnt : a.code < b.code; }
struct TopK {
  Cand v[K]; int n = 0;
  // cheap pre-test: can a candidate with this count enter?
  bool may_enter(uint64_t cnt) const { return n < K || cnt >= v[K - 1].cnt; }
  void push(Cand c) {
    if (n == K) { if (!better(c, v[K - 1])) return; n--; }
    int i = n++;
    while (i > 0 && better(c, v[i - 1])) { v[i] = v[i - 1]; i--; }
    v[i] = c;
  }
};

// ---------------------------------------------------------------- per-row predicate kernels on a block
constexpr int BLK = 4096;

// m[i] = (c[r0+i] == v)  or  m[i] &= ...
template <class T, bool INIT> inline void k_eq(const T* __restrict c, uint64_t r0, int n, uint64_t v, uint8_t* __restrict m) {
  const T* p = c + r0; T tv = (T)v;
  if (INIT) for (int i = 0; i < n; i++) m[i] = (uint8_t)(p[i] == tv);
  else      for (int i = 0; i < n; i++) m[i] &= (uint8_t)(p[i] == tv);
}
// m[i] &= lo <= c < hi
template <class T> inline void k_range(const T* __restrict c, uint64_t r0, int n, uint64_t lo, uint64_t span, uint8_t* __restrict m) {
  const T* p = c + r0;
  if (sizeof(T) <= 4) {
    uint32_t l = (uint32_t)lo, sp = (uint32_t)std::min<uint64_t>(span, 0xFFFFFFFFull);
    bool all = span > 0xFFFFFFFFull;  // cannot happen for <= 32-bit codes with lo < ncodes, kept for safety
    for (int i = 0; i < n; i++) m[i] &= (uint8_t)(all | ((uint32_t)((uint32_t)p[i] - l) < sp));
  } else {
    for (int i = 0; i < n; i++) m[i] &= (uint8_t)((uint64_t)((uint64_t)p[i] - lo) < span);
  }
}
// out[k++] = url code for rows that pass the mask and are not the empty string
template <class T> inline uint32_t k_emit(const T* __restrict c, uint64_t r0, int n, uint64_t emp, const uint8_t* __restrict m, uint32_t* __restrict out) {
  const T* p = c + r0; uint32_t k = 0;
  for (int i = 0; i < n; i++) { uint32_t code = (uint32_t)p[i]; out[k] = code; k += m[i] & (uint8_t)((uint64_t)p[i] != emp); }
  return k;
}

#ifdef __AVX512BW__
// Fused fast path for 1-byte DontCountHits/IsRefresh codes and 2/4-byte URL codes (AVX-512):
// rows [r, r+n) with A==ka && B==kb && U!=emp32 -> URL codes compressed into out (out needs n+16 slots).
// Loads may run up to 60 bytes past the last row; every array has >= 64 readable zero bytes after it.
template <class UT> inline uint32_t k_fused(const uint8_t* __restrict A, const uint8_t* __restrict B, const UT* __restrict Uc,
                                            uint64_t r, int n, uint8_t ka, uint8_t kb, uint32_t emp32, uint32_t* __restrict out) {
  uint32_t k = 0;
  const __m128i va = _mm_set1_epi8((char)ka), vb = _mm_set1_epi8((char)kb);
  const __m512i ve = _mm512_set1_epi32((int)emp32);
  for (int i = 0; i < n; i += 16) {
    __mmask16 mk = _mm_cmpeq_epi8_mask(_mm_loadu_si128((const __m128i*)(A + r + i)), va) &
                   _mm_cmpeq_epi8_mask(_mm_loadu_si128((const __m128i*)(B + r + i)), vb);
    __m512i v;
    if (sizeof(UT) == 4) v = _mm512_loadu_si512((const void*)(Uc + r + i));
    else v = _mm512_cvtepu16_epi32(_mm256_loadu_si256((const __m256i*)(Uc + r + i)));
    mk &= _mm512_cmpneq_epu32_mask(v, ve);
    if (n - i < 16) mk &= (__mmask16)((1u << (n - i)) - 1);
    _mm512_storeu_si512((void*)(out + k), _mm512_maskz_compress_epi32(mk, v));
    k += (uint32_t)__builtin_popcount((unsigned)mk);
  }
  return k;
}
#endif

// Huffman decode of cnt bytes from bit pos (same code as StrDict::huff_decode, 4 symbols per 8-byte load:
// a load yields >= 57 valid bits and a symbol has <= 12 bits).
inline void huff_fast(const uint16_t* t, const uint8_t* bs, uint64_t& pos, char* out, size_t cnt) {
  size_t i = 0;
  for (; i + 4 <= cnt; ) {
    uint64_t w; memcpy(&w, bs + (pos >> 3), 8);
    w = __builtin_bswap64(w) << (pos & 7);
    for (int k = 0; k < 4; k++) { uint16_t e = t[w >> 52]; out[i++] = (char)(e >> 4); w <<= (e & 15); pos += e & 15; }
  }
  for (; i < cnt; i++) {
    uint64_t w; memcpy(&w, bs + (pos >> 3), 8);
    w = __builtin_bswap64(w) << (pos & 7);
    uint16_t e = t[w >> 52]; out[i] = (char)(e >> 4); pos += e & 15;
  }
}

struct Spin {  // simple counting barrier (single use)
  std::atomic<int> arrived{0};
  void wait(int total) {
    arrived.fetch_add(1, std::memory_order_acq_rel);
    int spins = 0;
    while (arrived.load(std::memory_order_acquire) < total) {
      if (++spins < 2000) _mm_pause(); else { sched_yield(); }
    }
  }
};

// Anonymous zero-filled memory, faulted lazily page by page (pages never touched cost nothing).
template <class T> T* lazy_zero(uint64_t n) {
  void* p = mmap(nullptr, n * sizeof(T) + 64, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (p == MAP_FAILED) die("mmap failed");
  return (T*)p;
}

#ifndef ROWS_PER_THREAD
#define ROWS_PER_THREAD 50000
#endif

inline int ceil_log2(uint64_t x) { int b = 0; while (((uint64_t)1 << b) < x) b++; return b; }

}  // namespace

int main(int argc, char** argv) {
  if (argc != 6) die("usage: h4 <store_dir> <num_threads> <CounterID> <first DATE> <last DATE>", 2);
  int nthreads = atoi(argv[2]);
  if (nthreads < 1) nthreads = 1;
  int64_t cid_v, d1, d2;
  if (!parse_int32(argv[3], cid_v)) die("bad CounterID (must be a 32-bit integer)", 2);
  if (!parse_date_lenient(argv[4], d1)) die("bad first date", 2);
  if (!parse_date_lenient(argv[5], d2)) die("bad last date", 2);

  static char obuf[1 << 16];
  setvbuf(stdout, obuf, _IOFBF, sizeof obuf);

  TS("main");
  h4::FStore st = h4::FStore::open(argv[1]);
  TS("store");
  const uint64_t nrows = st.nrows();
  if (nrows >= ((uint64_t)1 << 32)) violated("nrows < 2^32");
  h4::FCol cid = st.column("CounterID"), dt = st.column("EventDate"), dch = st.column("DontCountHits"),
           irf = st.column("IsRefresh"), url = st.column("URL");
  if (url.enc != Enc::SDICT || url.width > 4) violated("URL is sdict with codes of <= 4 bytes");
  TS("open");

  auto finish = [&]() { fflush(stdout); _exit(0); };

  // ---- predicates as codes
  int64_t kcid = cid.find_code(cid_v);
  uint64_t dlo = dt.lower_code(d1), dhi = dt.upper_code(d2);
  int64_t kdch = dch.find_code((int64_t)0), kirf = irf.find_code((int64_t)0);
  if (kcid < 0 || dlo >= dhi || kdch < 0 || kirf < 0 || nrows == 0) finish();
  int64_t ec = url.fact_i64("empty_code");
  uint64_t emp = ec >= 0 ? (uint64_t)ec : ~(uint64_t)0;
  const uint64_t dspan = dhi - dlo;
  const bool date_all = dlo == 0 && dhi >= dt.ncodes;

  // ---- row range
  uint64_t r0 = 0, r1 = nrows;
  bool check_cid = true, check_date = !date_all;
  bool cid_sorted = cid.sorted();
  std::string_view sk = st.has_fact("sort_key") ? st.fact("sort_key") : std::string_view();
  bool date_clustered = cid_sorted && (sk == "CounterID,EventDate" || sk.rfind("CounterID,EventDate,", 0) == 0);
#ifdef H4_TEST_NOSORT  // tests of the general paths only
  if (H4_TEST_NOSORT == 1) cid_sorted = false;
  date_clustered = false;
#endif
  if (cid_sorted) {
    // zone maps narrow the binary search to one zone; codes are non-decreasing (fact sorted=1)
    const uint64_t zr = cid.zone_rows, nz = cid.nzones, k = (uint64_t)kcid;
    uint64_t zlo = 0, zhi = nz;  // first zone with zone_max >= k
    while (zlo < zhi) { uint64_t m = (zlo + zhi) / 2; if (cid.zone_max(m) < k) zlo = m + 1; else zhi = m; }
    uint64_t z1 = zlo, z2 = zlo, h = nz;  // first zone with zone_max > k
    while (z2 < h) { uint64_t m = (z2 + h) / 2; if (cid.zone_max(m) <= k) z2 = m + 1; else h = m; }
    if (z1 >= nz) finish();
    cid.visit_codes([&](auto* c) {
      using T = std::remove_pointer_t<decltype(c)>;
      uint64_t a = z1 * zr, b = std::min(nrows, (z1 + 1) * zr);
      r0 = std::lower_bound(c + a, c + b, (T)k) - c;
      if (z2 >= nz) r1 = nrows;
      else { a = z2 * zr; b = std::min(nrows, (z2 + 1) * zr); r1 = std::upper_bound(c + a, c + b, (T)k) - c; }
    });
    check_cid = false;
    if (r0 >= r1) finish();
    if (date_clustered && check_date) {
      dt.visit_codes([&](auto* c) {
        using T = std::remove_pointer_t<decltype(c)>;
        // dlo < ncodes <= 2^(8w) so (T)dlo is exact; dhi may equal 2^(8w): handle as "to the end"
        uint64_t a = std::lower_bound(c + r0, c + r1, (T)dlo) - c;
        uint64_t b = dhi >= dt.ncodes ? r1 : (uint64_t)(std::lower_bound(c + a, c + r1, (T)dhi) - c);
        r0 = a; r1 = b;
      });
      check_date = false;
      if (r0 >= r1) finish();
    }
  }
#ifdef H4_TEST_SCALE  // timing experiments only: whole table (no CounterID filter), each row counted REP times
  r0 = 0; r1 = nrows; check_cid = false;
  constexpr uint64_t REP = H4_TEST_SCALE;
#else
  constexpr uint64_t REP = 1;
#endif
  const uint64_t nrange = (r1 - r0) * REP;
  TS("range");

  // ---- per-block filter: emits the URL codes of qualifying rows of [r, r+n) into out, returns their number
  if (url.ncodes >= ((uint64_t)1 << 32)) violated("URL ncodes < 2^32");
  const uint32_t emp32 = ec >= 0 ? (uint32_t)ec : 0xFFFFFFFFu;  // no code equals 0xFFFFFFFF (ncodes < 2^32)
#ifdef __AVX512BW__
  const bool fused = !check_cid && !check_date && dch.width <= 1 && irf.width <= 1 && (url.width == 4 || url.width == 2);
#else
  const bool fused = false;
#endif
  auto filter_block = [&](uint64_t r, int n, uint8_t* m, uint32_t* out) -> uint32_t {
#ifdef __AVX512BW__
    if (fused) {
      const uint8_t* A = (const uint8_t*)dch.codes(); const uint8_t* B = (const uint8_t*)irf.codes();
      if (url.width == 4) return k_fused<uint32_t>(A, B, (const uint32_t*)url.codes(), r, n, (uint8_t)kdch, (uint8_t)kirf, emp32, out);
      return k_fused<uint16_t>(A, B, (const uint16_t*)url.codes(), r, n, (uint8_t)kdch, (uint8_t)kirf, emp32, out);
    }
#endif
    dch.visit_codes([&](auto* c) { k_eq<std::remove_pointer_t<decltype(c)>, true>(c, r, n, (uint64_t)kdch, m); });
    irf.visit_codes([&](auto* c) { k_eq<std::remove_pointer_t<decltype(c)>, false>(c, r, n, (uint64_t)kirf, m); });
    if (check_cid) cid.visit_codes([&](auto* c) { k_eq<std::remove_pointer_t<decltype(c)>, false>(c, r, n, (uint64_t)kcid, m); });
    if (check_date) dt.visit_codes([&](auto* c) { k_range(c, r, n, dlo, dspan, m); });
    return url.visit_codes([&](auto* c) { return k_emit(c, r, n, emp, m, out); });
  };
  const uint64_t U = url.ncodes;
  int T = (int)std::min<uint64_t>((uint64_t)nthreads, std::max<uint64_t>(1, nrange / ROWS_PER_THREAD));
  std::vector<TopK> tops(T);

#ifndef H4_FORCE_MT
  if (T == 1) {
#else
  if (false) {
#endif
    // ================= single thread: dense 8-bit counters over the whole URL code space (lazily
    // zero-faulted: only pages actually hit are touched; 4096 codes per page). A counter that wraps adds
    // 1 to a 32-bit overflow counter (also lazily faulted, touched only for codes with >= 256 rows).
    // Flags per page record which pages were touched so the harvest never reads untouched pages.
    uint8_t* c8 = lazy_zero<uint8_t>(U + 4096);
    uint32_t* ovf = nullptr;
    std::vector<uint8_t> t8((U >> 12) + 1, 0), tov((U >> 10) + 1, 0);
    alignas(64) uint8_t m[BLK];
    alignas(64) uint32_t buf[BLK + 64];
    for (uint64_t rep = 0; rep < REP; rep++)
    for (uint64_t r = r0; r < r1; r += BLK) {
      int n = (int)std::min<uint64_t>(BLK, r1 - r);
      uint32_t k = filter_block(r, n, m, buf);
      for (uint32_t j = 0; j < k; j++) {
        uint32_t c = buf[j];
        uint8_t v = ++c8[c];
        t8[c >> 12] = 1;
        if (__builtin_expect(v == 0, 0)) {
          if (!ovf) ovf = lazy_zero<uint32_t>(U + 1024);
          ovf[c]++; tov[c >> 10] = 1;
        }
      }
    }
    TS("phase1");
    TopK& top = tops[0];
    // codes with >= 256 rows: full count = 256 * ovf + c8
    if (ovf)
      for (uint64_t pg = 0; pg < tov.size(); pg++) {
        if (!tov[pg]) continue;
        uint64_t c0 = pg << 10, c1 = std::min<uint64_t>(U, c0 + 1024);
        for (uint64_t c = c0; c < c1; c++) if (ovf[c]) top.push({(uint64_t)ovf[c] * 256 + c8[c], (uint32_t)c});
      }
    TS("harvest1");
    // codes with < 256 rows (count = c8); skipped entirely once the 10th best count exceeds 255
    if (!(top.n == K && top.v[K - 1].cnt > 255))
      for (uint64_t pg = 0; pg < t8.size(); pg++) {
        if (!t8[pg]) continue;
        uint64_t c0 = pg << 12, c1 = std::min<uint64_t>(U, c0 + 4096);
        const uint8_t* q = c8 + c0;
        for (uint64_t i = 0; i < c1 - c0; i += 64) {
          uint64_t thr = top.n < K ? 1 : top.v[K - 1].cnt;  // a candidate needs count >= thr
          if (thr > 255) break;
          uint64_t mk;
#ifdef __AVX512BW__
          mk = _mm512_cmpge_epu8_mask(_mm512_loadu_si512((const void*)(q + i)), _mm512_set1_epi8((char)thr));
#else
          mk = 0;
          for (int b = 0; b < 64; b++) mk |= (uint64_t)(q[i + b] >= thr) << b;
#endif
          if (c1 - c0 - i < 64) mk &= ((uint64_t)1 << (c1 - c0 - i)) - 1;  // stay inside [c0, c1)
          while (mk) {
            int b = __builtin_ctzll(mk); mk &= mk - 1;
            uint64_t c = c0 + i + b;
            if (ovf && tov[c >> 10] && ovf[c]) continue;  // already counted above
            top.push({q[i + b], (uint32_t)c});
          }
        }
      }
  } else {
    // ================= several threads. Phase 1: every thread filters morsels of the range twice: pass A
    // counts qualifying rows per partition (partition = URL code >> shift), pass B scatters the 16-bit
    // offsets (code & (PW-1)) into its own partition-ordered buffer (2 bytes per qualifying row).
    // Phase 2: partitions (slices of PW codes) are taken dynamically; one thread counts a partition from
    // all threads' buffers in a small dense array and harvests its top-k (resetting the array).
    int bits = ceil_log2(std::max<uint64_t>(U, 2));
    int tb = ceil_log2((uint64_t)T * 4);
    int shift = std::max(0, std::min(14, bits - tb));
    const uint64_t PW = (uint64_t)1 << shift;
    const uint64_t P = (U + PW - 1) >> shift;
    const uint64_t MORSEL = 16384;
    const uint64_t nm1 = (r1 - r0 + MORSEL - 1) / MORSEL, nmorsels = nm1 * REP;
    // One lazily-faulted arena for everything the threads use (no malloc inside threads); only pages
    // actually written get faulted. Per thread: partition counts/offsets, morsel list, dense counters and
    // its stack. The 16-bit code buffers come from a second region (see partbase).
    auto rup = [](uint64_t x, uint64_t a) { return (x + a - 1) / a * a; };
    const uint64_t sz_off = rup((P + 1) * 16 + 4 * (P + 1) * 4 + 64, 4096), sz_ml = rup(nmorsels * 4 + 64, 4096),
                   sz_dense = rup(PW * 4 + 64, 4096), sz_stack = 256 << 10;
    const uint64_t per = rup(sz_off + sz_ml + sz_dense + sz_stack, 65536);
    char* arena = lazy_zero<char>(per * T + 65536);
    // 16-bit code buffers: carved after pass A (exact sizes known) from one shared region of nrange*2 bytes
    char* partbase = lazy_zero<char>(nrange * 2 + (uint64_t)T * 128 + 4096);
    std::atomic<uint64_t> part_bump{0};
    arena = (char*)rup((uint64_t)arena, 65536);
    struct Local { uint64_t *off, *pos; uint32_t* h4; uint32_t* ml; uint16_t* part; uint32_t* dense; char* stack; };
    std::vector<Local> loc(T);
    for (int t = 0; t < T; t++) {
      char* q = arena + per * t;
      Local& L = loc[t];
      L.off = (uint64_t*)q; L.pos = L.off + (P + 1); L.h4 = (uint32_t*)(L.pos + (P + 1)); q += sz_off;
      L.ml = (uint32_t*)q; q += sz_ml;
      L.dense = (uint32_t*)q; q += sz_dense;
      L.stack = q;
    }
    std::atomic<uint64_t> next_morsel{0}, next_part{0};
    std::atomic<int> done{0};
    Spin bar;
    std::function<void(int)> worker = [&](int t) {
      Local& L = loc[t];
      TT(t, 0);
      alignas(64) uint8_t m[BLK];
      alignas(64) uint32_t buf[BLK + 64];
      uint64_t* o = L.off;  // lazily zeroed: all 0 initially; o[p+1] counts partition p
      uint32_t *h0 = L.h4, *h1 = h0 + (P + 1), *h2 = h1 + (P + 1), *h3 = h2 + (P + 1);  // 4 copies: no store-forwarding chains
      uint64_t nml = 0;
      // pass A: take morsels, count per partition
      for (;;) {
        uint64_t mo = next_morsel.fetch_add(1, std::memory_order_relaxed);
        if (mo >= nmorsels) break;
        L.ml[nml++] = (uint32_t)mo;
        uint64_t a = r0 + (mo % nm1) * MORSEL, b = std::min(r1, a + MORSEL);
        for (uint64_t r = a; r < b; r += BLK) {
          uint32_t k = filter_block(r, (int)std::min<uint64_t>(BLK, b - r), m, buf);
          uint32_t j = 0;
          for (; j + 4 <= k; j += 4) { h0[buf[j] >> shift]++; h1[buf[j + 1] >> shift]++; h2[buf[j + 2] >> shift]++; h3[buf[j + 3] >> shift]++; }
          for (; j < k; j++) h0[buf[j] >> shift]++;
        }
      }
      for (uint64_t p = 0; p < P; p++) { o[p + 1] = o[p] + h0[p] + h1[p] + h2[p] + h3[p]; L.pos[p] = o[p]; }
      // pass B: same morsels again, scatter 16-bit offsets
      uint64_t* pos = L.pos;
      L.part = (uint16_t*)(partbase + part_bump.fetch_add(rup(o[P] * 2 + 64, 64), std::memory_order_relaxed));
      uint16_t* part = L.part;
      const uint32_t msk = (uint32_t)(PW - 1);
      for (uint64_t i = 0; i < nml; i++) {
        uint64_t mo = L.ml[i];
        uint64_t a = r0 + (mo % nm1) * MORSEL, b = std::min(r1, a + MORSEL);
        for (uint64_t r = a; r < b; r += BLK) {
          uint32_t k = filter_block(r, (int)std::min<uint64_t>(BLK, b - r), m, buf);
          for (uint32_t j = 0; j < k; j++) { uint32_t c = buf[j]; part[pos[c >> shift]++] = (uint16_t)(c & msk); }
        }
      }
      if (t == 0) TS("phase1");
      TT(t, 1);
      bar.wait(T);
      TT(t, 2);
      // phase 2
      uint32_t* D = L.dense;  // lazily zeroed, kept all-zero between partitions
      TopK& top = tops[t];
      for (;;) {
        uint64_t p = next_part.fetch_add(1, std::memory_order_relaxed);
        if (p >= P) break;
        uint64_t tot = 0;
        for (int s = 0; s < T; s++) tot += loc[s].off[p + 1] - loc[s].off[p];
        if (tot == 0) continue;
        for (int s = 0; s < T; s++) {
          const uint16_t* q = loc[s].part;
          for (uint64_t i = loc[s].off[p], e = loc[s].off[p + 1]; i < e; i++) D[q[i]]++;
        }
        const uint64_t cb = p << shift;
#ifdef __AVX512BW__
        if (tot * 4 >= PW && PW >= 16) {  // dense partition: scan the counters (and zero them)
          alignas(64) uint32_t cv[16];
          for (uint64_t i = 0; i < PW; i += 16) {
            __m512i v = _mm512_loadu_si512((const void*)(D + i));
            if (!_mm512_test_epi32_mask(v, v)) continue;
            _mm512_storeu_si512((void*)(D + i), _mm512_setzero_si512());
            uint64_t thr = top.n < K ? 1 : top.v[K - 1].cnt;  // a candidate needs count >= thr
            if (thr > 0xFFFFFFFFu) continue;
            __mmask16 mk = _mm512_cmpge_epu32_mask(v, _mm512_set1_epi32((int)(uint32_t)thr));
            if (!mk) continue;
            _mm512_store_si512((void*)cv, v);
            while (mk) { int b = __builtin_ctz(mk); mk &= mk - 1; top.push({cv[b], (uint32_t)(cb + i + b)}); }
          }
          continue;
        }
#endif
        for (int s = 0; s < T; s++) {
          const uint16_t* q = loc[s].part;
          for (uint64_t i = loc[s].off[p], e = loc[s].off[p + 1]; i < e; i++) {
            uint32_t x = D[q[i]];
            if (x) { if (top.may_enter(x)) top.push({x, (uint32_t)(cb + q[i])}); D[q[i]] = 0; }
          }
        }
      }
      TT(t, 3);
      done.fetch_add(1, std::memory_order_release);
    };
    // Tree-shaped thread start (each thread starts half of its remaining range), stacks from the arena.
    // Threads are never joined: the main thread waits for `done` and the process ends with _exit.
    struct Spawn { int lo, hi; };
    std::vector<Spawn> sp(T);
    struct Env { std::function<void(int)>* w; std::vector<Spawn>* sp; std::vector<Local>* loc; };
    static Env env;
    env = Env{&worker, &sp, &loc};
    struct Run {
      static void range(int lo, int hi) {
        while (hi - lo > 1) {
          int mid = (lo + hi) / 2;
          (*env.sp)[mid] = Spawn{mid, hi};
          pthread_attr_t at; pthread_attr_init(&at);
          pthread_attr_setstack(&at, (*env.loc)[mid].stack, 256 << 10);
          pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
          pthread_t th;
          if (pthread_create(&th, &at, entry, &(*env.sp)[mid]) != 0) die("pthread_create failed");
          pthread_attr_destroy(&at);
          hi = mid;
        }
        (*env.w)(lo);
      }
      static void* entry(void* a) { Spawn* s = (Spawn*)a; range(s->lo, s->hi); return nullptr; }
    };
    Run::range(0, T);
    {
      int spins = 0;
      while (done.load(std::memory_order_acquire) < T) { if (++spins < 2000) _mm_pause(); else sched_yield(); }
    }
  }

  TS("phase2");
#ifdef H4_TIMING
  if (T > 1) for (int t = 0; t < T; t++) fprintf(stderr, "  t%-2d start %7.1f p1end %7.1f barrier %7.1f p2end %7.1f\n", t, g_ts[t][0], g_ts[t][1], g_ts[t][2], g_ts[t][3]);
#endif
  TopK top;
  for (int t = 0; t < T; t++) for (int i = 0; i < tops[t].n; i++) top.push(tops[t].v[i]);

  // ---- output: decode only the result strings (each block only up to the wanted entry)
  // Canonical Huffman decode table, same content as StrDict::build_table() (codes assigned by increasing
  // length, then byte value; entry = (byte << 4) | length for every 12-bit window starting with the code).
  static uint16_t htab[4096];
  if (top.n) {
    const uint8_t* hl = url.sd.huff_len;
    uint32_t cntl[13] = {0}, start[14] = {0};
    for (int x = 0; x < 256; x++) if (hl[x] >= 1 && hl[x] <= 12) cntl[hl[x]]++;
    for (int l = 1; l <= 12; l++) start[l + 1] = start[l] + cntl[l];
    uint8_t order[256]; uint32_t fillp[14];
    memcpy(fillp, start, sizeof fillp);
    for (int x = 0; x < 256; x++) if (hl[x] >= 1 && hl[x] <= 12) order[fillp[hl[x]]++] = (uint8_t)x;
    uint32_t next = 0, idx = 0;
    for (int l = 1; l <= 12; l++) {
      next <<= 1;
      for (uint32_t j = start[l]; j < start[l + 1]; j++, idx++) {
        uint32_t lo = next << (12 - l), hi = (next + 1) << (12 - l);
        if (hi > 4096) { hi = 4096; }  // over-full code (invalid store): store.h would write out of range; stay safe
        if (lo < hi) std::fill(htab + lo, htab + hi, (uint16_t)((order[idx] << 4) | l));
        next++;
      }
    }
  }
  TS("hufftable");
  const StrDict& d = url.str_dict();
  std::vector<char> sbuf(4096);
  std::string line;
  for (int i = 0; i < top.n; i++) {
    uint64_t want = top.v[i].code;
    uint32_t pre[256], suf[256], cnt;
    const uint8_t* bs = d.block_header(want / d.block, pre, suf, cnt);
    uint32_t kw = (uint32_t)(want % d.block);
    uint64_t pos = 0; size_t len = 0;
    for (uint32_t k = 0; k <= kw; k++) {
      size_t need = (size_t)pre[k] + suf[k] + 64;
      if (sbuf.size() < need) sbuf.resize(need * 2);
      huff_fast(htab, bs, pos, sbuf.data() + pre[k], suf[k]);
      len = (size_t)pre[k] + suf[k];
    }
    line.clear();
    const char* s = sbuf.data();
    for (size_t j = 0; j < len; j++) {
      char ch = s[j];
      if (ch == '\\') line += "\\\\";
      else if (ch == '\t') line += "\\t";
      else if (ch == '\n') line += "\\n";
      else line += ch;
    }
    line += '\t';
    line += std::to_string(top.v[i].cnt);
    line += '\n';
    fwrite(line.data(), 1, line.size(), stdout);
  }
  TS("output");
  finish();
}
