// h3: SELECT SearchPhrase, min(URL) AS first_url, count(*) AS hits FROM hits
//     WHERE contains(URL, $1) AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY hits DESC, SearchPhrase LIMIT 10
//
// Plan (details in REPORT.md). Everything works on dictionary codes; strings are decoded only for the
// URL dictionary entries that can matter and for the <= 10 output rows.
//  P1 rows  : rows with SearchPhrase <> '' (code >= sp_lo) -> compacted (sp,url) code pairs per morsel;
//             their URL codes are marked in needed[].
//  P2 dict  : only URL-dictionary blocks holding a needed code are decoded, and only up to their last
//             needed entry; Huffman decoding uses a multi-symbol table and 3 interleaved blocks;
//             contains() is evaluated once per distinct URL, incrementally over the front-coded prefix.
//             needed[c] := 1 iff URL c contains $1.
//  P3 pairs : matching pairs kept and counted per (morsel, partition of SearchPhrase codes) ...
//  P4       : ... and scattered into partitions.
//  P5 agg   : per partition: count / min URL code in flat code-indexed arrays, local top 10.
//  Output   : merge the top-10 lists, decode 10 SearchPhrase strings and their min URL.
// Phases are separated by work-completion counters (not thread barriers), so threads that start late
// (thread creation is slow) or get preempted do not hold the others up; work is handed out dynamically.
#include "/path/to/AgentDB/ProbeExp/b4_hits/published/store.h"
#include <immintrin.h>
#include <x86intrin.h>
#include <linux/futex.h>
#include <pthread.h>
#include <sys/syscall.h>
#include <atomic>
#include <chrono>
#include <cstdlib>

#ifdef PROF
static double now_ms() { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static double T0;
static double TM[256][8];
#define TREC(i) do { if (t < 256) TM[t][i] = now_ms() - T0; } while (0)
#define MARK(x) fprintf(stderr, "%-10s %.3f ms\n", x, now_ms() - T0)
#else
#define TREC(i)
#define MARK(x)
#endif

namespace {

[[noreturn]] void violated(const char* what) {
  fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
  fflush(stderr);
  _exit(3);
}

// ---------------------------------------------------------------- phases
// A phase = `total` work units handed out by `next`; when the last unit is completed, an optional
// callback runs and `flag` is raised. Waiters spin (~0.5 ms) and then sleep on a futex.
struct Phase {
  alignas(64) std::atomic<uint64_t> next{0};
  alignas(64) std::atomic<uint64_t> done{0};
  alignas(64) std::atomic<int> flag{0};
  std::atomic<int> sleepers{0};
  uint64_t total = 0;
  static constexpr uint64_t SPIN_TICKS = 2000000;  // TSC ticks
  void init(uint64_t n) { total = n; if (n == 0) flag.store(1); }
  bool grab(uint64_t& u) { u = next.fetch_add(1, std::memory_order_relaxed); return u < total; }
  template <class F> void complete(uint64_t n, F&& on_last) {
    if (!n) return;
    if (done.fetch_add(n, std::memory_order_acq_rel) + n == total) {
      on_last();
      flag.store(1, std::memory_order_seq_cst);
      if (sleepers.load(std::memory_order_seq_cst))
        syscall(SYS_futex, (int*)&flag, FUTEX_WAKE_PRIVATE, INT32_MAX, nullptr, nullptr, 0);
    }
  }
  void complete(uint64_t n) { complete(n, [] {}); }
  void wait() {
    if (flag.load(std::memory_order_acquire)) return;
    uint64_t t0 = __rdtsc();
    for (;;) {
      for (int i = 0; i < 16; i++) {
        if (flag.load(std::memory_order_acquire)) return;
        _mm_pause();
      }
      if (__rdtsc() - t0 > SPIN_TICKS) break;
    }
    sleepers.fetch_add(1, std::memory_order_seq_cst);
    while (!flag.load(std::memory_order_seq_cst))
      syscall(SYS_futex, (int*)&flag, FUTEX_WAIT_PRIVATE, 0, nullptr, nullptr, 0);
  }
};

// ---------------------------------------------------------------- Huffman multi-symbol table
// The store's canonical code (<= 12 bits/byte, MSB-first) decoded with one 12-bit lookup that yields
// up to 3 bytes. Entry: bits 0-23 = the bytes (first byte lowest), bits 24-25 = bytes produced (1..3),
// bits 26-29 = bits consumed (<= 12). The entry is stored as is (4 bytes) and the output advances by n.
struct HuffTab {
  uint32_t t[4096];
  void build(const uint8_t* len) {
    uint8_t sym[4096], sl[4096];
    memset(sl, 0, sizeof sl);
    memset(sym, 0, sizeof sym);
    uint32_t next = 0;
    for (int l = 1; l <= 12; l++) {
      next <<= 1;
      for (int s = 0; s < 256; s++)
        if (len[s] == l) {
          uint32_t lo = next << (12 - l), hi = (next + 1) << (12 - l);
          if (hi > 4096) violated("URL Huffman code lengths are not a prefix code");
          for (uint32_t k = lo; k < hi; k++) { sym[k] = (uint8_t)s; sl[k] = (uint8_t)l; }
          next++;
        }
    }
    for (uint32_t i = 0; i < 4096; i++) {
      uint32_t l1 = sl[i];
      if (!l1) { t[i] = (1u << 24) | (12u << 26); continue; }  // not a code word: unreachable on valid data
      uint32_t tot = l1, n = 1, syms = sym[i];
      uint32_t j = (i << tot) & 0xFFF;
      if (sl[j] && tot + sl[j] <= 12) {
        syms |= (uint32_t)sym[j] << 8; n = 2; tot += sl[j];
        j = (i << tot) & 0xFFF;
        if (sl[j] && tot + sl[j] <= 12) { syms |= (uint32_t)sym[j] << 16; n = 3; tot += sl[j]; }
      }
      t[i] = syms | (n << 24) | (tot << 26);
    }
  }
};

static inline uint64_t load_be64(const uint8_t* p) {
  uint64_t w;
  memcpy(&w, p, 8);
  return __builtin_bswap64(w);
}

// One job = decode the Huffman-coded body of one block from absolute bit position bp of the dictionary
// data into [o, e). The decoder may write up to 16 bytes past e and read <= 8 bytes past the body.
struct Job { uint64_t bp; char* o; char* e; };

// 4 table lookups (<= 48 bits; a 64-bit window always holds >= 57 valid bits).
#define HROUND(BP, OO)                                                                     \
  {                                                                                        \
    uint64_t w_ = load_be64(D + (BP >> 3)) << (BP & 7);                                    \
    uint32_t e_, c_, u_;                                                                   \
    e_ = T[w_ >> 52]; memcpy(OO, &e_, 4); OO += (e_ >> 24) & 3; c_ = e_ >> 26; w_ <<= c_; u_ = c_;  \
    e_ = T[w_ >> 52]; memcpy(OO, &e_, 4); OO += (e_ >> 24) & 3; c_ = e_ >> 26; w_ <<= c_; u_ += c_; \
    e_ = T[w_ >> 52]; memcpy(OO, &e_, 4); OO += (e_ >> 24) & 3; c_ = e_ >> 26; w_ <<= c_; u_ += c_; \
    e_ = T[w_ >> 52]; memcpy(OO, &e_, 4); OO += (e_ >> 24) & 3; c_ = e_ >> 26; u_ += c_;            \
    BP += u_;                                                                              \
  }
#define LANE(BP, OO, EE)                                                    \
  if (OO < EE) { HROUND(BP, OO); any = true; }                              \
  else if (next < nj) { BP = jobs[next].bp; OO = jobs[next].o; EE = jobs[next].e; next++; any = true; }

// Decodes all jobs with 3 interleaved independent bit streams (the per-stream dependency chain
// table-lookup -> shift is the bottleneck, so independent streams overlap).
static void decode_jobs(const uint32_t* T, const uint8_t* D, const Job* jobs, int nj) {
  char dummy[64];
  uint64_t b0 = 0, b1 = 0, b2 = 0;
  char *o0 = dummy, *e0 = dummy, *o1 = dummy, *e1 = dummy, *o2 = dummy, *e2 = dummy;
  int next = 0;
  for (;;) {
    bool any = false;
    LANE(b0, o0, e0)
    LANE(b1, o1, e1)
    LANE(b2, o2, e2)
    if (!any) break;
  }
}

// ---------------------------------------------------------------- substring search (AVX-512BW)
struct Needle {
  const char* s;
  uint32_t m;
  __m512i first, last;
};
// End offset (start + m) of the first occurrence of the needle starting in p[s0 .. len-m], 0 if none.
// p must be readable up to len + 64 bytes.
static inline uint32_t find_first_end(const Needle& nd, const char* p, uint32_t s0, uint32_t len) {
  const uint32_t m = nd.m;
  if (len < m || s0 > len - m) return 0;
  const uint32_t last_start = len - m;
  for (uint32_t i = s0; i <= last_start; i += 64) {
    __m512i a = _mm512_loadu_si512((const void*)(p + i));
    __m512i b = _mm512_loadu_si512((const void*)(p + i + m - 1));
    uint64_t mask = _mm512_cmpeq_epi8_mask(a, nd.first) & _mm512_cmpeq_epi8_mask(b, nd.last);
    uint32_t rem = last_start - i + 1;
    if (rem < 64) mask &= (1ull << rem) - 1;
    while (mask) {
      uint32_t j = (uint32_t)__builtin_ctzll(mask);
      if (m <= 2 || memcmp(p + i + j + 1, nd.s + 1, m - 2) == 0) return i + j + m;
      mask &= mask - 1;
    }
  }
  return 0;
}

void put_escaped(std::string& out, std::string_view s) {
  for (char ch : s) {
    if (ch == '\\') out += "\\\\";
    else if (ch == '\t') out += "\\t";
    else if (ch == '\n') out += "\\n";
    else out += ch;
  }
}

struct Cand { uint32_t cnt, sp, url; };
static inline bool better(const Cand& a, const Cand& b) {  // ORDER BY hits DESC, SearchPhrase ASC
  return a.cnt != b.cnt ? a.cnt > b.cnt : a.sp < b.sp;
}
constexpr int K = 10;
struct TopK {
  Cand c[K];
  int n = 0;
  void add(const Cand& x) {
    if (n == K && !better(x, c[K - 1])) return;
    int i = n < K ? n++ : K - 1;
    while (i > 0 && better(x, c[i - 1])) { c[i] = c[i - 1]; i--; }
    c[i] = x;
  }
};

// ---------------------------------------------------------------- shared query state
constexpr uint64_t MORSEL = 16384;        // rows per morsel (multiple of 64)
constexpr uint64_t SLOT = MORSEL + 64;    // pair-slot stride (vector stores may write 16 entries past)
constexpr uint64_t BCHUNK = 16;           // dictionary blocks per work unit
constexpr double US_PER_THREAD = 550;     // see the thread-count choice in main()

// Growable scratch buffer; the initial space is a slice of one lazily-faulted mapping (no zeroing).
struct Buf {
  char* p = nullptr;
  size_t cap = 0;
  std::unique_ptr<char[]> own;
  char* ensure(size_t n) {
    if (n > cap) { own.reset(new char[n * 2]); p = own.get(); cap = n * 2; }
    return p;
  }
};
struct alignas(64) ThreadState {
  uint32_t *pre, *suf;   // BCHUNK * block header values
  Job* jobs;             // BCHUNK
  uint64_t *jblk, *joff; // block of job, offset of job output in sbuf
  uint32_t* jlast;
  Buf sbuf, cur;         // decoded suffixes of a chunk; current entry
  std::vector<char> gbuf;  // generic decoder scratch
  TopK top;
  void init(char* base, size_t bytes, uint32_t B) {
    char* p = base;
    auto take = [&](size_t n) { char* r = p; p += (n + 63) & ~(size_t)63; return r; };
    pre = (uint32_t*)take(BCHUNK * B * 4);
    suf = (uint32_t*)take(BCHUNK * B * 4);
    jobs = (Job*)take(BCHUNK * sizeof(Job));
    jblk = (uint64_t*)take(BCHUNK * 8);
    joff = (uint64_t*)take(BCHUNK * 8);
    jlast = (uint32_t*)take(BCHUNK * 4);
    size_t rest = bytes - (size_t)(p - base);
    sbuf.p = take(rest / 2); sbuf.cap = rest / 2 - 64;
    cur.p = take(rest / 4); cur.cap = rest / 4 - 64;
  }
};

struct Q {
  int T, P;
  uint64_t nrows, nmorsel;
  adb::Column url, sp;
  const adb::StrDict* ud;
  uint32_t sp_lo;
  uint64_t nblk, nchunk;
  uint32_t B;
  const HuffTab* ht;
  bool generic_decode;  // degenerate Huffman code: use store.h's decoder
  Needle nd;
  bool empty_needle;
  bool prefault;
  uint8_t* needed;     // per URL code (P1: on a qualifying row; after P2: and contains the needle)
  uint32_t* SPC;       // per morsel slot: compacted SearchPhrase codes
  uint32_t* URC;       // per morsel slot: compacted URL codes
  uint32_t* mcnt;      // pairs per morsel (P1), matching pairs per morsel (P3)
  uint32_t* pc;        // [nmorsel][P] matching pairs per morsel and partition
  uint64_t* po;        // [nmorsel][P] scatter offsets into G
  uint64_t* pstart;    // [P+1] partition starts in G
  uint64_t* G;         // scattered matching pairs (sp << 32 | url)
  uint32_t* cnt;       // per SearchPhrase code
  uint32_t* mnu;       // per SearchPhrase code: min URL code
  uint64_t pscale;     // partition of sp = (sp * pscale) >> 32
  Phase ph[5];
  std::vector<ThreadState> ts;
};
Q* q;

// ---------------------------------------------------------------- P1: rows -> pairs
template <class TU, class TS>
static void p1_morsel(const TU* uc, const TS* sc, uint64_t mo) {
  Q& Qr = *q;
  uint64_t r0 = mo * MORSEL, r1 = std::min(Qr.nrows, r0 + MORSEL);
  uint32_t* S = Qr.SPC + mo * SLOT;
  uint32_t* U = Qr.URC + mo * SLOT;
  uint32_t k = 0;
#ifdef TEST_SCALAR_P1
  if constexpr (false) {
#else
  if constexpr (sizeof(TU) == 4 && sizeof(TS) == 4) {
#endif
    const __m512i lo = _mm512_set1_epi32((int)Qr.sp_lo);
    for (uint64_t r = r0; r < r1; r += 16) {
      // reads up to 15 codes past nrows: arrays are followed by >= 64 zero bytes
      __m512i s = _mm512_loadu_si512((const void*)(sc + r));
      __m512i u = _mm512_loadu_si512((const void*)(uc + r));
      __mmask16 msk = _mm512_cmpge_epu32_mask(s, lo);
      if (r1 - r < 16) msk &= (__mmask16)((1u << (r1 - r)) - 1);
      _mm512_storeu_si512((void*)(S + k), _mm512_maskz_compress_epi32(msk, s));
      _mm512_storeu_si512((void*)(U + k), _mm512_maskz_compress_epi32(msk, u));
      k += (uint32_t)__builtin_popcount(msk);
    }
  } else {
    const uint32_t lo = Qr.sp_lo;
    for (uint64_t r = r0; r < r1; r++) {
      uint32_t s = sc[r];
      S[k] = s;
      U[k] = (uint32_t)uc[r];
      k += s >= lo;
    }
  }
  Qr.mcnt[mo] = k;
  uint8_t* nd = Qr.needed;
  for (uint32_t i = 0; i < k; i++) __atomic_store_n(&nd[U[i]], (uint8_t)1, __ATOMIC_RELAXED);
}

// ---------------------------------------------------------------- P2: URL dictionary
static void p2_chunk(ThreadState& me, uint64_t ch) {
  Q& Qr = *q;
  const adb::StrDict& ud = *Qr.ud;
  const uint32_t B = Qr.B;
  const uint8_t* D = ud.data;
  const Needle& nd = Qr.nd;
  uint8_t* needed = Qr.needed;
  uint64_t b0 = ch * BCHUNK, b1 = std::min(Qr.nblk, b0 + BCHUNK);
  int nj = 0;
  uint64_t soff = 0;
  uint32_t maxlen = 0;
  for (uint64_t b = b0; b < b1; b++) {
    uint64_t c0 = b * B;
    uint32_t cntb = (uint32_t)(std::min<uint64_t>(ud.n, c0 + B) - c0);
    uint8_t* nb = needed + c0;
    int last = -1;
    for (int k = (int)cntb - 1; k >= 0; k--)
      if (nb[k]) { last = k; break; }
    if (last < 0) continue;
    if (Qr.empty_needle) continue;  // contains(x, '') is true: keep needed[c] = 1
    if (Qr.generic_decode) {        // degenerate code table: store.h's reference decoder + memmem
      ud.decode_block(b, me.gbuf, [&](uint64_t c, const char* s, size_t l) {
        if (needed[c]) needed[c] = memmem(s, l, nd.s, nd.m) != nullptr;
      });
      continue;
    }
    uint32_t* pre = me.pre + (size_t)nj * B;
    uint32_t* suf = me.suf + (size_t)nj * B;
    const uint8_t* p = D + ud.boff[b];
    uint64_t total = 0;
    for (int k = 0; k <= last; k++) {
      pre[k] = k ? (uint32_t)adb::read_varint(p) : 0;
      suf[k] = (uint32_t)adb::read_varint(p);
      total += suf[k];
      if (pre[k] + suf[k] > maxlen) maxlen = pre[k] + suf[k];
    }
    for (uint32_t k = (uint32_t)last + 1; k < cntb; k++) { adb::read_varint(p); adb::read_varint(p); }
    me.jblk[nj] = b;
    me.jlast[nj] = (uint32_t)last;
    me.joff[nj] = soff;
    me.jobs[nj].bp = (uint64_t)(p - D) * 8;
    me.jobs[nj].o = (char*)(uintptr_t)soff;  // relocated below (sbuf may grow)
    me.jobs[nj].e = (char*)(uintptr_t)(soff + total);
    soff += total + 64;
    nj++;
  }
  if (!nj) return;
  char* sb = me.sbuf.ensure(soff + 64);
  char* cb = me.cur.ensure((size_t)maxlen + 192);
  for (int j = 0; j < nj; j++) {
    me.jobs[j].o = sb + (uintptr_t)me.jobs[j].o;
    me.jobs[j].e = sb + (uintptr_t)me.jobs[j].e;
  }
  decode_jobs(Qr.ht->t, D, me.jobs, nj);
  for (int j = 0; j < nj; j++) {
    const uint32_t* pre = me.pre + (size_t)j * B;
    const uint32_t* suf = me.suf + (size_t)j * B;
    uint8_t* nb = needed + me.jblk[j] * B;
    const char* s = sb + me.joff[j];
    const int last = (int)me.jlast[j];
    // Only needed entries are searched. If the previous entry was searched too, only the part of this
    // entry that is not shared with it (plus m-1 bytes of overlap) has to be searched: a match ending
    // inside the shared prefix exists iff the previous entry's first match ends there.
    uint32_t prev_end = 0;   // end of the first match in the previous entry (0 = none)
    bool prev_known = true;  // whether prev_end is valid
    for (int k = 0; k <= last; k++) {
      uint32_t pl = pre[k], len = pl + suf[k];
      memcpy(cb + pl, s, suf[k]);
      s += suf[k];
      if (!nb[k]) { prev_known = false; continue; }
      uint32_t e;
      if (!prev_known) e = find_first_end(nd, cb, 0, len);
      else if (prev_end && prev_end <= pl) e = prev_end;
      else e = find_first_end(nd, cb, pl >= nd.m ? pl - nd.m + 1 : 0, len);
      prev_end = e;
      prev_known = true;
      nb[k] = e ? 1 : 0;
    }
  }
}

// ---------------------------------------------------------------- per-thread driver
static void work(int t) {
  Q& Qr = *q;
  ThreadState& me = Qr.ts[t];
  const int P = Qr.P;
  uint64_t u, n;
  TREC(0);
  // P1
  n = 0;
  Qr.url.visit_codes([&](auto* uc) {
    Qr.sp.visit_codes([&](auto* sc) {
      while (Qr.ph[0].grab(u)) { p1_morsel(uc, sc, u); n++; }
    });
  });
  Qr.ph[0].complete(n);
  TREC(1);
  if (Qr.prefault) {  // map this thread's slice of the URL dictionary while P1 completes
                      // (contiguous slices: few faults on the same 64 KB windows in P2)
    const uint8_t* D = Qr.ud->data;
    uint64_t nb = Qr.ud->boff[Qr.nblk];
    uint64_t a = nb * t / Qr.T, e = nb * (t + 1) / Qr.T;
    uint8_t acc = 0;
    for (uint64_t i = a; i < e; i += 4096) acc ^= *(const volatile uint8_t*)(D + i);
    (void)acc;
  }
  Qr.ph[0].wait();
  // P2
  n = 0;
  while (Qr.ph[1].grab(u)) { p2_chunk(me, u); n++; }
  Qr.ph[1].complete(n);
  TREC(2);
  Qr.ph[1].wait();
  // P3: keep matching pairs (in place), count per (morsel, partition); the last one computes offsets.
  n = 0;
  while (Qr.ph[2].grab(u)) {
    uint32_t* S = Qr.SPC + u * SLOT;
    uint32_t* U = Qr.URC + u * SLOT;
    uint32_t* pc = Qr.pc + u * P;
    const uint8_t* nd = Qr.needed;
    uint32_t m = Qr.mcnt[u], k = 0;
    for (uint32_t i = 0; i < m; i++) {
      uint32_t s = S[i], v = U[i];
      S[k] = s;
      U[k] = v;
      k += nd[v];
    }
    Qr.mcnt[u] = k;
    for (uint32_t i = 0; i < k; i++) pc[(S[i] * Qr.pscale) >> 32]++;
    n++;
  }
  Qr.ph[2].complete(n, [&] {
    uint64_t run = 0;
    for (int p = 0; p < P; p++) {
      Qr.pstart[p] = run;
      for (uint64_t mo = 0; mo < Qr.nmorsel; mo++) {
        Qr.po[mo * P + p] = run;
        run += Qr.pc[mo * P + p];
      }
    }
    Qr.pstart[P] = run;
  });
  TREC(3);
  Qr.ph[2].wait();
  // P4: scatter into partitions
  n = 0;
  while (Qr.ph[3].grab(u)) {
    const uint32_t* S = Qr.SPC + u * SLOT;
    const uint32_t* U = Qr.URC + u * SLOT;
    uint64_t* po = Qr.po + u * P;
    uint32_t k = Qr.mcnt[u];
    for (uint32_t i = 0; i < k; i++) {
      uint32_t s = S[i];
      Qr.G[po[(s * Qr.pscale) >> 32]++] = ((uint64_t)s << 32) | U[i];
    }
    n++;
  }
  Qr.ph[3].complete(n);
  TREC(4);
  Qr.ph[3].wait();
  // P5: aggregate partitions
  n = 0;
  while (Qr.ph[4].grab(u)) {
    uint64_t g0 = Qr.pstart[u], g1 = Qr.pstart[u + 1];
    uint32_t* cnt = Qr.cnt;
    uint32_t* mnu = Qr.mnu;
    const uint64_t* G = Qr.G;
    for (uint64_t i = g0; i < g1; i++) {
      uint64_t x = G[i];
      uint32_t k = (uint32_t)(x >> 32), v = (uint32_t)x;
      if (cnt[k]++ == 0 || v < mnu[k]) mnu[k] = v;
    }
    for (uint64_t i = g0; i < g1; i++) {
      uint32_t k = (uint32_t)(G[i] >> 32);
      if (cnt[k]) { me.top.add(Cand{cnt[k], k, mnu[k]}); cnt[k] = 0; }
    }
    n++;
  }
  Qr.ph[4].complete(n);
  TREC(5);
}

// Thread tree: the caller is thread t and covers [t, t+span); children are spawned before working.
struct Spawn { int t, span; };
static void* thread_main(void* arg);
static void launch(int t, int span) {
  while (span > 1) {
    int h = span / 2;
    Spawn* s = new Spawn{t + span - h, h};
    pthread_t th;
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    pthread_attr_setstacksize(&at, 1 << 20);
    if (pthread_create(&th, &at, thread_main, s) != 0) { fprintf(stderr, "pthread_create failed\n"); _exit(1); }
    pthread_attr_destroy(&at);
    span -= h;
  }
  work(t);
}
static void* thread_main(void* arg) {
  Spawn s = *(Spawn*)arg;
  delete (Spawn*)arg;
  launch(s.t, s.span);
  return nullptr;
}

}  // namespace

int main(int argc, char** argv) {
#ifdef PROF
  T0 = now_ms();
#endif
  if (argc != 4) {
    fprintf(stderr, "usage: %s <store_dir> <num_threads> <url_substring>\n", argv[0]);
    return 2;
  }
  const int T_arg = std::max(1, std::min(1024, atoi(argv[2])));
  const std::string needle_s = argv[3];

  q = new Q;
  Q& Qr = *q;
  adb::Store st = adb::Store::open(argv[1]);
  Qr.url = st.column("URL");
  Qr.sp = st.column("SearchPhrase");
  const adb::Column& url = Qr.url;
  const adb::Column& sp = Qr.sp;
  if (url.enc != adb::Enc::SDICT || sp.enc != adb::Enc::SDICT) violated("URL/SearchPhrase not sdict");
  if (url.width > 4 || sp.width > 4 || url.ncodes > 0xFFFFFFF0ull || sp.ncodes > 0xFFFFFFF0ull)
    violated("string code space exceeds 32 bits");
  const uint64_t nrows = st.nrows();
  // SearchPhrase <> '': '' is the smallest string, so it is code 0 when present (fact empty_code 0 / -1).
  const int64_t sp_empty = sp.fact_i64("empty_code");
  if (sp_empty != 0 && sp_empty != -1) violated("SearchPhrase empty_code not in {0,-1}");
  Qr.sp_lo = sp_empty == 0 ? 1 : 0;
  if (nrows == 0 || sp.ncodes <= Qr.sp_lo || url.ncodes == 0) { fflush(stdout); _exit(0); }

  Qr.ud = &url.str_dict();
  const uint8_t* hl = Qr.ud->huff_len;
  int ncoded = 0;
  for (int s = 0; s < 256; s++) {
    if (hl[s] > 12) violated("URL Huffman code length > 12");
    ncoded += hl[s] != 0;
  }
  Qr.generic_decode = ncoded < 2;
#ifdef TEST_GENERIC
  Qr.generic_decode = true;
#endif
  Qr.nd.s = needle_s.data();
  Qr.nd.m = (uint32_t)needle_s.size();
  Qr.empty_needle = Qr.nd.m == 0;  // outside the declared domain; kept correct anyway
  // A byte without a Huffman code word never occurs in any URL (every byte of every dictionary string
  // is coded in some block body), so a needle containing it matches no row: empty result.
  if (!Qr.generic_decode)
    for (unsigned char ch : needle_s)
      if (hl[ch] == 0) { fflush(stdout); _exit(0); }
  if (!Qr.empty_needle) {
    Qr.nd.first = _mm512_set1_epi8(needle_s[0]);
    Qr.nd.last = _mm512_set1_epi8(needle_s[Qr.nd.m - 1]);
  }

  // Threads actually used: thread start-up costs ~10-20 us per thread and extra threads only pay off
  // when there is enough work. Work estimate (single-thread us): ~1 ns per row (P1) + ~0.4 ns per byte
  // of compressed URL dictionary (P2, upper bound: only blocks holding needed codes are decoded).
  const double work_us = (double)nrows * 1e-3 + (double)Qr.ud->boff[Qr.ud->nblocks()] * 4e-4;
  int T = std::max(1, std::min(T_arg, (int)(work_us / US_PER_THREAD)));
#ifdef PROF
  if (getenv("H3_TEFF")) T = std::min(T_arg, atoi(getenv("H3_TEFF")));
#endif
  Qr.T = T;
  Qr.P = T;
  const int P = Qr.P;
  Qr.nrows = nrows;
  Qr.nmorsel = (nrows + MORSEL - 1) / MORSEL;
  Qr.nblk = Qr.ud->nblocks();
  Qr.B = Qr.ud->block;
  Qr.nchunk = (Qr.nblk + BCHUNK - 1) / BCHUNK;
  HuffTab* ht = (HuffTab*)aligned_alloc(64, sizeof(HuffTab));
  ht->build(hl);
  Qr.ht = ht;
  Qr.prefault = T > 1;
  Qr.needed = (uint8_t*)calloc(Qr.nblk * Qr.B + 64, 1);
  Qr.SPC = (uint32_t*)malloc(Qr.nmorsel * SLOT * 4 + 64);
  Qr.URC = (uint32_t*)malloc(Qr.nmorsel * SLOT * 4 + 64);
  Qr.mcnt = (uint32_t*)calloc(Qr.nmorsel + 1, 4);
  Qr.pc = (uint32_t*)calloc(Qr.nmorsel * P + 1, 4);
  Qr.po = (uint64_t*)malloc((Qr.nmorsel * P + 1) * 8);
  Qr.pstart = (uint64_t*)calloc(P + 1, 8);
  Qr.G = (uint64_t*)malloc(nrows * 8 + 64);
  Qr.cnt = (uint32_t*)calloc(sp.ncodes + 16, 4);
  Qr.mnu = (uint32_t*)calloc(sp.ncodes + 16, 4);
  if (!Qr.needed || !Qr.SPC || !Qr.URC || !Qr.mcnt || !Qr.pc || !Qr.po || !Qr.pstart || !Qr.G || !Qr.cnt || !Qr.mnu) {
    fprintf(stderr, "out of memory\n");
    _exit(1);
  }
  Qr.pscale = ((uint64_t)P << 32) / sp.ncodes;  // sp < ncodes  =>  (sp * pscale) >> 32 < P
  Qr.ph[0].init(Qr.nmorsel);
  Qr.ph[1].init(Qr.nchunk);
  Qr.ph[2].init(Qr.nmorsel);
  Qr.ph[3].init(Qr.nmorsel);
  Qr.ph[4].init(P);
  Qr.ts.resize(T);
  {
    const size_t PER = (size_t)1 << 20;  // virtual; pages are faulted by the owning thread
    void* a = mmap(nullptr, PER * T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (a == MAP_FAILED) { fprintf(stderr, "mmap failed\n"); _exit(1); }
    for (int t = 0; t < T; t++) Qr.ts[t].init((char*)a + PER * t, PER, Qr.B);
  }
  MARK("setup");
  launch(0, T);
  Qr.ph[4].wait();
  MARK("done");
#ifdef PROF
  for (int t = 0; t < T && t < 256; t++)
    fprintf(stderr, "t%02d start %.3f p1 %.3f p2 %.3f p3 %.3f p4 %.3f p5 %.3f\n", t, TM[t][0], TM[t][1], TM[t][2], TM[t][3], TM[t][4], TM[t][5]);
#endif

  TopK fin;
  for (int t = 0; t < T; t++)
    for (int i = 0; i < Qr.ts[t].top.n; i++) fin.add(Qr.ts[t].top.c[i]);
  const adb::StrDict& sd = sp.str_dict();
  std::string out;
  for (int i = 0; i < fin.n; i++) {
    put_escaped(out, sd.get(fin.c[i].sp));
    out += '\t';
    put_escaped(out, Qr.ud->get(fin.c[i].url));
    out += '\t';
    out += std::to_string(fin.c[i].cnt);
    out += '\n';
  }
  fwrite(out.data(), 1, out.size(), stdout);
  fflush(stdout);
  _exit(0);
}
