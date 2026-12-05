// h2: SELECT SearchPhrase, count(DISTINCT UserID) AS users, count(*) AS hits
//     FROM hits WHERE SearchPhrase <> '' AND SearchEngineID = CAST($1 AS SMALLINT)
//     GROUP BY SearchPhrase ORDER BY users DESC, hits DESC, SearchPhrase LIMIT 10;
//
// Plan (all on codes; strings are decoded only for the <= 10 output rows):
//  phase 1 (parallel, zone-sized morsels): AVX-512 mask of SearchEngineID==k over 64 rows, AND
//          SearchPhrase!=''; emit (phrase code, user code) pairs into per-thread streams that are
//          partitioned by phrase code (p mod NB), so all pairs of one phrase land in one partition.
//          Streams are linked lists of fixed-size chunks taken from one pre-mapped arena.
//  phase 2 (parallel, one partition at a time): exact top-10 of the partition by
//          (users desc, hits desc, phrase asc). Small partitions: sort pairs and group. Large ones:
//          count hits per phrase; exact users for the 10 phrases with most hits gives L, a lower
//          bound of the partition's 10th best users; only phrases with hits >= L can qualify
//          (users <= hits), so distinct users are computed (sort + unique) only for those.
//  merge the partition top-10s, decode the strings, print.
// Threads are spawned as a binary tree and detached; the main thread works immediately and exits
// the process as soon as every partition is done (no join of stragglers).
#include "/path/to/AgentDB/ProbeExp/b4_hits/published/store.h"
#include <immintrin.h>
#include <pthread.h>
#include <sched.h>
#include <atomic>
#include <climits>
#include <cstdlib>
#include <string>
#include <vector>

#ifdef TIMING
#include <chrono>
static auto T0 = std::chrono::steady_clock::now();
#define TS(label) fprintf(stderr, "%-14s %8.1f us\n", label, std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - T0).count())
#else
#define TS(label) ((void)0)
#endif

namespace {

[[noreturn]] void assumption_violated(const char* what) {
  fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
  fflush(stderr);
  _exit(3);
}

// Bit i of the result = (p[i] == v) for i in [0, 64).
template <class T> inline uint64_t eqmask64(const T* p, T v) {
#if defined(__AVX512BW__)
  if constexpr (sizeof(T) == 1) {
    return _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)p), _mm512_set1_epi8((char)v));
  } else if constexpr (sizeof(T) == 2) {
    __m512i k = _mm512_set1_epi16((short)v);
    uint64_t a = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512((const void*)p), k);
    uint64_t b = _mm512_cmpeq_epi16_mask(_mm512_loadu_si512((const void*)(p + 32)), k);
    return a | (b << 32);
  } else if constexpr (sizeof(T) == 4) {
    __m512i k = _mm512_set1_epi32((int)v);
    uint64_t m = 0;
    for (int j = 0; j < 4; j++)
      m |= (uint64_t)_mm512_cmpeq_epi32_mask(_mm512_loadu_si512((const void*)(p + 16 * j)), k) << (16 * j);
    return m;
  } else {
    __m512i k = _mm512_set1_epi64((long long)v);
    uint64_t m = 0;
    for (int j = 0; j < 8; j++)
      m |= (uint64_t)_mm512_cmpeq_epi64_mask(_mm512_loadu_si512((const void*)(p + 8 * j)), k) << (8 * j);
    return m;
  }
#else
  uint64_t m = 0;
  for (int i = 0; i < 64; i++) m |= (uint64_t)(p[i] == v) << i;
  return m;
#endif
}

// Bit i = (a[i] > thr) for 16 consecutive uint32.
inline uint32_t gtmask16(const uint32_t* a, uint32_t thr) {
#if defined(__AVX512F__)
  return _mm512_cmpgt_epu32_mask(_mm512_loadu_si512((const void*)a), _mm512_set1_epi32((int)thr));
#else
  uint32_t m = 0;
  for (int i = 0; i < 16; i++) m |= (uint32_t)(a[i] > thr) << i;
  return m;
#endif
}

struct Res {  // one output group
  uint64_t users, hits, p;
};
inline bool better(const Res& a, const Res& b) {
  if (a.users != b.users) return a.users > b.users;
  if (a.hits != b.hits) return a.hits > b.hits;
  return a.p < b.p;
}
struct Top10 {
  Res r[10];
  int n = 0;
  void add(const Res& x) {
    if (n == 10 && !better(x, r[9])) return;
    int i = n < 10 ? n++ : 9;
    while (i > 0 && better(x, r[i - 1])) { r[i] = r[i - 1]; i--; }
    r[i] = x;
  }
};

template <class UK> struct Pair {
  uint32_t pl;  // phrase code >> lg (local code inside the partition)
  UK u;         // user code
};
struct ChunkHdr {  // occupies slot 0 of every chunk
  uint32_t next, count;
};
constexpr uint32_t NIL = 0xffffffffu;
constexpr uint64_t CH = 128;  // slots per chunk (slot 0 = header)

constexpr uint64_t HUGE = 2ull << 20;
inline uint64_t round_huge(uint64_t b) { return (b + HUGE - 1) & ~(HUGE - 1); }
// Zero-filled anonymous mapping, faulted lazily, 2 MB aligned. Per-thread regions are made 2 MB
// aligned/sized so that concurrent page faults of different threads hit different page-table locks.
void* map_anon(size_t bytes) {
  if (bytes == 0) bytes = 64;
  size_t len = bytes + HUGE;
  void* a = mmap(nullptr, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (a == MAP_FAILED) { fprintf(stderr, "out of memory (mmap %zu bytes)\n", len); _exit(1); }
  return (void*)(((uintptr_t)a + HUGE - 1) & ~(uintptr_t)(HUGE - 1));
}

inline void spin_until(const std::atomic<uint64_t>& a, uint64_t target) {
  int spins = 0;
  while (a.load(std::memory_order_acquire) < target) {
    if (++spins < 4000) _mm_pause();
    else sched_yield();
  }
}

struct Base {
  virtual void work(int t) = 0;
  virtual ~Base() = default;
  int T = 1;
};
struct ThreadArg {
  Base* job;
  int t;
};
char* g_stacks = nullptr;  // T preallocated stacks: thread creation then needs no mmap of its own
constexpr size_t STK = 256 << 10;
void spawn_children(Base* job, int t);
void* thread_main(void* a) {
  ThreadArg* ta = (ThreadArg*)a;
  spawn_children(ta->job, ta->t);
  ta->job->work(ta->t);
  return nullptr;
}
// Binary spawn tree: thread t starts 2t+1 and 2t+2, so all threads exist after ~log2(T) creation latencies.
void spawn_children(Base* job, int t) {
  for (int c = 2 * t + 1; c <= 2 * t + 2 && c < job->T; c++) {
    ThreadArg* a = new ThreadArg{job, c};  // never freed: threads may outlive main's use
    pthread_t th;
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    pthread_attr_setstack(&at, g_stacks + (size_t)c * STK, STK);
    if (pthread_create(&th, &at, thread_main, a) != 0) delete a;  // fewer threads is still correct
  }
}

template <class ST, class PT, class UT> struct Job : Base {
  using UK = std::conditional_t<sizeof(UT) <= 4, uint32_t, uint64_t>;
  using PR = Pair<UK>;
  static_assert(sizeof(PR) >= sizeof(ChunkHdr), "header must fit a slot");

  const adb::Column *S, *P;
  const ST* s;
  const PT* pc;
  const UT* uc;
  uint64_t nrows;
  uint64_t k;
  ST kk;
  bool has_empty;
  int64_t empty;
  PT pe;
  bool zones_ok;
  uint64_t msz, nmorsels;
  unsigned lg;
  uint32_t NB, nbmask;
  uint64_t mloc, mpad;

  PR* arena;        // T regions of rchunks chunks each (thread t allocates only from region t)
  uint64_t rchunks;
  uint32_t* head;   // [T * NB] first chunk of each (thread, partition) stream
  char* cntbase;    // NB slices of cstride bytes: hits per local phrase code (zero-filled, used once)
  uint64_t cstride;
  char* scrbase;    // T scratch regions of sstride bytes
  uint64_t sstride;
  Top10* ptop;
  std::atomic<uint64_t> next_m{0}, done_m{0}, next_p{0}, done_p{0};
  std::atomic<bool> bad{false};

  struct Scratch {
    char* base;
    uint64_t off, cap;
    template <class X> X* take(uint64_t n) {
      uint64_t bytes = (n * sizeof(X) + 63) & ~(uint64_t)63;
      if (off + bytes > cap) return nullptr;
      X* r = (X*)(base + off);
      off += bytes;
      return r;
    }
  };

  void work(int t) override {
    // ---------------- phase 1: scan ----------------
    PR* cur[1024];
    uint32_t fill[1024];
    for (uint32_t b = 0; b < NB; b++) { cur[b] = nullptr; fill[b] = 0; }
    uint32_t* myhead = head + (uint64_t)t * NB;
    uint64_t lnext = 0;  // next free chunk of my region
    bool overflow = false;
    for (;;) {
      uint64_t mi = next_m.fetch_add(1, std::memory_order_relaxed);
      if (mi >= nmorsels) break;
      uint64_t r0 = mi * msz, r1 = std::min(nrows, r0 + msz);
      bool skip = false;
      if (zones_ok) {
        if (k < S->zone_min(mi) || k > S->zone_max(mi)) skip = true;
        else if (has_empty && P->zone_max(mi) == (uint64_t)empty) skip = true;  // codes >= 0: every row is ''
      }
      if (!skip && !overflow) {
        auto emit = [&](uint64_t r) {
          PT p = pc[r];
          if (has_empty && p == pe) return;
          uint32_t b = (uint32_t)p & nbmask;
          if (fill[b] == CH - 1 || !cur[b]) {
            if (lnext >= rchunks) { overflow = true; return; }
            uint64_t c = (uint64_t)t * rchunks + lnext++;
            PR* nc = arena + c * CH;
            ChunkHdr* h = (ChunkHdr*)nc;
            h->next = NIL;
            h->count = 0;
            if (cur[b]) {
              ChunkHdr* oh = (ChunkHdr*)cur[b];
              oh->count = fill[b];
              oh->next = (uint32_t)c;
            } else {
              myhead[b] = (uint32_t)c;
            }
            cur[b] = nc;
            fill[b] = 0;
          }
          cur[b][1 + fill[b]++] = PR{(uint32_t)(p >> lg), (UK)uc[r]};
        };
        uint64_t r = r0;
        for (; r + 64 <= r1; r += 64) {
          uint64_t m = eqmask64<ST>(s + r, kk);
          if (!m) continue;
          if (has_empty && __builtin_popcountll(m) >= 8) m &= ~eqmask64<PT>(pc + r, pe);
          while (m) {
            int bit = __builtin_ctzll(m);
            m &= m - 1;
            emit(r + bit);
          }
        }
        for (; r < r1; r++)
          if (s[r] == kk) emit(r);
        // publish the fill of the open chunks before signalling completion of this morsel
        for (uint32_t b = 0; b < NB; b++)
          if (cur[b]) ((ChunkHdr*)cur[b])->count = fill[b];
      }
      if (overflow) bad.store(true);
      done_m.fetch_add(1, std::memory_order_acq_rel);
    }
    spin_until(done_m, nmorsels);
    if (t == 0) TS("phase1 done");
    // ---------------- phase 2: aggregate partitions ----------------
    Scratch scr{scrbase + (uint64_t)t * sstride, 0, sstride};
    for (;;) {
      uint64_t part = next_p.fetch_add(1, std::memory_order_relaxed);
      if (part >= NB) break;
      if (!bad.load(std::memory_order_relaxed)) aggregate((uint32_t)part, scr);
      done_p.fetch_add(1, std::memory_order_acq_rel);
    }
  }

  template <class F> void for_pairs(uint32_t part, F&& f) const {
    for (int q = 0; q < T; q++) {
      uint32_t c = head[(uint64_t)q * NB + part];
      while (c != NIL) {
        const PR* ch = arena + (uint64_t)c * CH;
        const ChunkHdr* h = (const ChunkHdr*)ch;
        for (uint32_t i = 1; i <= h->count; i++) f(ch[i]);
        c = h->next;
      }
    }
  }

  void aggregate(uint32_t part, Scratch& scr) {
    Top10& top = ptop[part];
    uint64_t n = 0;
    for (int q = 0; q < T; q++) {
      uint32_t c = head[(uint64_t)q * NB + part];
      while (c != NIL) {
        const ChunkHdr* h = (const ChunkHdr*)(arena + (uint64_t)c * CH);
        n += h->count;
        c = h->next;
      }
    }
    if (n == 0) return;
    auto gp = [&](uint64_t pl) { return (pl << lg) | part; };
    if (n * 8 < mloc || n < 2048) {
      // small: sort (pl, u) and group
      PR* tmp = scr.take<PR>(n);
      if (!tmp) { bad = true; return; }
      uint64_t w = 0;
      for_pairs(part, [&](const PR& x) { tmp[w++] = x; });
      std::sort(tmp, tmp + n, [](const PR& a, const PR& b) { return a.pl != b.pl ? a.pl < b.pl : a.u < b.u; });
      uint64_t i = 0;
      while (i < n) {
        uint64_t j = i + 1, users = 1;
        while (j < n && tmp[j].pl == tmp[i].pl) {
          users += tmp[j].u != tmp[j - 1].u;
          j++;
        }
        top.add(Res{users, j - i, gp(tmp[i].pl)});
        i = j;
      }
      return;
    }
    // large: hits per local code (slice of a zero-filled mapping, used once)
    const uint32_t HB = 0x80000000u;
    if (n >= HB) { bad = true; return; }
    uint32_t* c = (uint32_t*)(cntbase + (uint64_t)part * cstride);
    bool oob = false;
    for_pairs(part, [&](const PR& x) {
      if (x.pl < mloc) c[x.pl]++;
      else oob = true;
    });
    if (oob) { bad = true; return; }
    // C0 = the 10 phrases with most hits (ties: smaller code)
    uint32_t c0[10];
    uint32_t c0h[10];
    int nc0 = 0;
    uint32_t thr = 0;  // insert only hits > thr
    for (uint64_t i = 0; i < mpad; i += 16) {
      uint32_t m = gtmask16(c + i, thr);
      while (m) {
        int bit = __builtin_ctz(m);
        m &= m - 1;
        uint32_t h = c[i + bit];
        if (h <= thr) continue;
        int j = nc0 < 10 ? nc0++ : 9;
        while (j > 0 && h > c0h[j - 1]) { c0[j] = c0[j - 1]; c0h[j] = c0h[j - 1]; j--; }
        c0[j] = (uint32_t)(i + bit);
        c0h[j] = h;
        if (nc0 == 10) thr = c0h[9];
      }
    }
    uint32_t L = 1;
    if (nc0 == 10) {
      uint64_t tot0 = 0;
      for (int j = 0; j < 10; j++) tot0 += c0h[j];
      UK* lb = scr.take<UK>(tot0);
      if (!lb) { bad = true; return; }
      UK* lp[10];
      UK* w[10];
      uint64_t o = 0;
      for (int j = 0; j < 10; j++) { lp[j] = w[j] = lb + o; o += c0h[j]; c[c0[j]] |= HB; }
      for_pairs(part, [&](const PR& x) {
        if (c[x.pl] & HB) {
          int j = 0;
          while (c0[j] != x.pl) j++;
          *w[j]++ = x.u;
        }
      });
      uint64_t mn = UINT64_MAX;
      for (int j = 0; j < 10; j++) {
        c[c0[j]] &= ~HB;
        std::sort(lp[j], w[j]);
        uint64_t users = (uint64_t)(std::unique(lp[j], w[j]) - lp[j]);
        mn = std::min(mn, users);
      }
      L = (uint32_t)mn;
    }
    // candidates: hits >= L (users <= hits). hits == 1 -> users == 1 directly.
    uint64_t ncand = 0, tot = 0;
    for (uint64_t i = 0; i < mpad; i += 16) {
      uint32_t m = gtmask16(c + i, L - 1);
      while (m) {
        int bit = __builtin_ctz(m);
        m &= m - 1;
        uint32_t h = c[i + bit];
        if (h == 1) top.add(Res{1, 1, gp(i + bit)});
        else { ncand++; tot += h; }
      }
    }
    if (ncand == 0) return;
    if (ncand >= HB) { bad = true; return; }
    uint32_t* cpl = scr.take<uint32_t>(ncand);
    uint64_t* coff = scr.take<uint64_t>(ncand + 1);
    uint64_t* cur = scr.take<uint64_t>(ncand);
    UK* ubuf = scr.take<UK>(tot);
    if (!cpl || !coff || !cur || !ubuf) { bad = true; return; }
    uint64_t ci = 0, off = 0;
    const uint32_t thr2 = L > 2 ? L - 1 : 1;  // hits >= max(L, 2)
    for (uint64_t i = 0; i < mpad; i += 16) {
      uint32_t m = gtmask16(c + i, thr2);
      while (m) {
        int bit = __builtin_ctz(m);
        m &= m - 1;
        uint32_t h = c[i + bit];
        cpl[ci] = (uint32_t)(i + bit);
        coff[ci] = off;
        cur[ci] = off;
        off += h;
        c[i + bit] = HB | (uint32_t)ci;
        ci++;
      }
    }
    coff[ci] = off;
    for_pairs(part, [&](const PR& x) {
      uint32_t v = c[x.pl];
      if (v & HB) ubuf[cur[v & ~HB]++] = x.u;
    });
    for (uint64_t j = 0; j < ci; j++) {
      UK* b = ubuf + coff[j];
      UK* e = ubuf + coff[j + 1];
      std::sort(b, e);
      uint64_t users = (uint64_t)(std::unique(b, e) - b);
      top.add(Res{users, (uint64_t)(e - b), gp(cpl[j])});
    }
  }
};

template <class ST, class PT, class UT>
void run(const adb::Store& st, const adb::Column& S, const adb::Column& P, const adb::Column& U, uint64_t k, int64_t empty,
         int T, std::vector<Res>& out) {
  using J = Job<ST, PT, UT>;
  using PR = typename J::PR;
  J* j = new J();  // never freed: detached threads may still touch it until the process exits
  j->T = T;
  j->S = &S;
  j->P = &P;
  j->s = S.codes_as<ST>();
  j->pc = P.codes_as<PT>();
  j->uc = U.codes_as<UT>();
  j->nrows = st.nrows();
  j->k = k;
  j->kk = (ST)k;
  j->has_empty = empty >= 0;
  j->empty = empty;
  j->pe = empty >= 0 ? (PT)empty : (PT)0;
  uint64_t zr = S.zone_rows;
  j->zones_ok = S.zones() && P.zones() && P.zone_rows == zr && zr > 0;
  j->msz = zr > 0 ? zr : 16384;
  j->nmorsels = (j->nrows + j->msz - 1) / j->msz;
  uint64_t ncp = P.ncodes;
  if (ncp > (1ull << 32)) assumption_violated("SearchPhrase ncodes <= 2^32");
  // NB partitions: a power of two >= T, and enough that one partition's hit counters (<= 32K
  // phrases, 128 KB) stay L2 resident in phase 2. At most 1024 (stack arrays in work()).
  unsigned lg = 0;
  while ((1u << lg) < (unsigned)T || ((ncp >> lg) > 32768 && lg < 10)) lg++;
  j->lg = lg;
  j->NB = 1u << lg;
  j->nbmask = j->NB - 1;
  j->mloc = (ncp + j->NB - 1) / j->NB;
  j->mpad = (j->mloc + 15) & ~(uint64_t)15;
  // Upper bound of emitted pairs: rows with SearchEngineID == k (histogram) or all rows.
  // If the histogram were wrong the arena would overflow, which is detected (exit 3), never silent.
  // Each thread's region can hold all M pairs (dynamic scheduling may give one thread everything).
  uint64_t M = S.has_hist() ? S.hist()[k] : j->nrows;
  uint64_t chunk_bytes = CH * sizeof(PR);
  uint64_t rbytes = round_huge((M / (CH - 1) + j->NB + 1) * chunk_bytes);
  j->rchunks = rbytes / chunk_bytes;
  if ((uint64_t)T * j->rchunks >= NIL) assumption_violated("fewer than 2^32 pair chunks");
  j->arena = (PR*)map_anon((uint64_t)T * rbytes);
  j->head = (uint32_t*)map_anon((uint64_t)T * j->NB * sizeof(uint32_t));
  memset(j->head, 0xff, (uint64_t)T * j->NB * sizeof(uint32_t));
  j->cstride = round_huge(j->mpad * sizeof(uint32_t));
  j->cntbase = (char*)map_anon(j->NB * j->cstride);
  // scratch need over all partitions a thread may take: < 3 * M * sizeof(PR) + alignment slack
  j->sstride = round_huge(3 * (M + 64) * sizeof(PR) + (uint64_t)j->NB * 4096);
  j->scrbase = (char*)map_anon((uint64_t)T * j->sstride);
  j->ptop = new Top10[j->NB];
  g_stacks = (char*)map_anon((size_t)T * STK);
  TS("setup");
  spawn_children(j, 0);
  TS("spawned");
  j->work(0);
  spin_until(j->done_p, j->NB);
  TS("phase2 done");
  if (j->bad.load()) assumption_violated("store invariants: SearchEngineID histogram, codes < ncodes");
  for (uint32_t b = 0; b < j->NB; b++)
    for (int i = 0; i < j->ptop[b].n; i++) out.push_back(j->ptop[b].r[i]);
}

void put_escaped(std::string& o, const std::string& s) {
  for (char c : s) {
    if (c == '\\') o += "\\\\";
    else if (c == '\t') o += "\\t";
    else if (c == '\n') o += "\\n";
    else o += c;
  }
}

void write_all(const std::string& o) {
  size_t w = 0;
  while (w < o.size()) {
    ssize_t r = ::write(1, o.data() + w, o.size() - w);
    if (r < 0) {
      if (errno == EINTR) continue;
      _exit(1);
    }
    w += (size_t)r;
  }
}

}  // namespace

int main(int argc, char** argv) {
  TS("main");
  if (argc != 4) {
    fprintf(stderr, "usage: %s <store_dir> <num_threads> <SearchEngineID>\n", argv[0]);
    return 2;
  }
  int T = atoi(argv[2]);
  if (T < 1) T = 1;
  if (T > 1024) T = 1024;
  char* end = nullptr;
  errno = 0;
  long long v = strtoll(argv[3], &end, 10);
  if (errno || end == argv[3] || *end || v < -32768 || v > 32767) {
    fprintf(stderr, "Conversion Error: cannot cast '%s' to SMALLINT\n", argv[3]);
    return 2;
  }
  adb::Store st = adb::Store::open(argv[1]);
  adb::Column S = st.column("SearchEngineID");
  int64_t k = S.find_code((int64_t)v);
  if (k < 0) return 0;                             // value cannot occur
  if (S.has_hist() && S.hist()[k] == 0) return 0;  // value does not occur
  adb::Column P = st.column("SearchPhrase");
  adb::Column U = st.column("UserID");
  if (P.enc != adb::Enc::SDICT) assumption_violated("SearchPhrase is sdict");
  // '' is the smallest string, so it occurs iff dictionary entry 0 is ''. Checked on the dictionary itself.
  int64_t empty = (P.ncodes > 0 && P.str_dict().get(0).empty()) ? 0 : -1;
  if (P.has_fact("empty_code") && P.fact_i64("empty_code") != empty) assumption_violated("empty_code fact matches dictionary");

  uint64_t nrows = st.nrows();
  if (nrows == 0) return 0;
  uint64_t zr = S.zone_rows ? S.zone_rows : 16384;
  uint64_t maxT = (nrows + zr - 1) / zr;  // at least one morsel per thread
  if ((uint64_t)T > maxT) T = (int)maxT;

  std::vector<Res> res;
  S.visit_codes([&](auto* s) {
    using ST = std::remove_cv_t<std::remove_pointer_t<decltype(s)>>;
    P.visit_codes([&](auto* p) {
      using PT = std::remove_cv_t<std::remove_pointer_t<decltype(p)>>;
      U.visit_codes([&](auto* u) {
        using UT = std::remove_cv_t<std::remove_pointer_t<decltype(u)>>;
        run<ST, PT, UT>(st, S, P, U, (uint64_t)k, empty, T, res);
      });
    });
  });
  std::sort(res.begin(), res.end(), better);
  if (res.size() > 10) res.resize(10);
  std::string o;
  const adb::StrDict& d = P.str_dict();
  for (const Res& r : res) {
    put_escaped(o, d.get(r.p));
    o += '\t';
    o += std::to_string(r.users);
    o += '\t';
    o += std::to_string(r.hits);
    o += '\n';
  }
  write_all(o);
  TS("output");
  _exit(0);  // detached helper threads may still be winding down; do not run destructors under them
}
