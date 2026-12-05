// h5: SELECT UserID, extract(minute FROM EventTime) AS m, SearchPhrase, count(*) AS hits
//     FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY hits DESC, UserID, m, SearchPhrase LIMIT 10;
//
// Plan: every group key is packed from codes: key = (u_code << (6+sbits)) | (minute << sbits) | sp_code.
// Code order == value order for UserID (dict/for) and SearchPhrase (sdict, byte-wise), so ascending key ==
// the ORDER BY tie-break (UserID, m, SearchPhrase). Exact hash aggregation, radix-partitioned by a hash of
// the key:
//   phase 1: threads take row morsels from an atomic counter, compute keys and append them to per-thread,
//            per-partition chunk lists (no histogram pass, every thread touches only its own memory);
//   phase 2: threads take partitions from an atomic counter and aggregate each in an L2-sized open
//            addressing table whose slots carry a partition tag (no clearing); a per-thread top-10 is kept
//            up to date on every increment (no table scan); the per-thread top-10s are merged at the end.
// If the packed key does not fit 63 bits, the same pipeline runs with 128-bit keys.
#include "/path/to/AgentDB/ProbeExp/b4_hits/published/store.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>
#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <unistd.h>
#include <immintrin.h>
#include <sys/resource.h>

using u64 = uint64_t;
using u32 = uint32_t;
using u128 = unsigned __int128;

static const int LIMIT = 10;

static double now_ms() { return std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now().time_since_epoch()).count(); }
static bool g_time = getenv("H5_TIME") != nullptr;
static double g_t0 = now_ms();
#define TMARK(name) do { if (g_time) fprintf(stderr, "%-12s %.3f ms\n", name, now_ms() - g_t0); } while (0)

static inline void spin_wait(int& spins) {
  if (++spins < 4000) _mm_pause();
  else sched_yield();
}

static void* map_anon(size_t bytes) {
  void* p = mmap(nullptr, bytes ? bytes : 1, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (p == MAP_FAILED) { fprintf(stderr, "mmap of %zu bytes failed\n", bytes); exit(1); }
  return p;
}

static inline u64 mix64(u64 x) {
  x ^= x >> 31;
  x *= 0x9E3779B97F4A7C15ull;
  x ^= x >> 29;
  x *= 0xBF58476D1CE4E5B9ull;
  x ^= x >> 32;
  return x;
}
static inline u64 hashk(u64 k) { return mix64(k); }
static inline u64 hashk(u128 k) { return mix64((u64)k ^ mix64((u64)(k >> 64) + 0x632BE59BD9B4E019ull)); }

static inline int bits_for(u64 ncodes) {  // bits to hold codes 0..ncodes-1
  if (ncodes <= 1) return 0;
  return 64 - __builtin_clzll(ncodes - 1);
}

// ------------------------------------------------------------------------------------------------
// Key computation for a row range.
struct Ctx {
  const void* ucodes; int uw;
  const void* tcodes; int tw;
  const void* scodes; int sw;
  bool t_dict;          // EventTime encoded as dict -> minute LUT
  const uint8_t* mlut;  // minute per EventTime code (dict case)
  u64 b3600;            // FOR: base mod 3600 (non-negative)
  bool t32ok;           // FOR: every code + b3600 fits in 32 bits
  int sbits;            // bits of the SearchPhrase code field
  int ushift;           // shift of the UserID code field (= 6 + sbits)
};

template <class K, class TU, class TT, class TS>
static void keys_fast(const Ctx& c, u64 r0, u64 r1, K* out) {
  const TU* U = (const TU*)c.ucodes;
  const TT* T = (const TT*)c.tcodes;
  const TS* S = (const TS*)c.scodes;
  const u64 b = c.b3600;
  const int sb = c.sbits, us = c.ushift;
  if constexpr (sizeof(TT) <= 4) {
    if (c.t32ok) {  // code + (base mod 3600) < 2^32: 32-bit arithmetic (vectorizes)
      const u32 b32 = (u32)b;
      for (u64 r = r0; r < r1; r++) {
        u32 x = (u32)T[r] + b32;
        u32 m = (x % 3600u) / 60u;  // minute of the hour of (base + code), floor semantics
        out[r - r0] = ((K)U[r] << us) | ((K)m << sb) | (K)S[r];
      }
      return;
    }
  }
  for (u64 r = r0; r < r1; r++) {
    u64 x;
    if constexpr (sizeof(TT) == 8) x = (u64)T[r] % 3600 + b;
    else x = (u64)T[r] + b;
    u64 m = (x % 3600) / 60;  // minute of the hour of (base + code), floor semantics
    out[r - r0] = ((K)U[r] << us) | ((K)m << sb) | (K)S[r];
  }
}

static inline u64 code_at(const void* p, int w, u64 r) {
  switch (w) {
    case 0: case 1: return ((const uint8_t*)p)[r];
    case 2: return ((const uint16_t*)p)[r];
    case 4: return ((const uint32_t*)p)[r];
    default: return ((const uint64_t*)p)[r];
  }
}
// Generic (slower) path: any widths, dict-encoded EventTime, 128-bit keys.
template <class K>
static void keys_generic(const Ctx& c, u64 r0, u64 r1, K* out) {
  for (u64 r = r0; r < r1; r++) {
    u64 tc = code_at(c.tcodes, c.tw, r);
    u64 m = c.t_dict ? c.mlut[tc] : ((tc % 3600 + c.b3600) % 3600) / 60;
    out[r - r0] = ((K)code_at(c.ucodes, c.uw, r) << c.ushift) | ((K)m << c.sbits) | (K)code_at(c.scodes, c.sw, r);
  }
}

template <class K>
using KeyFn = void (*)(const Ctx&, u64, u64, K*);

template <class K, class TU, class TT>
static KeyFn<K> pick_s(int sw) {
  switch (sw) {
    case 0: case 1: return keys_fast<K, TU, TT, uint8_t>;
    case 2: return keys_fast<K, TU, TT, uint16_t>;
    case 4: return keys_fast<K, TU, TT, uint32_t>;
    default: return keys_fast<K, TU, TT, uint64_t>;
  }
}
template <class K, class TU>
static KeyFn<K> pick_t(int tw, int sw) {
  switch (tw) {
    case 0: case 1: return pick_s<K, TU, uint8_t>(sw);
    case 2: return pick_s<K, TU, uint16_t>(sw);
    case 4: return pick_s<K, TU, uint32_t>(sw);
    default: return pick_s<K, TU, uint64_t>(sw);
  }
}
template <class K>
static KeyFn<K> pick_u(int uw, int tw, int sw) {
  switch (uw) {
    case 0: case 1: return pick_t<K, uint8_t>(tw, sw);
    case 2: return pick_t<K, uint16_t>(tw, sw);
    case 4: return pick_t<K, uint32_t>(tw, sw);
    default: return pick_t<K, uint64_t>(tw, sw);
  }
}

// ------------------------------------------------------------------------------------------------
// Top-k ordered by (count DESC, key ASC), kept exact under count increments.
template <class K>
struct Ent { u64 cnt; K key; };
template <class K>
static inline bool better(u64 c1, K k1, u64 c2, K k2) { return c1 > c2 || (c1 == c2 && k1 < k2); }

template <class K>
struct TopK {
  Ent<K> e[LIMIT];
  int n = 0;
  inline bool admits(u64 cnt, K key) const { return n < LIMIT || better(cnt, key, e[LIMIT - 1].cnt, e[LIMIT - 1].key); }
  // Key `key` now has count `cnt`; its previous count (cnt-1) may be listed. Call only if admits().
  inline void update(u64 cnt, K key) {
    int i = -1;
    for (int j = 0; j < n; j++) if (e[j].key == key) { i = j; break; }
    if (i < 0) i = n < LIMIT ? n++ : LIMIT - 1;
    while (i > 0 && better(cnt, key, e[i - 1].cnt, e[i - 1].key)) { e[i] = e[i - 1]; i--; }
    e[i] = Ent<K>{cnt, key};
  }
  // Insert a key with its final count (key not listed).
  inline void add(u64 cnt, K key) {
    if (!admits(cnt, key)) return;
    int i = n < LIMIT ? n++ : LIMIT - 1;
    while (i > 0 && better(cnt, key, e[i - 1].cnt, e[i - 1].key)) { e[i] = e[i - 1]; i--; }
    e[i] = Ent<K>{cnt, key};
  }
};

template <class K>
struct WSlot { K key; u64 cnt; };  // wide slot: cnt == 0 means empty

// ------------------------------------------------------------------------------------------------
template <class K>
struct Engine {
  const Ctx* ctx = nullptr; KeyFn<K> keyfn = nullptr;
  u64 N = 0; int T = 1;
  int keybits = 0;          // significant bits of a key
  u64 MORSEL = 8192, nmorsels = 0;
  int pbits = 0, pshift = 64; u64 P = 1;
  u64 C = 16;               // keys per chunk (power of two)
  size_t chunk_bytes = 0;   // 16-byte header (next pointer) + C keys
  // per (thread, partition) chunk list state, index t*P+p
  char** head = nullptr; char** cur = nullptr; u64* cnt = nullptr;
  // one up-front mapping: chunk arena (handed out in per-thread slabs) + one table per thread
  char* arena = nullptr; size_t arena_bytes = 0, slab_bytes = 0;
  char* tables = nullptr; size_t table_bytes = 0; u64 table_slots = 0;
  std::atomic<size_t> arena_next{0};
  alignas(64) std::atomic<u64> next_morsel{0};
  alignas(64) std::atomic<u64> morsels_done{0};
  alignas(64) std::atomic<u64> next_part{0};
  alignas(64) std::atomic<u64> parts_done{0};
  alignas(64) std::atomic_flag lock = ATOMIC_FLAG_INIT;
  TopK<K> global;
  char* stacks = nullptr; size_t stack_bytes = 0; pthread_t* tids = nullptr;
  static Engine* self;

  inline u64 part_of(u64 h) const { return pbits ? (h >> pshift) : 0; }

  void phase1(int t) {
    char** hd = head + (size_t)t * P; char** cu = cur + (size_t)t * P; u64* ct = cnt + (size_t)t * P;
    char* slab = nullptr; size_t slab_left = 0;
    K buf[1024];
    u64 done = 0;
    for (;;) {
      u64 m = next_morsel.fetch_add(1, std::memory_order_relaxed);
      if (m >= nmorsels) break;
      u64 r0 = m * MORSEL, r1 = std::min(N, r0 + MORSEL);
      for (u64 r = r0; r < r1; r += 1024) {
        u64 e = std::min(r1, r + 1024);
        keyfn(*ctx, r, e, buf);
        for (u64 i = 0; i < e - r; i++) {
          K k = buf[i];
          u64 p = part_of(hashk(k));
          u64 f = ct[p] & (C - 1);
          if (__builtin_expect(f == 0, 0)) {  // current chunk full (or none yet): take a new one
            if (slab_left < chunk_bytes) {
              size_t off = arena_next.fetch_add(slab_bytes, std::memory_order_relaxed);
              if (off + slab_bytes > arena_bytes) { fprintf(stderr, "internal error: arena overflow\n"); _exit(1); }
              slab = arena + off; slab_left = slab_bytes;
            }
            char* c = slab; slab += chunk_bytes; slab_left -= chunk_bytes;
            *(char**)c = nullptr;
            if (cu[p]) *(char**)cu[p] = c; else hd[p] = c;
            cu[p] = c;
          }
          ((K*)(cu[p] + 16))[f] = k;
          ct[p]++;
        }
      }
      done++;
    }
    morsels_done.fetch_add(done, std::memory_order_release);
  }

  // Calls f(key) for every key of partition p.
  template <class F> inline void for_keys(u64 p, F&& f) const {
    for (int tt = 0; tt < T; tt++) {
      u64 left = cnt[(size_t)tt * P + p];
      for (char* c = head[(size_t)tt * P + p]; left; c = *(char**)c) {
        u64 take = std::min(left, C);
        const K* ks = (const K*)(c + 16);
        for (u64 i = 0; i < take; i++) f(ks[i]);
        left -= take;
      }
    }
  }

  // Packed table: slot = (count << keybits) | key, 0 = empty. Valid when count <= n fits 64-keybits bits.
  void agg_packed(u64 p, u64* tab, u64 cap, TopK<K>& top) const {
    memset(tab, 0, cap * sizeof(u64));
    const u64 mask = cap - 1, kmask = ((u64)1 << keybits) - 1, one = (u64)1 << keybits;
    const int kb = keybits;
    for_keys(p, [&](K kk) {
      u64 k = (u64)kk;
      u64 s = hashk(k) & mask;
      for (;;) {
        u64 v = tab[s];
        if (v == 0) {
          tab[s] = one | k;
          if (top.admits(1, kk)) top.update(1, kk);
          return;
        }
        if ((v & kmask) == k) {
          v += one; tab[s] = v;
          u64 c = v >> kb;
          if (top.admits(c, kk)) top.update(c, kk);
          return;
        }
        s = (s + 1) & mask;
      }
    });
  }
  void agg_wide(u64 p, WSlot<K>* tab, u64 cap, TopK<K>& top) const {
    memset((void*)tab, 0, cap * sizeof(WSlot<K>));
    const u64 mask = cap - 1;
    for_keys(p, [&](K k) {
      u64 s = hashk(k) & mask;
      for (;;) {
        WSlot<K>& sl = tab[s];
        if (sl.cnt == 0) {
          sl.key = k; sl.cnt = 1;
          if (top.admits(1, k)) top.update(1, k);
          return;
        }
        if (sl.key == k) {
          u64 c = ++sl.cnt;
          if (top.admits(c, k)) top.update(c, k);
          return;
        }
        s = (s + 1) & mask;
      }
    });
  }

  void phase2(int t) {
    int spins = 0;
    while (morsels_done.load(std::memory_order_acquire) < nmorsels) spin_wait(spins);
    TopK<K> top;
    char* mytab = tables + (size_t)t * table_bytes;
    u64 nparts = 0;
    for (;;) {
      u64 p = next_part.fetch_add(1, std::memory_order_relaxed);
      if (p >= P) break;
      nparts++;
      u64 n = 0;
      for (int tt = 0; tt < T; tt++) n += cnt[(size_t)tt * P + p];
      if (!n) continue;
      u64 cap = 16;
      while (cap < n + n / 2) cap <<= 1;  // n rows bound the number of distinct keys
      bool packed = sizeof(K) == 8 && keybits + bits_for(n + 1) <= 64;
      size_t need = cap * (packed ? sizeof(u64) : sizeof(WSlot<K>));
      char* tab = mytab;
      if (need > table_bytes) tab = (char*)map_anon(need);  // oversized partition (skewed data): rare
      if (packed) agg_packed(p, (u64*)tab, cap, top);
      else agg_wide(p, (WSlot<K>*)tab, cap, top);
      if (tab != mytab) munmap(tab, need);
    }
    if (nparts) {
      while (lock.test_and_set(std::memory_order_acquire)) _mm_pause();
      for (int i = 0; i < top.n; i++) global.add(top.e[i].cnt, top.e[i].key);
      lock.clear(std::memory_order_release);
      parts_done.fetch_add(nparts, std::memory_order_release);
    }
  }

  // Thread i starts threads 2i+1 and 2i+2 (tree spawn: ~log2(T) creation latencies instead of T).
  void spawn_children(long i) {
    for (long c = 2 * i + 1; c <= 2 * i + 2 && c < T; c++) {
      pthread_attr_t a; pthread_attr_init(&a);
      pthread_attr_setstack(&a, stacks + stack_bytes * (c - 1), stack_bytes);
      pthread_create(&tids[c], &a, &Engine::thread_main, (void*)c);  // on failure the others do the work
      pthread_attr_destroy(&a);
    }
  }
  static void* thread_main(void* arg) {
    long i = (long)arg;
    self->spawn_children(i);
    self->phase1((int)i);
    self->phase2((int)i);
    return nullptr;
  }

  std::vector<Ent<K>> run() {
    self = this;
    nmorsels = (N + MORSEL - 1) / MORSEL;
    if ((u64)T > nmorsels) T = (int)nmorsels;
    P = 1; pbits = 0;
    while (P < (u64)T * 4 || P * 4096 < N) { P <<= 1; pbits++; }
    pshift = 64 - pbits;
    // chunk size: about a quarter of the expected keys per (thread, partition) list, so the partly
    // filled last chunk of each list wastes little fresh memory
    u64 per = N / ((u64)T * P);
    C = 16;
    while (C < 512 && C * 4 <= per) C <<= 1;
    chunk_bytes = 16 + C * sizeof(K);
    slab_bytes = chunk_bytes * std::max<size_t>(8, ((64 << 10) + chunk_bytes - 1) / chunk_bytes);
    // chunks needed <= N/C + T*P (one partial chunk per list); slabs hold whole chunks, so the only
    // waste is the unused tail of each thread's last slab (< T*slab)
    arena_bytes = ((N / C) + (u64)T * P + 2) * chunk_bytes + (size_t)(T + 1) * slab_bytes;
    arena_bytes = (arena_bytes + 4095) & ~(size_t)4095;
    // per-thread table: room for partitions up to 2x the mean size (wide slots); larger ones map their own
    u64 tcap = 16;
    while (tcap < 3 * (N / P + 1)) tcap <<= 1;
    table_slots = tcap;
    table_bytes = (tcap * sizeof(WSlot<K>) + 4095) & ~(size_t)4095;
    arena = (char*)map_anon(arena_bytes + (size_t)T * table_bytes);
    tables = arena + arena_bytes;
    head = (char**)calloc((size_t)T * P, sizeof(char*));
    cur = (char**)calloc((size_t)T * P, sizeof(char*));
    cnt = (u64*)calloc((size_t)T * P, sizeof(u64));
    if (T > 1) {
      stack_bytes = 256 << 10;
      stacks = (char*)map_anon(stack_bytes * (T - 1));
      tids = (pthread_t*)calloc(T, sizeof(pthread_t));
      spawn_children(0);
    }
    phase1(0);
    TMARK("phase1(t0)");
    phase2(0);
    TMARK("phase2(t0)");
    int spins = 0;
    while (parts_done.load(std::memory_order_acquire) < P) spin_wait(spins);
    TMARK("phase2");
    return std::vector<Ent<K>>(global.e, global.e + global.n);
  }
};
template <class K> Engine<K>* Engine<K>::self = nullptr;


// ------------------------------------------------------------------------------------------------
// Fast engine (keys of at most 63 bits). The key is scrambled by a bijection of [0, 2^kb):
// h = key * A mod 2^kb (A odd). Partition = top pbits of h; only the low rbits = kb - pbits bits
// ("residual") are stored, in W = ceil(rbits/8) bytes. Phase 1 writes, for every morsel, its residuals
// grouped by partition into the morsel's own exact-size slice of the arena (+ u16 offsets per partition):
// no shared pages, no chunk waste. Phase 2 aggregates partition by partition (tasks = groups of G
// adjacent partitions) in a small packed table (slot = count << rbits | residual) that reuses the
// thread's phase-1 scratch memory, and keeps an exact running top-10 (true key = h * A^-1 mod 2^kb).
template <int W> static inline void store_w(uint8_t* p, u64 v) {
  if constexpr (W == 8) { memcpy(p, &v, 8); }
  else if constexpr (W == 1) { *p = (uint8_t)v; }
  else if constexpr (W == 2) { uint16_t x = (uint16_t)v; memcpy(p, &x, 2); }
  else if constexpr (W == 3) { uint16_t x = (uint16_t)v; memcpy(p, &x, 2); p[2] = (uint8_t)(v >> 16); }
  else if constexpr (W == 4) { u32 x = (u32)v; memcpy(p, &x, 4); }
  else if constexpr (W == 5) { u32 x = (u32)v; memcpy(p, &x, 4); p[4] = (uint8_t)(v >> 32); }
  else if constexpr (W == 6) { u32 x = (u32)v; memcpy(p, &x, 4); uint16_t y = (uint16_t)(v >> 32); memcpy(p + 4, &y, 2); }
  else { u32 x = (u32)v; memcpy(p, &x, 4); uint16_t y = (uint16_t)(v >> 32); memcpy(p + 4, &y, 2); p[6] = (uint8_t)(v >> 48); }
}
template <int W> static inline u64 load_w(const uint8_t* p) {  // reads 8 bytes (arena is padded)
  u64 v; memcpy(&v, p, 8);
  if constexpr (W == 8) return v; else return v & ((1ull << (8 * W)) - 1);
}

struct Fast {
  const Ctx* ctx = nullptr; KeyFn<u64> keyfn = nullptr;
  u64 N = 0; int T = 1;
  int kb = 0; u64 kmask = 0, A = 0, Ainv = 0;
  int pbits = 0, rbits = 0, W = 8; u64 P = 1, rmask = 0;
  u64 M = 16384, nmorsels = 0;
  u64 G = 1, ntasks = 0;
  uint8_t* arena = nullptr; uint16_t* offs = nullptr;
  char* scratch = nullptr; size_t scratch_bytes = 0;
  alignas(64) std::atomic<u64> next_morsel{0};
  alignas(64) std::atomic<u64> morsels_done{0};
  alignas(64) std::atomic<u64> next_task{0};
  alignas(64) std::atomic<u64> tasks_done{0};
  alignas(64) std::atomic_flag lock = ATOMIC_FLAG_INIT;
  TopK<u64> global;
  char* stacks = nullptr; size_t stack_bytes = 0; pthread_t* tids = nullptr;
  static Fast* self;

  template <int WW>
  void phase1(int t) {
    u32* cur = (u32*)(scratch + (size_t)t * scratch_bytes);
    u64 buf[1024];
    u64 done = 0;
    const u64 A_ = A, km = kmask, rm = rmask; const int rb = rbits;
    for (;;) {
      maybe_spawn();
      u64 m = next_morsel.fetch_add(1, std::memory_order_relaxed);
      if (m >= nmorsels) break;
      u64 r0 = m * M, r1 = std::min(N, r0 + M);
      memset(cur, 0, P * sizeof(u32));
      for (u64 r = r0; r < r1; r += 1024) {
        u64 e = std::min(r1, r + 1024);
        keyfn(*ctx, r, e, buf);
        for (u64 i = 0; i < e - r; i++) cur[((buf[i] * A_) & km) >> rb]++;
      }
      uint16_t* om = offs + m * (P + 1);
      u32 run = 0;
      for (u64 p = 0; p < P; p++) { om[p] = (uint16_t)run; u32 c = cur[p]; cur[p] = run; run += c; }
      om[P] = (uint16_t)run;
      uint8_t* base = arena + m * M * WW;
      for (u64 r = r0; r < r1; r += 1024) {
        u64 e = std::min(r1, r + 1024);
        keyfn(*ctx, r, e, buf);
        for (u64 i = 0; i < e - r; i++) {
          u64 h = (buf[i] * A_) & km;
          store_w<WW>(base + (u64)(cur[h >> rb]++) * WW, h & rm);
        }
      }
      done++;
    }
    morsels_done.fetch_add(done, std::memory_order_release);
  }

  inline void consider(TopK<u64>& top, u64 c, u64 p, u64 r) const {
    if (top.n < LIMIT || c >= top.e[LIMIT - 1].cnt) {
      u64 key = ((((u64)p << rbits) | r) * Ainv) & kmask;
      if (top.admits(c, key)) top.update(c, key);
    }
  }

  template <int WW>
  void phase2(int t) {
    int spins = 0;
    while (morsels_done.load(std::memory_order_acquire) < nmorsels) spin_wait(spins);
    if (g_time && t < 256) tm[t][2] = now_ms() - g_t0;
    TopK<u64> top;
    char* mytab = scratch + (size_t)t * scratch_bytes;
    u64 ndone = 0;
    const u64 rm = rmask; const int rb = rbits;
    for (;;) {
      u64 task = next_task.fetch_add(1, std::memory_order_relaxed);
      if (task >= ntasks) break;
      ndone++;
      for (u64 p = task * G; p < std::min(P, (task + 1) * G); p++) {
        u64 n = 0;
        for (u64 m = 0; m < nmorsels; m++) { const uint16_t* om = offs + m * (P + 1); n += (u64)(om[p + 1] - om[p]); }
        if (!n) continue;
        u64 cap = 16;
        while (cap < 3 * n) cap <<= 1;  // n rows bound the number of distinct keys; load <= 1/3
        bool packed = rb + bits_for(n + 1) <= 64;
        size_t need = cap * (packed ? 8 : 16);
        char* tab = need <= scratch_bytes ? mytab : (char*)map_anon(need);  // oversized: skewed data, rare
        memset(tab, 0, need);
        const u64 mask = cap - 1; const int sh = 64 - bits_for(cap);  // slot = top bits of r * golden
        if (packed) {
          u64* tb = (u64*)tab; const u64 one = rb < 64 ? (1ull << rb) : 0;
          for (u64 m = 0; m < nmorsels; m++) {
            const uint16_t* om = offs + m * (P + 1);
            const uint8_t* base = arena + m * M * WW;
            for (u64 i = om[p], e = om[p + 1]; i < e; i++) {
              u64 r = load_w<WW>(base + i * WW);
              u64 s = (r * 0x9E3779B97F4A7C15ull) >> sh;
              for (;;) {
                u64 v = tb[s];
                if (v == 0) { tb[s] = one | r; consider(top, 1, p, r); break; }
                if ((v & rm) == r) { v += one; tb[s] = v; consider(top, v >> rb, p, r); break; }
                s = (s + 1) & mask;
              }
            }
          }
        } else {
          u64* tb = (u64*)tab;  // pairs (residual, count), count 0 = empty
          for (u64 m = 0; m < nmorsels; m++) {
            const uint16_t* om = offs + m * (P + 1);
            const uint8_t* base = arena + m * M * WW;
            for (u64 i = om[p], e = om[p + 1]; i < e; i++) {
              u64 r = load_w<WW>(base + i * WW);
              u64 s = (r * 0x9E3779B97F4A7C15ull) >> sh;
              for (;;) {
                if (tb[2 * s + 1] == 0) { tb[2 * s] = r; tb[2 * s + 1] = 1; consider(top, 1, p, r); break; }
                if (tb[2 * s] == r) { u64 c = ++tb[2 * s + 1]; consider(top, c, p, r); break; }
                s = (s + 1) & mask;
              }
            }
          }
        }
        if (tab != mytab) munmap(tab, need);
      }
    }
    if (ndone) {
      while (lock.test_and_set(std::memory_order_acquire)) _mm_pause();
      for (int i = 0; i < top.n; i++) global.add(top.e[i].cnt, top.e[i].key);
      lock.clear(std::memory_order_release);
      tasks_done.fetch_add(ndone, std::memory_order_release);
    }
  }

  double tm[256][4];
  template <int WW> void work(int t) {
    if (g_time && t < 256) tm[t][0] = now_ms() - g_t0;
    phase1<WW>(t);
    if (g_time && t < 256) tm[t][1] = now_ms() - g_t0;
    phase2<WW>(t);
    if (g_time && t < 256) tm[t][3] = now_ms() - g_t0;
  }
  void work_any(int t) {
    switch (W) {
      case 1: work<1>(t); break; case 2: work<2>(t); break; case 3: work<3>(t); break; case 4: work<4>(t); break;
      case 5: work<5>(t); break; case 6: work<6>(t); break; case 7: work<7>(t); break; default: work<8>(t); break;
    }
  }

  // Threads are started by the threads already running: each new thread starts up to two more, and
  // every thread starts one more before each morsel while ids remain, so a thread the scheduler
  // delays does not hold back a whole subtree.
  alignas(64) std::atomic<int> spawned{1};
  inline void maybe_spawn() {
    if (spawned.load(std::memory_order_relaxed) >= T) return;
    int c = spawned.fetch_add(1, std::memory_order_relaxed);
    if (c >= T) return;
    pthread_attr_t a; pthread_attr_init(&a);
    pthread_attr_setstack(&a, stacks + stack_bytes * (c - 1), stack_bytes);
    pthread_create(&tids[c], &a, &Fast::thread_main, (void*)(long)c);  // on failure the others do the work
    pthread_attr_destroy(&a);
  }
  static void* thread_main(void* arg) {
    long i = (long)arg;
    self->maybe_spawn(); self->maybe_spawn();
    self->work_any((int)i);
    return nullptr;
  }

  std::vector<Ent<u64>> run() {
    self = this;
    kmask = kb >= 64 ? ~0ull : ((1ull << kb) - 1);
    A = 0x9E3779B97F4A7C15ull;
    Ainv = A; for (int i = 0; i < 6; i++) Ainv *= 2 - A * Ainv;  // A * Ainv == 1 mod 2^64
    M = 32768;
    while (M > 4096 && N / M < 2 * (u64)T) M >>= 1;
    nmorsels = (N + M - 1) / M;
    if ((u64)T > nmorsels) T = (int)nmorsels;
    // partition bits: minimise fresh memory (residual arena + offsets + per-thread scratch), with
    // partitions of at most ~8K rows on average and at least 2 per thread
    double best = 1e300; int bestpb = 0;
    for (int pb = 0; pb <= std::min(kb, 18); pb++) {
      u64 PP = 1ull << pb;
      double np = (double)N / PP;
      if (np > 8192 && pb < std::min(kb, 18)) continue;
      if (PP < 2 * (u64)T && pb < kb && pb < 18) continue;
      int rb = kb - pb; int w = std::max(1, (rb + 7) / 8);
      double tab = 0; u64 c = 16; while ((double)c < 1.5 * np) c <<= 1; tab = (double)c * 8;
      double cost = (double)N * w + (double)nmorsels * (PP + 1) * 2 + (double)T * std::max(PP * 4.0, tab);
      if (cost < best) { best = cost; bestpb = pb; }
    }
    pbits = bestpb; P = 1ull << pbits; rbits = kb - pbits;
    rmask = rbits >= 64 ? ~0ull : ((1ull << rbits) - 1);
    W = std::max(1, (rbits + 7) / 8);
    G = std::max<u64>(1, P / (4 * (u64)T));
    ntasks = (P + G - 1) / G;
    u64 np = N / P + 1, tcap = 16;
    while (tcap < 8 * np) tcap <<= 1;
    scratch_bytes = std::max<size_t>(P * sizeof(u32), tcap * 8);
    scratch_bytes = (scratch_bytes + 4095) & ~(size_t)4095;
    size_t arena_bytes = (nmorsels * M * W + 64 + 4095) & ~(size_t)4095;
    size_t offs_bytes = (nmorsels * (P + 1) * sizeof(uint16_t) + 4095) & ~(size_t)4095;
    stack_bytes = 256 << 10;
    char* mem = (char*)map_anon(arena_bytes + offs_bytes + (size_t)T * scratch_bytes + (size_t)(T - 1) * stack_bytes);
    arena = (uint8_t*)mem; offs = (uint16_t*)(mem + arena_bytes);
    scratch = mem + arena_bytes + offs_bytes;
    stacks = scratch + (size_t)T * scratch_bytes;
    if (g_time) fprintf(stderr, "fast: kb=%d pbits=%d rbits=%d W=%d M=%lu morsels=%lu G=%lu tasks=%lu scratch=%zu\n", kb, pbits, rbits, W,
                        (unsigned long)M, (unsigned long)nmorsels, (unsigned long)G, (unsigned long)ntasks, scratch_bytes);
    if (T > 1) { tids = (pthread_t*)calloc(T, sizeof(pthread_t)); maybe_spawn(); maybe_spawn(); }
    work_any(0);
    TMARK("work(t0)");
    int spins = 0;
    while (tasks_done.load(std::memory_order_acquire) < ntasks) spin_wait(spins);
    TMARK("phase2");
    if (g_time && getenv("H5_THREADS")) for (int t = 0; t < T && t < 256; t++) fprintf(stderr, "  t%2d start %.3f p1end %.3f p2start %.3f p2end %.3f\n", t, tm[t][0], tm[t][1], tm[t][2], tm[t][3]);
    if (g_time) { struct rusage ru; getrusage(RUSAGE_SELF, &ru); fprintf(stderr, "minflt %ld\n", ru.ru_minflt); }
    return std::vector<Ent<u64>>(global.e, global.e + global.n);
  }
};
Fast* Fast::self = nullptr;

// ------------------------------------------------------------------------------------------------
// Single-thread engine: count sketch + exact verification (no materialisation of all keys).
//   pass 1: sk[b(key)] += 1 (u8, saturating at 255) -> sk[b] >= min(255, count(g)) for every group g in b
//   pass 2: rows with sk[b] >= L1 are aggregated exactly. Every group with count >= L1 is then exact in
//           the table. If >= 10 of the found groups have count >= L1, they include the top 10: done.
//   pass 3: otherwise c10 = 10th best exact count found (< L1) is a valid lower bound: add rows with
//           c10 <= sk[b] < L1; now every group with count >= c10 is exact and >= 10 of them exist.
// If that would be expensive (c10 small / too many candidate rows) it returns false and the caller
// runs the full partitioned aggregation instead.
struct GrowTable {  // open addressing u64 key -> u64 count, grows at 50% load
  std::vector<u64> k, c; u64 n = 0, mask = 0; int sh = 64;
  void init(u64 cap) { k.assign(cap, ~0ull); c.assign(cap, 0); mask = cap - 1; sh = 64 - bits_for(cap); n = 0; }
  inline u64 slot(u64 key) const { return (mix64(key) >> sh) & mask; }
  void add(u64 key, u64 by) {
    if (2 * (n + 1) > k.size()) grow();
    u64 s = slot(key);
    for (;;) {
      if (k[s] == key) { c[s] += by; return; }
      if (k[s] == ~0ull) { k[s] = key; c[s] = by; n++; return; }
      s = (s + 1) & mask;
    }
  }
  void grow() {
    std::vector<u64> ok = std::move(k), oc = std::move(c);
    init(ok.size() * 2);
    for (size_t i = 0; i < ok.size(); i++) if (ok[i] != ~0ull) add(ok[i], oc[i]);
  }
};

struct SketchEngine {
  const Ctx* ctx = nullptr; KeyFn<u64> keyfn = nullptr; u64 N = 0;
  bool run(std::vector<Ent<u64>>& out) {
    // ~1 key per bucket, L2-sized: the noise of colliding groups stays far below the top counts
    int sbits = 16;
    while (sbits < 21 && (1ull << sbits) < N) sbits++;
    const u64 S = 1ull << sbits; const int ssh = 64 - sbits;
    const u64 GOLD = 0x9E3779B97F4A7C15ull;
    uint8_t* sk = (uint8_t*)map_anon(S + 64);
    u64 buf[1024];
    for (u64 r = 0; r < N; r += 1024) {
      u64 e = std::min(N, r + 1024);
      keyfn(*ctx, r, e, buf);
      for (u64 i = 0; i < e - r; i++) {
        u64 b = (buf[i] * GOLD) >> ssh;
        uint8_t v = sk[b];
        sk[b] = (uint8_t)(v + (v != 255));
      }
    }
    TMARK("sketch pass1");
    auto count_ge = [&](int t) -> u64 {  // number of buckets with value >= t
      u64 c = 0;
#ifdef __AVX512BW__
      const __m512i tv = _mm512_set1_epi8((char)(uint8_t)t);
      for (u64 i = 0; i < S; i += 64)
        c += (u64)__builtin_popcountll(_mm512_cmpge_epu8_mask(_mm512_loadu_si512((const void*)(sk + i)), tv));
#else
      for (u64 i = 0; i < S; i++) c += sk[i] >= t;
#endif
      return c;
    };
    // L1: largest t >= 2 such that at least 64 buckets have value >= t (count_ge is non-increasing)
    int L1 = 2;
#ifdef TEST_L1
    if (true) { L1 = TEST_L1; } else
#endif
    if (count_ge(2) >= 64) {
      int lo = 2, hi = 256;  // count_ge(lo) >= 64, count_ge(hi) < 64 (hi = 256: none)
      while (hi - lo > 1) { int mid = (lo + hi) / 2; if (count_ge(mid) >= 64) lo = mid; else hi = mid; }
      L1 = lo;
    }
    TMARK("sketch L1");
    GrowTable tab; tab.init(4096);
    auto pass = [&](int lo, int hi) {  // aggregate rows whose bucket value is in [lo, hi)
      for (u64 r = 0; r < N; r += 1024) {
        u64 e = std::min(N, r + 1024);
        keyfn(*ctx, r, e, buf);
        for (u64 i = 0; i < e - r; i++) {
          int v = sk[(buf[i] * GOLD) >> ssh];
          if (v >= lo && v < hi) tab.add(buf[i], 1);
        }
      }
    };
    auto top_of = [&]() {
      TopK<u64> top;
      for (size_t i = 0; i < tab.k.size(); i++) if (tab.k[i] != ~0ull) top.add(tab.c[i], tab.k[i]);
      return top;
    };
    pass(L1, 256);
    TopK<u64> top = top_of();
    TMARK("sketch pass2");
    if (!(top.n == LIMIT && top.e[LIMIT - 1].cnt >= (u64)L1)) {
      u64 c10 = top.n == LIMIT ? top.e[LIMIT - 1].cnt : 0;
      if (c10 < 2) return false;  // count-1 groups may matter: full aggregation
      u64 cand = 0;  // rows in buckets with value in [c10, L1)
      for (int v = (int)c10; v < L1; v++) cand += (u64)v * (count_ge(v) - count_ge(v + 1));
      if (cand > N / 8) return false;  // filter not selective enough: full aggregation
      pass((int)c10, L1);
      top = top_of();
      TMARK("sketch pass3");
      if (!(top.n == LIMIT && top.e[LIMIT - 1].cnt >= c10)) return false;  // cannot happen; be safe
    }
    out.assign(top.e, top.e + top.n);
    return true;
  }
};

// ------------------------------------------------------------------------------------------------
static void put_escaped(std::string& o, const std::string& s) {
  for (char ch : s) {
    if (ch == '\\') o += "\\\\";
    else if (ch == '\t') o += "\\t";
    else if (ch == '\n') o += "\\n";
    else o += ch;
  }
}

template <class K>
static void emit(const std::vector<Ent<K>>& res, const adb::Column& uc, const adb::Column& sc, const Ctx& ctx) {
  std::string o;
  const K smask = ctx.sbits ? (((K)1 << ctx.sbits) - 1) : 0;
  for (auto& e : res) {
    u64 ucode = (u64)(e.key >> ctx.ushift);
    u64 m = (u64)((e.key >> ctx.sbits) & 63);
    u64 scode = (u64)(e.key & smask);
    o += std::to_string(uc.value_of(ucode));
    o += '\t';
    o += std::to_string(m);
    o += '\t';
    put_escaped(o, sc.string_of(scode));
    o += '\t';
    o += std::to_string(e.cnt);
    o += '\n';
  }
  fwrite(o.data(), 1, o.size(), stdout);
  fflush(stdout);
  TMARK("emit");
}

int main(int argc, char** argv) {
  if (argc < 3) { fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
  int T = atoi(argv[2]);
  if (T < 1) T = 1;
  adb::Store st = adb::Store::open(argv[1]);
  const u64 N = st.nrows();
  adb::Column uc = st.column("UserID"), tc = st.column("EventTime"), sc = st.column("SearchPhrase");
  if (uc.is_string() || tc.is_string() || !sc.is_string() || tc.enc == adb::Enc::SDICT || uc.enc == adb::Enc::SDICT) {
    fprintf(stderr, "ASSUMPTION VIOLATED: unexpected column types/encodings\n");
    return 3;
  }
  // Codes must lie in [0, ncodes) (format guarantee; the packed key relies on it): check every zone's max.
  for (const adb::Column* c : {&uc, &tc, &sc}) {
    if (c->width == 0) continue;
    for (u64 z = 0; z < c->nzones; z++)
      if (c->zone_max(z) >= c->ncodes) { fprintf(stderr, "ASSUMPTION VIOLATED: %s code >= ncodes\n", c->name.c_str()); return 3; }
  }
  TMARK("open");
  if (N == 0) return 0;

  Ctx ctx{};
  ctx.ucodes = uc.codes(); ctx.uw = uc.width;
  ctx.tcodes = tc.codes(); ctx.tw = tc.width;
  ctx.scodes = sc.codes(); ctx.sw = sc.width;
  std::vector<uint8_t> mlut;
#ifdef TEST_TDICT
  if (true) {
#else
  if (tc.enc == adb::Enc::DICT) {
#endif
    ctx.t_dict = true;
    mlut.resize(tc.ncodes);
    for (u64 c = 0; c < tc.ncodes; c++) {
      int64_t v = tc.value_of(c);
      mlut[c] = (uint8_t)(adb::floor_div(v, 60) - adb::floor_div(v, 3600) * 60);
    }
    ctx.mlut = mlut.data();
  } else {
    int64_t r = tc.base % 3600; if (r < 0) r += 3600;
    ctx.b3600 = (u64)r;
    ctx.t32ok = tc.width <= 4 && tc.ncodes <= (1ull << 32) && (tc.ncodes - 1) + (u64)r < (1ull << 32);
  }
  int ub = bits_for(uc.ncodes), sb = bits_for(sc.ncodes);
  ctx.sbits = sb; ctx.ushift = 6 + sb;
  const int kb = ub + 6 + sb;
  KeyFn<u64> kf64 = ctx.t_dict ? keys_generic<u64> : pick_u<u64>(ctx.uw, ctx.tw, ctx.sw);
  if (kb <= 63 && T == 1 && !getenv("H5_GENERIC") && !getenv("H5_NOSKETCH")) {
    SketchEngine SE; SE.ctx = &ctx; SE.keyfn = kf64; SE.N = N;
    std::vector<Ent<u64>> res;
    if (SE.run(res)) { emit(res, uc, sc, ctx); _exit(0); }
    TMARK("sketch fallback");
  }
  if (kb <= 63 && !getenv("H5_GENERIC")) {
    auto* E = new Fast();
    E->ctx = &ctx; E->N = N; E->T = T; E->kb = kb;
    E->keyfn = ctx.t_dict ? keys_generic<u64> : pick_u<u64>(ctx.uw, ctx.tw, ctx.sw);
    auto res = E->run();
    emit(res, uc, sc, ctx);
  } else if (kb <= 63 && !getenv("H5_WIDE")) {  // generic chunk-list engine (testing aid)
    auto* E = new Engine<u64>();
    E->ctx = &ctx; E->N = N; E->T = T; E->keybits = kb;
    E->keyfn = ctx.t_dict ? keys_generic<u64> : pick_u<u64>(ctx.uw, ctx.tw, ctx.sw);
    auto res = E->run();
    emit(res, uc, sc, ctx);
  } else {
    if (kb > 127) { fprintf(stderr, "ASSUMPTION VIOLATED: group key wider than 127 bits\n"); return 3; }
    auto* E = new Engine<u128>();
    E->ctx = &ctx; E->N = N; E->T = T; E->keybits = kb;
    E->keyfn = keys_generic<u128>;
    auto res = E->run();
    emit(res, uc, sc, ctx);
  }
  _exit(0);  // worker threads may still be winding down; nothing to clean up
}
