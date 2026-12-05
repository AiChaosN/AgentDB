// AgentDB E3 transaction engine.  See REPORT.md for the design.
//   ./txn load <csv_dir> <db_dir>
//   ./txn run  <db_dir> <stream_file> [--fsync]
//   ./txn dump <db_dir>
//   ./txn info <db_dir>
//
// Storage: fixed-width record arrays + a text heap in MAP_SHARED files; static hash indexes for the initially
// loaded keys; new orders are appended (their keys are a dense sequence, so they need no index).
// Commit protocol: physical redo record (all byte ranges the transaction writes) appended to a ring in the
// MAP_SHARED file `wal` with a CRC; only after the record is complete (and fdatasync'ed with --fsync) are the
// writes applied in place.  Recovery replays every valid record after the last checkpoint (idempotent).
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <nmmintrin.h>

typedef int64_t i64;
typedef int32_t i32;
typedef uint64_t u64;
typedef uint32_t u32;
typedef uint16_t u16;
typedef uint8_t u8;

[[noreturn]] static void die(const char* fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  fprintf(stderr, "txn: ");
  vfprintf(stderr, fmt, ap);
  fprintf(stderr, "\n");
  va_end(ap);
  _exit(2);
}
#define CBAR() asm volatile("" ::: "memory")
#define LIKELY(x) __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

static const u32 NONE = 0xFFFFFFFFu;
static int g_threads = 16;

// ------------------------------------------------------------------------------------------------ records
// Immutable row parts and the few mutable columns live in separate arrays, so that the random in-place updates
// of the workload dirty as few page-cache pages as possible.
struct CustRec {            // 32 bytes, immutable
  i64 key;
  u64 txt;                  // heap offset of "name|address", "phone", "mktsegment|comment"
  i32 nation;
  u32 la, lb, lc;           // lengths of the three text segments
};
struct CustMut {            // 16 bytes, mutable
  i64 acct;                 // cents
  u32 co_head;              // first CO bucket (0 = none)
  u32 pad;
};
struct OrderRec {           // 64 bytes, immutable once written
  i64 key;
  i64 cust;
  i64 total;                // cents
  u64 txt;                  // heap offset of "priority|clerk" then comment
  u32 lstart, lcount;       // lineitem range
  u32 date;                 // YYYYMMDD
  u32 cidx;                 // customer index
  i32 shippri;
  u32 la, lb;
  u32 pad;
};
struct OrdMut { char status; u8 deleted; };   // 2 bytes, mutable
struct LineRec {            // 80 bytes, immutable once written (l_shipdate / l_linestatus live in their own arrays)
  i64 partkey, suppkey, linenumber, qty, price, disc, tax;
  u64 txt;                  // "shipinstruct|shipmode|comment"
  u32 tlen;
  u32 commitdate, receiptdate;
  char returnflag;
  u8 pad[3];
};
struct CoEnt { i64 key; u32 date; u32 pad; };
static const u32 BK = 7;
struct Bucket { u32 next, n; u64 pad; CoEnt e[BK]; };   // 128 bytes: per-customer chain of (orderkey, date)
struct Slot { i64 key; u32 idx; u32 used; };
struct Counters { u64 n_orders, n_lines, heap_used, co_used; i64 L; u64 pad[3]; };
struct Meta {
  u64 magic, version, n_cust, n_orders0;
  i64 base_key;             // first key of the NewOrder sequence = max(initial o_orderkey) + 1
  u32 cbits, obits;
  u64 pad0[2];
  Counters c;               // offset 64, changed only through logged writes
  u64 ckpt_seq;             // offset 128, written directly at checkpoints
  u64 pad1[7];
};
static_assert(sizeof(CustRec) == 32, "CustRec");
static_assert(sizeof(CustMut) == 16, "CustMut");
static_assert(sizeof(OrderRec) == 64, "OrderRec");
static_assert(sizeof(OrdMut) == 2, "OrdMut");
static_assert(sizeof(LineRec) == 80, "LineRec");
static_assert(sizeof(Bucket) == 128, "Bucket");
static_assert(sizeof(Meta) == 192, "Meta");
static const u64 META_MAGIC = 0x3242444567416531ULL;
static const u32 REC_MAGIC = 0x52454344u;

static inline u64 hsh(i64 k, u32 bits) { return ((u64)k * 0x9E3779B97F4A7C15ULL) >> (64 - bits); }
static inline u32 hfind(const Slot* t, u32 bits, i64 k) {
  u64 m = (1ULL << bits) - 1, h = hsh(k, bits);
  for (;;) {
    const Slot& s = t[h];
    if (!s.used) return NONE;
    if (s.key == k) return s.idx;
    h = (h + 1) & m;
  }
}
static void hins_atomic(Slot* t, u32 bits, i64 k, u32 idx) {   // distinct keys guaranteed by caller
  u64 m = (1ULL << bits) - 1, h = hsh(k, bits);
  for (;;) {
    u32 z = 0;
    if (__atomic_compare_exchange_n(&t[h].used, &z, 1u, false, __ATOMIC_ACQ_REL, __ATOMIC_RELAXED)) {
      t[h].key = k;
      t[h].idx = idx;
      return;
    }
    h = (h + 1) & m;
  }
}
static u32 bits_for(u64 n) {
  u32 b = 4;
  while ((1ULL << b) < 2 * n) b++;
  return b;
}

// ------------------------------------------------------------------------------------------------ number formatting
static inline char* put_u64(char* o, u64 v) {
  char t[24];
  int n = 0;
  do { t[n++] = (char)('0' + v % 10); v /= 10; } while (v);
  while (n) *o++ = t[--n];
  return o;
}
static inline char* put_i64(char* o, i64 v) {
  if (v < 0) { *o++ = '-'; return put_u64(o, (u64)0 - (u64)v); }
  return put_u64(o, (u64)v);
}
static inline char* put_money(char* o, i64 c) {
  u64 a;
  if (c < 0) { *o++ = '-'; a = (u64)0 - (u64)c; } else a = (u64)c;
  o = put_u64(o, a / 100);
  u32 r = (u32)(a % 100);
  o[0] = '.'; o[1] = (char)('0' + r / 10); o[2] = (char)('0' + r % 10);
  return o + 3;
}
static inline char* put_date(char* o, u32 d) {
  u32 y = d / 10000, m = d / 100 % 100, dd = d % 100;
  o[0] = (char)('0' + y / 1000); o[1] = (char)('0' + y / 100 % 10); o[2] = (char)('0' + y / 10 % 10);
  o[3] = (char)('0' + y % 10); o[4] = '-'; o[5] = (char)('0' + m / 10); o[6] = (char)('0' + m % 10); o[7] = '-';
  o[8] = (char)('0' + dd / 10); o[9] = (char)('0' + dd % 10);
  return o + 10;
}
static inline char* put_str(char* o, const char* s, size_t n) { memcpy(o, s, n); return o + n; }

// ------------------------------------------------------------------------------------------------ parsing
// Integers: optional sign, decimal digits (what int() of the reference accepts for well-formed input).
static inline i64 p_int(const char* s, const char* e) {
  bool neg = false;
  if (s < e && (*s == '-' || *s == '+')) { neg = *s == '-'; s++; }
  if (s == e) die("bad integer");
  u64 v = 0;
  for (; s < e; s++) {
    unsigned d = (unsigned)(*s - '0');
    if (d > 9) die("bad integer");
    v = v * 10 + d;
  }
  return neg ? -(i64)v : (i64)v;
}
// Money -> cents with the reference's rule: int(a)*100 + int((b+"00")[:2]).
static inline i64 p_money(const char* s, const char* e) {
  bool neg = false;
  if (s < e && *s == '-') { neg = true; s++; }
  else if (s < e && *s == '+') s++;
  const char* dot = s;
  while (dot < e && *dot != '.') dot++;
  if (dot == s) die("bad decimal");
  u64 a = 0;
  for (const char* q = s; q < dot; q++) {
    unsigned d = (unsigned)(*q - '0');
    if (d > 9) die("bad decimal");
    a = a * 10 + d;
  }
  u64 f = 0;
  if (dot < e) {
    const char* q = dot + 1;
    for (const char* r = q; r < e; r++) if ((unsigned)(*r - '0') > 9) die("bad decimal");
    unsigned d0 = q < e ? (unsigned)(q[0] - '0') : 0, d1 = q + 1 < e ? (unsigned)(q[1] - '0') : 0;
    f = d0 * 10 + d1;
  }
  i64 v = (i64)(a * 100 + f);
  return neg ? -v : v;
}
// Dates must be spelled DDDD-DD-DD (DATA.md / TXN_SPEC.md); stored as YYYYMMDD, whose integer order equals the
// byte order of the text the reference compares.
static inline u32 p_date(const char* s, const char* e) {
  if (e - s != 10 || s[4] != '-' || s[7] != '-') die("unsupported date spelling '%.*s'", (int)(e - s), s);
  u32 v = 0;
  for (int i = 0; i < 10; i++) {
    if (i == 4 || i == 7) continue;
    unsigned d = (unsigned)(s[i] - '0');
    if (d > 9) die("unsupported date spelling '%.*s'", (int)(e - s), s);
    v = v * 10 + d;
  }
  return v;
}
static inline int split(const char* s, const char* e, char sep, const char** fs, const char** fe, int maxf) {
  int n = 0;
  const char* st = s;
  for (const char* q = s;; q++) {
    if (q == e || *q == sep) {
      if (n < maxf) { fs[n] = st; fe[n] = q; }
      n++;
      if (q == e) break;
      st = q + 1;
    }
  }
  return n;
}
static u32 crc32c(const char* p, size_t n) {
  u64 c = 0xFFFFFFFFu;
  while (n >= 8) { u64 v; memcpy(&v, p, 8); c = _mm_crc32_u64(c, v); p += 8; n -= 8; }
  u32 c32 = (u32)c;
  while (n--) c32 = _mm_crc32_u8(c32, (u8)*p++);
  return c32 ^ 0xFFFFFFFFu;
}

// ------------------------------------------------------------------------------------------------ threads
template <class F> static void par_for(size_t n, F f, int threads = 0) {
  if (threads <= 0) threads = g_threads;
  if (n == 0) return;
  if (threads == 1 || n == 1) { for (size_t i = 0; i < n; i++) f(i); return; }
  std::atomic<size_t> next(0);
  std::vector<std::thread> th;
  int t = (int)std::min<size_t>(threads, n);
  for (int k = 0; k < t; k++)
    th.emplace_back([&] { for (size_t i; (i = next.fetch_add(1)) < n;) f(i); });
  for (auto& x : th) x.join();
}
template <class T> static T* alloc_arr(size_t n) {   // uninitialised array
  T* p = (T*)malloc(std::max<size_t>(n, 1) * sizeof(T));
  if (!p) die("out of memory");
  return p;
}

// ------------------------------------------------------------------------------------------------ database files
enum { F_META, F_CUST, F_CMUT, F_ORD, F_OMUT, F_LINE, F_LSD, F_LLS, F_HEAP, F_COB, F_CIDX, F_OIDX, F_WAL, NF };
static const char* FNAME[NF] = {"meta", "customer", "customer_mut", "orders", "orders_mut", "lineitem",
                                "lineitem_shipdate", "lineitem_status", "heap", "co_buckets", "cust_index",
                                "order_index", "wal"};
static const u64 RING_DEFAULT = 256ULL << 10, RING_FSYNC = 64ULL << 20;

struct WS {                 // write set of the running transaction (redo payload)
  std::vector<char> b = std::vector<char>(1 << 16);
  size_t n = 0;
  u32 nent = 0;
  inline void put(u32 f, u64 off, const void* src, u32 len) {
    u32 pl = (len + 7) & ~7u;
    if (UNLIKELY(n + 16 + pl > b.size())) b.resize(std::max(b.size() * 2, n + 16 + pl));
    char* p = b.data() + n;
    memcpy(p, &f, 4); memcpy(p + 4, &len, 4); memcpy(p + 8, &off, 8);
    memcpy(p + 16, src, len);
    if (pl > len) memset(p + 16 + len, 0, pl - len);
    n += 16 + pl;
    nent++;
  }
};

struct DB {
  std::string dir;
  int fd[NF];
  char* base[NF];
  u64 cap[NF];
  bool fsync_mode = false, need_sync = false;
  u64 wal_off = 0, next_seq = 1, ring_limit = RING_DEFAULT;
  WS ws;

  Meta* M() const { return (Meta*)base[F_META]; }
  CustRec* cust(u32 i) const { return (CustRec*)base[F_CUST] + i; }
  CustMut* cmut(u32 i) const { return (CustMut*)base[F_CMUT] + i; }
  OrderRec* ord(u32 i) const { return (OrderRec*)base[F_ORD] + i; }
  OrdMut* omut(u32 i) const { return (OrdMut*)base[F_OMUT] + i; }
  LineRec* line(u64 i) const { return (LineRec*)base[F_LINE] + i; }
  u32* lsd(u64 i) const { return (u32*)base[F_LSD] + i; }
  char* lls(u64 i) const { return base[F_LLS] + i; }
  Bucket* bucket(u32 i) const { return (Bucket*)base[F_COB] + i; }

  void open_files(const std::string& d, bool create) {
    dir = d;
    for (int f = 0; f < NF; f++) {
      std::string p = d + "/" + FNAME[f];
      fd[f] = ::open(p.c_str(), O_RDWR | (create ? O_CREAT | O_TRUNC : 0), 0644);
      if (fd[f] < 0) die("open %s: %s", p.c_str(), strerror(errno));
      base[f] = nullptr;
      cap[f] = 0;
      if (!create) {
        struct stat st;
        if (fstat(fd[f], &st)) die("fstat");
        if (st.st_size > 0) {
          cap[f] = (u64)st.st_size;
          void* m = mmap(nullptr, cap[f], PROT_READ | PROT_WRITE, MAP_SHARED, fd[f], 0);
          if (m == MAP_FAILED) die("mmap %s: %s", p.c_str(), strerror(errno));
          base[f] = (char*)m;
        }
      }
    }
    if (!create) {
      if (cap[F_META] < sizeof(Meta) || M()->magic != META_MAGIC) die("%s is not a txn database", d.c_str());
    }
  }
  void setcap(int f, u64 nc) {
    nc = (nc + (1ULL << 16) - 1) & ~((1ULL << 16) - 1);
    if (nc <= cap[f]) return;
    if (ftruncate(fd[f], (off_t)nc)) die("ftruncate %s: %s", FNAME[f], strerror(errno));
    void* m = base[f] ? mremap(base[f], cap[f], nc, MREMAP_MAYMOVE)
                      : mmap(nullptr, nc, PROT_READ | PROT_WRITE, MAP_SHARED, fd[f], 0);
    if (m == MAP_FAILED) die("map %s: %s", FNAME[f], strerror(errno));
    base[f] = (char*)m;
    cap[f] = nc;
  }
  inline void ensure(int f, u64 need) {
    if (UNLIKELY(need > cap[f])) setcap(f, std::max(need + need / 8, cap[f] * 2));
  }

  void apply(const char* p, const char* e) {
    while (p < e) {
      u32 f, len;
      u64 off;
      memcpy(&f, p, 4); memcpy(&len, p + 4, 4); memcpy(&off, p + 8, 8);
      if (UNLIKELY(f >= F_WAL)) die("corrupt redo record");
      ensure((int)f, off + len);
      memcpy(base[f] + off, p + 16, len);
      p += 16 + ((len + 7) & ~7u);
    }
  }
  // Replays every complete record (CRC ok, consecutive sequence numbers) written after the last checkpoint.
  // Idempotent; leaves the ring untouched so the next writer appends behind the last valid record.
  void recover() {
    u64 exp = M()->ckpt_seq + 1, off = 0;
    while (off + 32 <= cap[F_WAL]) {
      const char* r = base[F_WAL] + off;
      u32 magic, crc, len, flags;
      u64 seq;
      memcpy(&magic, r, 4); memcpy(&crc, r + 4, 4); memcpy(&seq, r + 8, 8); memcpy(&len, r + 16, 4);
      memcpy(&flags, r + 24, 4);
      if (magic != REC_MAGIC || seq != exp || len < 32 || (len & 7) || off + len > cap[F_WAL]) break;
      if (crc32c(r + 8, len - 8) != crc) break;
      if (flags & 1) need_sync = true;
      apply(r + 32, r + len);
      off += len;
      exp++;
    }
    wal_off = off;
    next_seq = exp;
  }
  void sync_data() {
    for (int f = 0; f < F_WAL; f++)
      if (fdatasync(fd[f])) die("fdatasync %s: %s", FNAME[f], strerror(errno));
  }
  void checkpoint() {
    bool s = fsync_mode || need_sync;
    if (s) sync_data();
    CBAR();
    *(volatile u64*)&M()->ckpt_seq = next_seq - 1;
    CBAR();
    if (s && fdatasync(fd[F_META])) die("fdatasync meta");
    need_sync = false;
    wal_off = 0;
  }
  // Commit point: the record (payload, then the 8-byte magic+CRC word) is in the MAP_SHARED ring.
  void commit() {
    u64 len = 32 + ws.n;
    if (wal_off + len > ring_limit && wal_off > 0) checkpoint();
    ensure(F_WAL, wal_off + len);
    char* r = base[F_WAL] + wal_off;
    memcpy(r + 32, ws.b.data(), ws.n);
    u32 hdr[6] = {(u32)next_seq, (u32)(next_seq >> 32), (u32)len, ws.nent, fsync_mode ? 1u : 0u, 0};
    memcpy(r + 8, hdr, 24);
    u32 crc = crc32c(r + 8, len - 8);
    CBAR();
    *(volatile u64*)r = (u64)REC_MAGIC | ((u64)crc << 32);
    CBAR();
    if (fsync_mode && fdatasync(fd[F_WAL])) die("fdatasync wal: %s", strerror(errno));
    apply(ws.b.data(), ws.b.data() + ws.n);
    wal_off += len;
    next_seq++;
    ws.n = 0;
    ws.nent = 0;
  }

  // ---------------------------------------------------------------------------------------------- lookups
  inline u32 cust_find(i64 k) const {
    return hfind((const Slot*)base[F_CIDX], M()->cbits, k);
  }
  inline u32 order_find(i64 k) const {
    const Meta* m = M();
    u32 idx;
    if (k >= m->base_key) {
      u64 d = (u64)(k - m->base_key);
      if (d >= m->c.n_orders - m->n_orders0) return NONE;
      idx = (u32)(m->n_orders0 + d);
    } else {
      idx = hfind((const Slot*)base[F_OIDX], m->obits, k);
      if (idx == NONE) return NONE;
    }
    return omut(idx)->deleted ? NONE : idx;
  }
};

// ------------------------------------------------------------------------------------------------ output
struct Out {
  std::vector<char> b = std::vector<char>(1 << 21);
  size_t n = 0;
  int fd = 1;
  void flush() {
    size_t o = 0;
    while (o < n) {
      ssize_t w = ::write(fd, b.data() + o, n - o);
      if (w < 0) { if (errno == EINTR) continue; die("write: %s", strerror(errno)); }
      o += (size_t)w;
    }
    n = 0;
  }
  inline char* reserve(size_t k) {
    if (UNLIKELY(n + k > b.size())) { flush(); if (k > b.size()) b.resize(k); }
    return b.data() + n;
  }
  inline void commit_to(char* e) { n = (size_t)(e - b.data()); if (n >= (1 << 20)) flush(); }
  void lit(const char* s) { size_t k = strlen(s); char* o = reserve(k); memcpy(o, s, k); commit_to(o + k); }
};

// ------------------------------------------------------------------------------------------------ load
struct InFile { const char* p = ""; size_t n = 0; };
static InFile map_input(const std::string& path) {
  InFile r;
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) die("open %s: %s", path.c_str(), strerror(errno));
  struct stat st;
  fstat(fd, &st);
  if (st.st_size > 0) {
    void* m = mmap(nullptr, (size_t)st.st_size, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0);
    if (m == MAP_FAILED) die("mmap %s", path.c_str());
    r.p = (const char*)m;
    r.n = (size_t)st.st_size;
  }
  close(fd);
  return r;
}
// Parses all lines of a file in parallel; fn(line_begin, line_end, row&) for row i = i-th line of the file.
template <class R, class F> static R* parse_lines(const InFile& in, size_t& nrows, F fn) {
  int parts = g_threads * 8;
  std::vector<size_t> b{0};
  for (int i = 1; i < parts; i++) {
    size_t pos = in.n / parts * i;
    if (pos <= b.back()) continue;
    const char* q = (const char*)memchr(in.p + pos, '\n', in.n - pos);
    pos = q ? (size_t)(q - in.p) + 1 : in.n;
    if (pos > b.back() && pos < in.n) b.push_back(pos);
  }
  b.push_back(in.n);
  size_t C = b.size() - 1;
  std::vector<size_t> cnt(C + 1, 0);
  par_for(C, [&](size_t c) {
    size_t k = 0;
    const char* s = in.p + b[c];
    const char* e = in.p + b[c + 1];
    while (s < e) {
      const char* q = (const char*)memchr(s, '\n', (size_t)(e - s));
      k++;
      s = q ? q + 1 : e;
    }
    cnt[c + 1] = k;
  });
  for (size_t c = 0; c < C; c++) cnt[c + 1] += cnt[c];
  nrows = cnt[C];
  R* out = alloc_arr<R>(nrows);
  par_for(C, [&](size_t c) {
    size_t i = cnt[c];
    const char* s = in.p + b[c];
    const char* e = in.p + b[c + 1];
    while (s < e) {
      const char* q = (const char*)memchr(s, '\n', (size_t)(e - s));
      const char* le = q ? q : e;
      fn(s, le, out[i++]);
      s = q ? q + 1 : e;
    }
  });
  return out;
}
struct KeyIdx { i64 key; u64 idx; };
// Returns the permutation that sorts rows by key (identity if already sorted); dies on duplicate keys.
static std::vector<u32> sort_perm(size_t n, const std::function<i64(size_t)>& key, const char* what) {
  std::vector<u32> perm(n);
  std::atomic<bool> sorted(true);
  size_t C = std::max<size_t>(1, std::min<size_t>(n / 4096 + 1, (size_t)g_threads * 4));
  par_for(C, [&](size_t c) {
    size_t a = n * c / C, e = n * (c + 1) / C;
    for (size_t i = a; i < e; i++) {
      perm[i] = (u32)i;
      if (i > 0 && key(i - 1) >= key(i)) sorted = false;
    }
  });
  if (sorted) return perm;
  std::vector<KeyIdx> v(n);
  par_for(C, [&](size_t c) {
    size_t a = n * c / C, e = n * (c + 1) / C;
    for (size_t i = a; i < e; i++) v[i] = {key(i), i};
  });
  auto cmp = [](const KeyIdx& x, const KeyIdx& y) { return x.key < y.key; };
  // parallel sort: sort P runs, then merge pairwise
  size_t P = 1;
  while (P < (size_t)g_threads && n / (P * 2) >= 65536) P *= 2;
  std::vector<size_t> bd(P + 1);
  for (size_t i = 0; i <= P; i++) bd[i] = n * i / P;
  par_for(P, [&](size_t i) { std::sort(v.begin() + bd[i], v.begin() + bd[i + 1], cmp); });
  std::vector<KeyIdx> tmp(n);
  for (size_t w = 1; w < P; w *= 2) {
    par_for(P / (2 * w), [&](size_t j) {
      size_t a = bd[2 * w * j], m = bd[2 * w * j + w], e = bd[2 * w * (j + 1)];
      std::merge(v.begin() + a, v.begin() + m, v.begin() + m, v.begin() + e, tmp.begin() + a, cmp);
    });
    v.swap(tmp);
  }
  for (size_t i = 0; i < n; i++) {
    if (i > 0 && v[i - 1].key == v[i].key) die("duplicate %s key %lld", what, (long long)v[i].key);
    perm[i] = (u32)v[i].idx;
  }
  return perm;
}

struct CustTmp { i64 key, acct; i32 nation; u32 la, lb, lc; u64 oa, ob, oc; };
struct OrdTmp { i64 key, cust, total; i32 shippri; u32 date; u32 la, lb; u64 oa, ob; char status; };
struct LineTmp { LineRec r; i64 okey; u32 oidx; u32 shipdate; char linestatus; };

static u32 len32(const char* s, const char* e) {
  if ((u64)(e - s) > 0xFFFFFFF0ULL) die("text field too long");
  return (u32)(e - s);
}
static i32 int32_checked(i64 v) {
  if (v < INT32_MIN || v > INT32_MAX) die("INTEGER value out of range");
  return (i32)v;
}
static u64 slack(u64 bytes) { return bytes + bytes / 4 + (4 << 20); }

static void cmd_load(const char* csv, const char* dirp) {
  std::string dir = dirp, cdir = csv;
  if (mkdir(dir.c_str(), 0755) && errno != EEXIST) die("mkdir %s: %s", dirp, strerror(errno));
  DB db;
  db.open_files(dir, true);
  InFile fc = map_input(cdir + "/customer.tbl"), fo = map_input(cdir + "/orders.tbl"),
         fl = map_input(cdir + "/lineitem.tbl");

  // ---- parse (parallel, input order)
  size_t nc, no, nl;
  CustTmp* ct = parse_lines<CustTmp>(fc, nc, [&](const char* s, const char* e, CustTmp& r) {
    const char *fs[8], *fe[8];
    if (split(s, e, '|', fs, fe, 8) != 8) die("customer.tbl: expected 8 fields");
    r.key = p_int(fs[0], fe[0]);
    r.oa = (u64)(fs[1] - fc.p); r.la = len32(fs[1], fe[2]);
    r.nation = int32_checked(p_int(fs[3], fe[3]));
    r.ob = (u64)(fs[4] - fc.p); r.lb = len32(fs[4], fe[4]);
    r.acct = p_money(fs[5], fe[5]);
    r.oc = (u64)(fs[6] - fc.p); r.lc = len32(fs[6], e);
  });
  OrdTmp* ot = parse_lines<OrdTmp>(fo, no, [&](const char* s, const char* e, OrdTmp& r) {
    const char *fs[9], *fe[9];
    if (split(s, e, '|', fs, fe, 9) != 9) die("orders.tbl: expected 9 fields");
    r.key = p_int(fs[0], fe[0]);
    r.cust = p_int(fs[1], fe[1]);
    if (fe[2] - fs[2] != 1) die("orders.tbl: o_orderstatus must be one byte");
    r.status = *fs[2];
    r.total = p_money(fs[3], fe[3]);
    r.date = p_date(fs[4], fe[4]);
    r.oa = (u64)(fs[5] - fo.p); r.la = len32(fs[5], fe[6]);
    r.shippri = int32_checked(p_int(fs[7], fe[7]));
    r.ob = (u64)(fs[8] - fo.p); r.lb = len32(fs[8], e);
  });
  LineTmp* lt = parse_lines<LineTmp>(fl, nl, [&](const char* s, const char* e, LineTmp& t) {
    const char *fs[16], *fe[16];
    if (split(s, e, '|', fs, fe, 16) != 16) die("lineitem.tbl: expected 16 fields");
    LineRec& r = t.r;
    t.okey = p_int(fs[0], fe[0]);
    r.partkey = p_int(fs[1], fe[1]);
    r.suppkey = p_int(fs[2], fe[2]);
    r.linenumber = p_int(fs[3], fe[3]);
    r.qty = p_money(fs[4], fe[4]);
    r.price = p_money(fs[5], fe[5]);
    r.disc = p_money(fs[6], fe[6]);
    r.tax = p_money(fs[7], fe[7]);
    if (fe[8] - fs[8] != 1 || fe[9] - fs[9] != 1) die("lineitem.tbl: flags must be one byte");
    r.returnflag = *fs[8];
    t.linestatus = *fs[9];
    r.pad[0] = r.pad[1] = r.pad[2] = 0;
    t.shipdate = p_date(fs[10], fe[10]);
    r.commitdate = p_date(fs[11], fe[11]);
    r.receiptdate = p_date(fs[12], fe[12]);
    r.txt = (u64)(fs[13] - fl.p);
    r.tlen = len32(fs[13], e);
  });
  if (nc >= NONE || no >= NONE || nl >= NONE) die("table too large for 32-bit row indexes");

  // ---- sort customers and orders by key (no-op when the input is already sorted)
  std::vector<u32> cperm = sort_perm(nc, [&](size_t i) { return ct[i].key; }, "customer");
  std::vector<u64> coff(nc + 1, 0);
  for (size_t i = 0; i < nc; i++) { const CustTmp& t = ct[cperm[i]]; coff[i + 1] = coff[i] + t.la + t.lb + t.lc; }
  u64 heap_c = coff[nc];
  std::vector<u32> operm = sort_perm(no, [&](size_t i) { return ot[i].key; }, "orders");
  std::vector<u64> ooff(no + 1, 0);
  for (size_t i = 0; i < no; i++) { const OrdTmp& t = ot[operm[i]]; ooff[i + 1] = ooff[i] + t.la + t.lb; }
  u64 heap_o = ooff[no];

  u32 cbits = bits_for(nc), obits = bits_for(no);
  db.setcap(F_META, 4096);
  db.setcap(F_CUST, nc * sizeof(CustRec) + 4096);
  db.setcap(F_CMUT, nc * sizeof(CustMut) + 4096);
  db.setcap(F_CIDX, (sizeof(Slot) << cbits));
  db.setcap(F_OIDX, (sizeof(Slot) << obits));
  db.setcap(F_ORD, slack(no * sizeof(OrderRec)));
  db.setcap(F_OMUT, slack(no * sizeof(OrdMut)));
  db.setcap(F_WAL, RING_DEFAULT);
  Slot* cidx = (Slot*)db.base[F_CIDX];
  Slot* oidx = (Slot*)db.base[F_OIDX];
  size_t CH = (size_t)g_threads * 8;
  par_for(CH, [&](size_t c) {
    for (size_t i = nc * c / CH, e = nc * (c + 1) / CH; i < e; i++) {
      const CustTmp& t = ct[cperm[i]];
      CustRec& r = *db.cust((u32)i);
      r.key = t.key; r.txt = coff[i]; r.nation = t.nation; r.la = t.la; r.lb = t.lb; r.lc = t.lc;
      CustMut& m = *db.cmut((u32)i);
      m.acct = t.acct; m.co_head = 0; m.pad = 0;
      hins_atomic(cidx, cbits, t.key, (u32)i);
    }
  });
  i64 base_key = no ? ot[operm[no - 1]].key + 1 : 1;
  std::vector<u32> ocnt(nc, 0);   // orders per customer
  par_for(CH, [&](size_t c) {
    for (size_t i = no * c / CH, e = no * (c + 1) / CH; i < e; i++) {
      const OrdTmp& t = ot[operm[i]];
      OrderRec& r = *db.ord((u32)i);
      r.key = t.key; r.cust = t.cust; r.total = t.total; r.txt = heap_c + ooff[i];
      r.lstart = 0; r.lcount = 0; r.date = t.date; r.shippri = t.shippri; r.la = t.la; r.lb = t.lb; r.pad = 0;
      OrdMut& m = *db.omut((u32)i);
      m.status = t.status; m.deleted = 0;
      u32 ci = hfind(cidx, cbits, t.cust);
      if (ci == NONE) die("order %lld references missing customer %lld", (long long)t.key, (long long)t.cust);
      r.cidx = ci;
      __atomic_fetch_add(&ocnt[ci], 1u, __ATOMIC_RELAXED);
      hins_atomic(oidx, obits, t.key, (u32)i);
    }
  });

  // ---- lineitems: map to order, counting sort by order, then by linenumber inside an order
  std::vector<u32> lcnt(no + 1, 0);
  par_for(CH, [&](size_t c) {
    for (size_t i = nl * c / CH, e = nl * (c + 1) / CH; i < e; i++) {
      u32 oi = hfind(oidx, obits, lt[i].okey);
      if (oi == NONE) die("lineitem references missing order %lld", (long long)lt[i].okey);
      lt[i].oidx = oi;
      __atomic_fetch_add(&lcnt[oi], 1u, __ATOMIC_RELAXED);
    }
  });
  std::vector<u32> lstart(no + 1, 0);
  for (size_t i = 0; i < no; i++) lstart[i + 1] = lstart[i] + lcnt[i];
  std::vector<u32> fill(no, 0);
  u32* lperm = alloc_arr<u32>(nl);   // final position -> parsed row
  par_for(CH, [&](size_t c) {
    for (size_t i = nl * c / CH, e = nl * (c + 1) / CH; i < e; i++) {
      u32 oi = lt[i].oidx;
      lperm[lstart[oi] + __atomic_fetch_add(&fill[oi], 1u, __ATOMIC_RELAXED)] = (u32)i;
    }
  });
  par_for(CH, [&](size_t c) {
    for (size_t i = no * c / CH, e = no * (c + 1) / CH; i < e; i++) {
      OrderRec& o = *db.ord((u32)i);
      o.lstart = lstart[i];
      o.lcount = lcnt[i];
      u32* P = lperm + lstart[i];
      for (u32 a = 1; a < lcnt[i]; a++) {   // insertion sort by linenumber (orders have few lines)
        u32 x = P[a];
        u32 b = a;
        while (b > 0 && lt[P[b - 1]].r.linenumber > lt[x].r.linenumber) { P[b] = P[b - 1]; b--; }
        P[b] = x;
      }
      for (u32 a = 1; a < lcnt[i]; a++)
        if (lt[P[a - 1]].r.linenumber == lt[P[a]].r.linenumber)
          die("duplicate lineitem key (%lld,%lld)", (long long)o.key, (long long)lt[P[a]].r.linenumber);
    }
  });
  // lineitem text offsets (in final order) via chunked prefix sums
  std::vector<u64> lpart(CH + 1, 0);
  par_for(CH, [&](size_t c) {
    u64 s = 0;
    for (size_t i = nl * c / CH, e = nl * (c + 1) / CH; i < e; i++) s += lt[lperm[i]].r.tlen;
    lpart[c + 1] = s;
  });
  for (size_t c = 0; c < CH; c++) lpart[c + 1] += lpart[c];
  u64 heap_l = lpart[CH];
  u64 heap_total = heap_c + heap_o + heap_l;
  db.setcap(F_HEAP, slack(heap_total));
  db.setcap(F_LINE, slack(nl * sizeof(LineRec)));
  db.setcap(F_LSD, slack(nl * 4));
  db.setcap(F_LLS, slack(nl));
  char* heap = db.base[F_HEAP];
  par_for(CH, [&](size_t c) {
    u64 off = heap_c + heap_o + lpart[c];
    for (size_t i = nl * c / CH, e = nl * (c + 1) / CH; i < e; i++) {
      const LineTmp& t = lt[lperm[i]];
      LineRec* r = db.line(i);
      *r = t.r;
      memcpy(heap + off, fl.p + t.r.txt, t.r.tlen);
      r->txt = off;
      off += t.r.tlen;
      *db.lsd(i) = t.shipdate;
      *db.lls(i) = t.linestatus;
    }
    for (size_t i = nc * c / CH, e = nc * (c + 1) / CH; i < e; i++) {
      const CustTmp& t = ct[cperm[i]];
      char* d = heap + coff[i];
      memcpy(d, fc.p + t.oa, t.la); memcpy(d + t.la, fc.p + t.ob, t.lb); memcpy(d + t.la + t.lb, fc.p + t.oc, t.lc);
    }
    for (size_t i = no * c / CH, e = no * (c + 1) / CH; i < e; i++) {
      const OrdTmp& t = ot[operm[i]];
      char* d = heap + heap_c + ooff[i];
      memcpy(d, fo.p + t.oa, t.la); memcpy(d + t.la, fo.p + t.ob, t.lb);
    }
  });
  free(lt);
  free(lperm);

  // ---- CO buckets: per customer a chain of buckets holding (orderkey, orderdate)
  std::vector<u32> cfirst(nc + 1, 0);
  u64 nbk = 1;   // bucket 0 = null
  for (size_t c = 0; c < nc; c++) { cfirst[c] = (u32)nbk; nbk += (ocnt[c] + BK - 1) / BK; }
  if (nbk >= NONE) die("too many CO buckets");
  db.setcap(F_COB, slack(nbk * sizeof(Bucket)));
  std::vector<u32> cpos(nc, 0);
  for (size_t i = 0; i < no; i++) {
    const OrderRec& o = *db.ord((u32)i);
    u32 c = o.cidx, p = cpos[c]++;
    Bucket* b = db.bucket(cfirst[c] + p / BK);
    b->e[p % BK] = CoEnt{o.key, o.date, 0};
  }
  par_for(CH, [&](size_t ch) {
    for (size_t c = nc * ch / CH, e = nc * (ch + 1) / CH; c < e; c++) {
      u32 k = (ocnt[c] + BK - 1) / BK;
      for (u32 j = 0; j < k; j++) {
        Bucket* b = db.bucket(cfirst[c] + j);
        b->n = (j + 1 < k) ? BK : ocnt[c] - BK * (k - 1);
        b->next = j > 0 ? cfirst[c] + j - 1 : 0;   // chain runs from the last (partial) bucket backwards
        b->pad = 0;
      }
      db.cmut((u32)c)->co_head = k ? cfirst[c] + k - 1 : 0;
    }
  });

  Meta* m = db.M();
  memset(m, 0, sizeof(Meta));
  m->version = 2;
  m->n_cust = nc;
  m->n_orders0 = no;
  m->base_key = base_key;
  m->cbits = cbits;
  m->obits = obits;
  m->c.n_orders = no;
  m->c.n_lines = nl;
  m->c.heap_used = heap_total;
  m->c.co_used = nbk;
  m->c.L = 0;
  m->ckpt_seq = 0;
  CBAR();
  m->magic = META_MAGIC;
  free(ct);
  free(ot);
  _exit(0);
}

// ------------------------------------------------------------------------------------------------ run
struct Item { i64 pk, sk, q, pr, d, t; u32 sd; const char* ms; u32 ml; };

struct Runner {
  DB& db;
  Out out;
  std::vector<Item> items;
  std::vector<char> tb;
  std::vector<LineRec> lrs;
  std::vector<u32> sdv;
  std::vector<char> lsv;
  i64 line = 0;
  explicit Runner(DB& d) : db(d) { items.reserve(16); tb.resize(4096); lrs.resize(16); sdv.resize(16); lsv.resize(16); }

  void tx_no(const char** fs, const char** fe, int nf) {
    if (nf != 6) die("line %lld: NO needs 6 fields", (long long)line);
    i64 ck = p_int(fs[1], fe[1]);
    u32 ci = db.cust_find(ck);
    if (ci == NONE) { out.lit("NOCUST\n"); return; }
    u32 od = p_date(fs[2], fe[2]);
    items.clear();
    const char* s = fs[5];
    const char* e = fe[5];
    i64 total = 0;
    size_t tlen = (size_t)(fe[3] - fs[3]) + 1 + (size_t)(fe[4] - fs[4]) + 9;
    for (;;) {
      const char* ie = (const char*)memchr(s, ';', (size_t)(e - s));
      if (!ie) ie = e;
      const char *gs[8], *ge[8];
      if (split(s, ie, ',', gs, ge, 8) != 8) die("line %lld: bad NO item", (long long)line);
      Item it;
      it.pk = p_int(gs[0], ge[0]); it.sk = p_int(gs[1], ge[1]);
      it.q = p_money(gs[2], ge[2]); it.pr = p_money(gs[3], ge[3]);
      it.d = p_money(gs[4], ge[4]); it.t = p_money(gs[5], ge[5]);
      it.sd = p_date(gs[6], ge[6]);
      it.ms = gs[7]; it.ml = len32(gs[7], ge[7]);
      total += it.pr;
      tlen += 5 + it.ml + 9;
      items.push_back(it);
      if (ie == e) break;
      s = ie + 1;
    }
    const Meta* m = db.M();
    Counters c = m->c;
    u32 k = (u32)items.size();
    if (c.n_orders + 1 >= NONE || c.n_lines + k >= NONE) die("table too large for 32-bit row indexes");
    if (tlen > 0xFFFFFFF0ULL) die("text too long");
    i64 key = m->base_key + (i64)(c.n_orders - m->n_orders0);
    // text: "priority|clerk" "new order", then per line "NONE|<mode>|new line"
    if (tb.size() < tlen) tb.resize(tlen * 2);
    char* t = tb.data();
    u32 la = (u32)((fe[3] - fs[3]) + 1 + (fe[4] - fs[4]));
    t = put_str(t, fs[3], (size_t)(fe[3] - fs[3])); *t++ = '|'; t = put_str(t, fs[4], (size_t)(fe[4] - fs[4]));
    t = put_str(t, "new order", 9);
    if (lrs.size() < k) { lrs.resize(k); sdv.resize(k); lsv.resize(k); }
    for (u32 i = 0; i < k; i++) {
      const Item& it = items[i];
      LineRec& r = lrs[i];
      r.partkey = it.pk; r.suppkey = it.sk; r.linenumber = i + 1;
      r.qty = it.q; r.price = it.pr; r.disc = it.d; r.tax = it.t;
      r.txt = c.heap_used + (u64)(t - tb.data());
      r.tlen = 5 + it.ml + 9;
      r.commitdate = it.sd; r.receiptdate = it.sd;
      r.returnflag = 'N'; r.pad[0] = r.pad[1] = r.pad[2] = 0;
      sdv[i] = it.sd;
      lsv[i] = 'O';
      t = put_str(t, "NONE|", 5); t = put_str(t, it.ms, it.ml); t = put_str(t, "|new line", 9);
    }
    OrderRec o;
    o.key = key; o.cust = ck; o.total = total; o.txt = c.heap_used; o.lstart = (u32)c.n_lines; o.lcount = k;
    o.date = od; o.cidx = ci; o.shippri = 0; o.la = la; o.lb = 9; o.pad = 0;
    OrdMut om{'O', 0};
    WS& w = db.ws;
    w.put(F_HEAP, c.heap_used, tb.data(), (u32)tlen);
    w.put(F_LINE, c.n_lines * sizeof(LineRec), lrs.data(), k * (u32)sizeof(LineRec));
    w.put(F_LSD, c.n_lines * 4, sdv.data(), k * 4);
    w.put(F_LLS, c.n_lines, lsv.data(), k);
    w.put(F_ORD, c.n_orders * sizeof(OrderRec), &o, sizeof o);
    w.put(F_OMUT, c.n_orders * sizeof(OrdMut), &om, sizeof om);
    const CustMut* cm = db.cmut(ci);
    u32 h = cm->co_head;
    CoEnt ent{key, od, 0};
    CustMut ncm{cm->acct - total, h, 0};
    if (h != 0 && db.bucket(h)->n < BK) {
      u32 n = db.bucket(h)->n;
      w.put(F_COB, (u64)h * sizeof(Bucket) + offsetof(Bucket, e) + n * sizeof(CoEnt), &ent, sizeof ent);
      n++;
      w.put(F_COB, (u64)h * sizeof(Bucket) + offsetof(Bucket, n), &n, 4);
    } else {
      struct { u32 next, n; u64 pad; CoEnt e0; } nb{h, 1, 0, ent};
      if (c.co_used + 1 >= NONE) die("too many CO buckets");
      ncm.co_head = (u32)c.co_used;
      w.put(F_COB, c.co_used * sizeof(Bucket), &nb, sizeof nb);
      c.co_used++;
    }
    w.put(F_CMUT, (u64)ci * sizeof(CustMut), &ncm, 12);
    c.n_orders++;
    c.n_lines += k;
    c.heap_used += tlen;
    c.L = line;
    w.put(F_META, offsetof(Meta, c), &c, 40);
    db.commit();
    char* q = out.reserve(64);
    q = put_str(q, "NO|", 3); q = put_i64(q, key); *q++ = '|'; q = put_money(q, total); *q++ = '\n';
    out.commit_to(q);
  }
  void commit_L() {
    db.ws.put(F_META, offsetof(Meta, c) + offsetof(Counters, L), &line, 8);
    db.commit();
  }
  void tx_pay(const char** fs, const char** fe, int nf) {
    if (nf != 3) die("line %lld: PAY needs 3 fields", (long long)line);
    i64 ck = p_int(fs[1], fe[1]);
    u32 ci = db.cust_find(ck);
    if (ci == NONE) { out.lit("NOCUST\n"); return; }
    i64 v = db.cmut(ci)->acct + p_money(fs[2], fe[2]);
    db.ws.put(F_CMUT, (u64)ci * sizeof(CustMut) + offsetof(CustMut, acct), &v, 8);
    commit_L();
    char* q = out.reserve(32);
    q = put_str(q, "PAY|", 4); q = put_money(q, v); *q++ = '\n';
    out.commit_to(q);
  }
  void tx_os(const char** fs, const char** fe, int nf) {
    if (nf != 2) die("line %lld: OS needs 2 fields", (long long)line);
    u32 oi = db.order_find(p_int(fs[1], fe[1]));
    if (oi == NONE) { out.lit("NOTFOUND\n"); return; }
    const OrderRec* o = db.ord(oi);
    const LineRec* L = db.line(o->lstart);
    const u32* SD = db.lsd(o->lstart);
    i64 q = 0;
    u32 s = 0;
    for (u32 i = 0; i < o->lcount; i++) { q += L[i].qty; s = std::max(s, SD[i]); }
    char* p = out.reserve(128);
    p = put_str(p, "OS|", 3); p = put_i64(p, o->cust); *p++ = '|'; *p++ = db.omut(oi)->status; *p++ = '|';
    p = put_money(p, o->total); *p++ = '|'; p = put_date(p, o->date); *p++ = '|'; p = put_u64(p, o->lcount);
    *p++ = '|'; p = put_money(p, q); *p++ = '|';
    if (o->lcount) p = put_date(p, s);
    *p++ = '\n';
    out.commit_to(p);
  }
  void tx_ship(const char** fs, const char** fe, int nf) {
    if (nf != 3) die("line %lld: SHIP needs 3 fields", (long long)line);
    u32 oi = db.order_find(p_int(fs[1], fe[1]));
    if (oi == NONE) { out.lit("NOTFOUND\n"); return; }
    u32 d = p_date(fs[2], fe[2]);
    const OrderRec* o = db.ord(oi);
    u32 k = o->lcount, ls = o->lstart;
    if (sdv.size() < k) { sdv.resize(k); lsv.resize(k); }
    const u32* SD = db.lsd(ls);
    const char* LS = db.lls(ls);
    u32 n = 0;
    for (u32 i = 0; i < k; i++) {   // new image of the whole range (unchanged lines keep their bytes)
      if (LS[i] == 'O') { sdv[i] = d; lsv[i] = 'F'; n++; }
      else { sdv[i] = SD[i]; lsv[i] = LS[i]; }
    }
    if (n) {
      db.ws.put(F_LSD, (u64)ls * 4, sdv.data(), k * 4);
      db.ws.put(F_LLS, ls, lsv.data(), k);
    }
    char f = 'F';
    db.ws.put(F_OMUT, (u64)oi * sizeof(OrdMut) + offsetof(OrdMut, status), &f, 1);
    commit_L();
    char* p = out.reserve(32);
    p = put_str(p, "SHIP|", 5); p = put_u64(p, n); *p++ = '\n';
    out.commit_to(p);
  }
  void tx_del(const char** fs, const char** fe, int nf) {
    if (nf != 2) die("line %lld: DEL needs 2 fields", (long long)line);
    u32 oi = db.order_find(p_int(fs[1], fe[1]));
    if (oi == NONE) { out.lit("NOTFOUND\n"); return; }
    const OrderRec* o = db.ord(oi);
    u32 n = o->lcount;
    WS& w = db.ws;
    u8 one = 1;
    w.put(F_OMUT, (u64)oi * sizeof(OrdMut) + offsetof(OrdMut, deleted), &one, 1);
    const CustMut* cm = db.cmut(o->cidx);
    i64 v = cm->acct + o->total;
    w.put(F_CMUT, (u64)o->cidx * sizeof(CustMut) + offsetof(CustMut, acct), &v, 8);
    bool found = false;
    for (u32 b = cm->co_head; b && !found; b = db.bucket(b)->next) {
      const Bucket* B = db.bucket(b);
      for (u32 j = 0; j < B->n; j++)
        if (B->e[j].key == o->key) {   // move the bucket's last entry into the hole
          u32 nn = B->n - 1;
          w.put(F_COB, (u64)b * sizeof(Bucket) + offsetof(Bucket, e) + j * sizeof(CoEnt), &B->e[nn], sizeof(CoEnt));
          w.put(F_COB, (u64)b * sizeof(Bucket) + offsetof(Bucket, n), &nn, 4);
          found = true;
          break;
        }
    }
    if (!found) die("internal: CO entry of order %lld missing", (long long)o->key);
    commit_L();
    char* p = out.reserve(32);
    p = put_str(p, "DEL|", 4); p = put_u64(p, n); *p++ = '\n';
    out.commit_to(p);
  }
  void tx_co(const char** fs, const char** fe, int nf) {
    if (nf != 3) die("line %lld: CO needs 3 fields", (long long)line);
    i64 ck = p_int(fs[1], fe[1]);
    i64 k = p_int(fs[2], fe[2]);
    u32 ci = db.cust_find(ck);
    // top-k by (date desc, key desc); SQLite: LIMIT <0 means no limit
    struct E { u32 date; i64 key; };
    E best[16];
    std::vector<E> all;
    u32 nb = 0;
    bool small = k >= 0 && k <= 16;
    if (ci != NONE && k != 0) {
      for (u32 b = db.cmut(ci)->co_head; b; b = db.bucket(b)->next) {
        const Bucket* B = db.bucket(b);
        for (u32 j = 0; j < B->n; j++) {
          E x{B->e[j].date, B->e[j].key};
          if (!small) { all.push_back(x); continue; }
          if (nb == (u32)k && !(x.date > best[nb - 1].date || (x.date == best[nb - 1].date && x.key > best[nb - 1].key)))
            continue;
          u32 p = nb < (u32)k ? nb++ : nb - 1;
          while (p > 0 && (x.date > best[p - 1].date || (x.date == best[p - 1].date && x.key > best[p - 1].key))) {
            best[p] = best[p - 1];
            p--;
          }
          best[p] = x;
        }
      }
    }
    const E* res = best;
    if (!small) {
      std::sort(all.begin(), all.end(), [](const E& a, const E& b) { return a.date != b.date ? a.date > b.date : a.key > b.key; });
      if (k >= 0 && (u64)k < all.size()) all.resize((size_t)k);
      nb = (u32)all.size();
      res = all.data();
    }
    char* p = out.reserve(32 + (size_t)nb * 21);
    p = put_str(p, "CO|", 3); p = put_u64(p, nb); *p++ = '|';
    for (u32 i = 0; i < nb; i++) { if (i) *p++ = ','; p = put_i64(p, res[i].key); }
    *p++ = '\n';
    out.commit_to(p);
  }
  void exec(const char* s, const char* e) {
    const char *fs[8], *fe[8];
    int nf = split(s, e, '|', fs, fe, 8);
    size_t tl = (size_t)(fe[0] - fs[0]);
    const char* t = fs[0];
    if (tl == 2 && t[0] == 'N' && t[1] == 'O') tx_no(fs, fe, nf);
    else if (tl == 2 && t[0] == 'O' && t[1] == 'S') tx_os(fs, fe, nf);
    else if (tl == 3 && !memcmp(t, "PAY", 3)) tx_pay(fs, fe, nf);
    else if (tl == 4 && !memcmp(t, "SHIP", 4)) tx_ship(fs, fe, nf);
    else if (tl == 3 && !memcmp(t, "DEL", 3)) tx_del(fs, fe, nf);
    else if (tl == 2 && t[0] == 'C' && t[1] == 'O') tx_co(fs, fe, nf);
    else die("bad stream line %lld", (long long)line);
  }

  // ---- software prefetch pipeline: hints only, computed from the committed state; never affects results
  struct Ahead { const char* s; const char* e; char kind; i64 key; u32 idx; };
  static inline void pf(const void* p) { __builtin_prefetch(p, 1, 3); }
  void stage1(Ahead& a) {
    a.idx = NONE;
    a.kind = 0;
    const char* s = a.s;
    if (a.e - s < 4) return;
    char c0 = s[0];
    a.kind = (c0 == 'N' || c0 == 'P' || c0 == 'C') ? 'c' : (c0 == 'O' || c0 == 'S' || c0 == 'D') ? 'o' : 0;
    if (!a.kind) return;
    const char* q = (const char*)memchr(s, '|', (size_t)(a.e - s));
    if (!q) { a.kind = 0; return; }
    u64 v = 0;
    for (q++; q < a.e && (unsigned)(*q - '0') <= 9; q++) v = v * 10 + (unsigned)(*q - '0');
    a.key = (i64)v;
    const Meta* m = db.M();
    if (a.kind == 'c') {
      pf((const Slot*)db.base[F_CIDX] + hsh(a.key, m->cbits));
    } else if (a.key >= m->base_key) {
      u64 d = (u64)(a.key - m->base_key);
      if (d < m->c.n_orders - m->n_orders0) {
        a.idx = (u32)(m->n_orders0 + d);
        pf(db.ord(a.idx)); pf(db.omut(a.idx));
      }
    } else {
      pf((const Slot*)db.base[F_OIDX] + hsh(a.key, m->obits));
    }
  }
  void stage2(Ahead& a) {
    if (!a.kind) return;
    const Meta* m = db.M();
    if (a.kind == 'c') {
      const Slot* t = (const Slot*)db.base[F_CIDX];
      u64 h = hsh(a.key, m->cbits);
      if (t[h].used && t[h].key == a.key) { a.idx = t[h].idx; pf(db.cmut(a.idx)); }
    } else if (a.idx == NONE && a.key < m->base_key) {
      const Slot* t = (const Slot*)db.base[F_OIDX];
      u64 h = hsh(a.key, m->obits);
      if (t[h].used && t[h].key == a.key) { a.idx = t[h].idx; pf(db.ord(a.idx)); pf(db.omut(a.idx)); }
    }
  }
  void stage3(Ahead& a) {
    if (a.idx == NONE) return;
    if (a.kind == 'c') {
      u32 h = db.cmut(a.idx)->co_head;
      if (h && (u64)h * sizeof(Bucket) < db.cap[F_COB]) { const char* b = (const char*)db.bucket(h); pf(b); pf(b + 64); }
    } else {
      const OrderRec* o = db.ord(a.idx);
      u64 ls = o->lstart, k = o->lcount;
      if (k == 0 || k > 64 || (ls + k) * sizeof(LineRec) > db.cap[F_LINE]) return;
      const char* l0 = (const char*)db.line(ls);
      const char* l1 = (const char*)db.line(ls + k);
      for (const char* p = (const char*)((uintptr_t)l0 & ~(uintptr_t)63); p < l1; p += 64) pf(p);
      pf(db.lsd(ls)); pf(db.lls(ls));
      if (a.s[0] == 'D') pf(db.cmut(o->cidx));
    }
  }
  void run_all(const char* p, const char* end, bool flush_each) {
    static const u32 R = 32, D1 = 12, D2 = 7, D3 = 3;
    Ahead ring[R];
    u64 head = 0, tail = 0;
    const char* scan = p;
    for (;;) {
      while (tail - head < D1 && scan < end) {
        const char* le = (const char*)memchr(scan, '\n', (size_t)(end - scan));
        if (!le) le = end;
        Ahead& a = ring[tail % R];
        a.s = scan; a.e = le;
        stage1(a);
        tail++;
        scan = le + 1;
      }
      if (head == tail) break;
      if (head + D2 < tail) stage2(ring[(head + D2) % R]);
      if (head + D3 < tail) stage3(ring[(head + D3) % R]);
      Ahead& a = ring[head % R];
      line++;
      exec(a.s, a.e);
      if (flush_each) out.flush();
      head++;
    }
  }
};

static void cmd_run(const char* dir, const char* stream, bool fsync_mode) {
  DB db;
  db.open_files(dir, false);
  db.fsync_mode = fsync_mode;
  db.ring_limit = fsync_mode ? RING_FSYNC : RING_DEFAULT;
  db.recover();
  Runner R(db);
  if (db.M()->c.L != 0) { R.line = 0; R.commit_L(); }   // a new run: L restarts at 0
  int sfd = ::open(stream, O_RDONLY);
  if (sfd < 0) die("open %s: %s", stream, strerror(errno));
  struct stat st;
  fstat(sfd, &st);
  size_t n = (size_t)st.st_size;
  if (n) {
    const char* p = (const char*)mmap(nullptr, n, PROT_READ, MAP_PRIVATE | MAP_POPULATE, sfd, 0);
    if (p == MAP_FAILED) die("mmap stream");
    R.run_all(p, p + n, fsync_mode);
  }
  R.out.flush();
  if (!db.fsync_mode && !db.need_sync) db.checkpoint();
  _exit(0);
}

// ------------------------------------------------------------------------------------------------ dump / info
static void write_all(int fd, const char* p, size_t n) {
  while (n) {
    ssize_t w = ::write(fd, p, n);
    if (w < 0) { if (errno == EINTR) continue; die("write: %s", strerror(errno)); }
    p += w;
    n -= (size_t)w;
  }
}
template <class F> static void dump_chunks(size_t n, size_t per, F fmt) {
  size_t C = (n + per - 1) / per;
  size_t T = (size_t)g_threads;
  std::vector<std::vector<char>> buf(T);
  for (size_t r = 0; r < C; r += T) {
    size_t k = std::min(T, C - r);
    par_for(k, [&](size_t j) {
      size_t c = r + j;
      fmt(c * per, std::min(n, (c + 1) * per), buf[j]);
    });
    for (size_t j = 0; j < k; j++) write_all(1, buf[j].data(), buf[j].size());
  }
}
static void cmd_dump(const char* dir) {
  DB db;
  db.open_files(dir, false);
  db.recover();
  const Meta* m = db.M();
  const char* heap = db.base[F_HEAP];
  write_all(1, "# customer\n", 11);
  dump_chunks(m->n_cust, 16384, [&](size_t a, size_t e, std::vector<char>& b) {
    b.resize((e - a) * 512 + 4096);
    char* p = b.data();
    for (size_t i = a; i < e; i++) {
      const CustRec& c = *db.cust((u32)i);
      const CustMut& cm = *db.cmut((u32)i);
      if ((size_t)(p - b.data()) + 128 + c.la + c.lb + c.lc > b.size()) {
        size_t o = (size_t)(p - b.data()); b.resize(b.size() * 2 + c.la + c.lb + c.lc); p = b.data() + o;
      }
      const char* t = heap + c.txt;
      p = put_i64(p, c.key); *p++ = '|'; p = put_str(p, t, c.la); *p++ = '|'; p = put_i64(p, c.nation); *p++ = '|';
      p = put_str(p, t + c.la, c.lb); *p++ = '|'; p = put_money(p, cm.acct); *p++ = '|';
      p = put_str(p, t + c.la + c.lb, c.lc); *p++ = '\n';
    }
    b.resize((size_t)(p - b.data()));
  });
  write_all(1, "# orders\n", 9);
  u64 no = m->c.n_orders;
  dump_chunks(no, 32768, [&](size_t a, size_t e, std::vector<char>& b) {
    b.resize((e - a) * 256 + 4096);
    char* p = b.data();
    for (size_t i = a; i < e; i++) {
      const OrderRec& o = *db.ord((u32)i);
      const OrdMut& om = *db.omut((u32)i);
      if (om.deleted) continue;
      if ((size_t)(p - b.data()) + 128 + o.la + o.lb > b.size()) {
        size_t off = (size_t)(p - b.data()); b.resize(b.size() * 2 + o.la + o.lb); p = b.data() + off;
      }
      const char* t = heap + o.txt;
      p = put_i64(p, o.key); *p++ = '|'; p = put_i64(p, o.cust); *p++ = '|'; *p++ = om.status; *p++ = '|';
      p = put_money(p, o.total); *p++ = '|'; p = put_date(p, o.date); *p++ = '|'; p = put_str(p, t, o.la);
      *p++ = '|'; p = put_i64(p, o.shippri); *p++ = '|'; p = put_str(p, t + o.la, o.lb); *p++ = '\n';
    }
    b.resize((size_t)(p - b.data()));
  });
  write_all(1, "# lineitem\n", 11);
  dump_chunks(no, 16384, [&](size_t a, size_t e, std::vector<char>& b) {
    b.resize((e - a) * 1200 + 4096);
    char* p = b.data();
    for (size_t i = a; i < e; i++) {
      const OrderRec& o = *db.ord((u32)i);
      if (db.omut((u32)i)->deleted) continue;
      for (u32 j = 0; j < o.lcount; j++) {
        const LineRec& l = *db.line((u64)o.lstart + j);
        if ((size_t)(p - b.data()) + 300 + l.tlen > b.size()) {
          size_t off = (size_t)(p - b.data()); b.resize(b.size() * 2 + l.tlen); p = b.data() + off;
        }
        p = put_i64(p, o.key); *p++ = '|'; p = put_i64(p, l.partkey); *p++ = '|'; p = put_i64(p, l.suppkey);
        *p++ = '|'; p = put_i64(p, l.linenumber); *p++ = '|'; p = put_money(p, l.qty); *p++ = '|';
        p = put_money(p, l.price); *p++ = '|'; p = put_money(p, l.disc); *p++ = '|'; p = put_money(p, l.tax);
        *p++ = '|'; *p++ = l.returnflag; *p++ = '|'; *p++ = *db.lls((u64)o.lstart + j); *p++ = '|';
        p = put_date(p, *db.lsd((u64)o.lstart + j)); *p++ = '|'; p = put_date(p, l.commitdate); *p++ = '|';
        p = put_date(p, l.receiptdate); *p++ = '|'; p = put_str(p, heap + l.txt, l.tlen); *p++ = '\n';
      }
    }
    b.resize((size_t)(p - b.data()));
  });
  _exit(0);
}
static void cmd_info(const char* dir) {
  DB db;
  db.open_files(dir, false);
  db.recover();
  printf("%lld\n", (long long)db.M()->c.L);
  fflush(stdout);
  _exit(0);
}

int main(int argc, char** argv) {
  unsigned hc = std::thread::hardware_concurrency();
  g_threads = (int)std::max(1u, std::min(16u, hc ? hc : 1u));
  if (const char* t = getenv("TXN_THREADS")) g_threads = std::max(1, atoi(t));
  if (argc >= 4 && !strcmp(argv[1], "load")) cmd_load(argv[2], argv[3]);
  else if (argc >= 4 && !strcmp(argv[1], "run")) {
    bool fs = false;
    for (int i = 4; i < argc; i++) {
      if (!strcmp(argv[i], "--fsync")) fs = true;
      else die("unknown option %s", argv[i]);
    }
    cmd_run(argv[2], argv[3], fs);
  } else if (argc >= 3 && !strcmp(argv[1], "dump")) cmd_dump(argv[2]);
  else if (argc >= 3 && !strcmp(argv[1], "info")) cmd_info(argv[2]);
  fprintf(stderr, "usage: txn load <csv_dir> <db_dir> | run <db_dir> <stream> [--fsync] | dump <db_dir> | info <db_dir>\n");
  return 2;
}
