// load.cpp -- builds an AgentDB "hits" store from <csv_dir>/hits.tsv.   usage: load <csv_dir> <store_dir> <num_threads>
// Layout and encodings are documented in CATALOG.md; the reader is store.h.
#include "store.h"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <numeric>
#include <sys/stat.h>

using namespace adb;

// ------------------------------------------------------------------------------------------------
// Schema (fixed by DATA_HITS.md)
// ------------------------------------------------------------------------------------------------
enum CT : uint8_t { C_I16, C_I32, C_I64, C_DATE, C_TS, C_STR };
struct ColDef { const char* name; CT t; };
static const ColDef SCHEMA[] = {
    {"WatchID", C_I64}, {"JavaEnable", C_I16}, {"Title", C_STR}, {"GoodEvent", C_I16}, {"EventTime", C_TS}, {"EventDate", C_DATE},
    {"CounterID", C_I32}, {"ClientIP", C_I32}, {"RegionID", C_I32}, {"UserID", C_I64}, {"CounterClass", C_I16}, {"OS", C_I16},
    {"UserAgent", C_I16}, {"URL", C_STR}, {"Referer", C_STR}, {"IsRefresh", C_I16}, {"RefererCategoryID", C_I16},
    {"RefererRegionID", C_I32}, {"URLCategoryID", C_I16}, {"URLRegionID", C_I32}, {"ResolutionWidth", C_I16},
    {"ResolutionHeight", C_I16}, {"ResolutionDepth", C_I16}, {"FlashMajor", C_I16}, {"FlashMinor", C_I16},
    {"FlashMinor2", C_STR}, {"NetMajor", C_I16}, {"NetMinor", C_I16}, {"UserAgentMajor", C_I16}, {"UserAgentMinor", C_STR},
    {"CookieEnable", C_I16}, {"JavascriptEnable", C_I16}, {"IsMobile", C_I16}, {"MobilePhone", C_I16},
    {"MobilePhoneModel", C_STR}, {"Params", C_STR}, {"IPNetworkID", C_I32}, {"TraficSourceID", C_I16},
    {"SearchEngineID", C_I16}, {"SearchPhrase", C_STR}, {"AdvEngineID", C_I16}, {"IsArtifical", C_I16},
    {"WindowClientWidth", C_I16}, {"WindowClientHeight", C_I16}, {"ClientTimeZone", C_I16}, {"ClientEventTime", C_I64},
    {"SilverlightVersion1", C_I16}, {"SilverlightVersion2", C_I16}, {"SilverlightVersion3", C_I32},
    {"SilverlightVersion4", C_I16}, {"PageCharset", C_STR}, {"CodeVersion", C_I32}, {"IsLink", C_I16}, {"IsDownload", C_I16},
    {"IsNotBounce", C_I16}, {"FUniqID", C_I64}, {"OriginalURL", C_STR}, {"HID", C_I32}, {"IsOldCounter", C_I16},
    {"IsEvent", C_I16}, {"IsParameter", C_I16}, {"DontCountHits", C_I16}, {"WithHash", C_I16}, {"HitColor", C_STR},
    {"LocalEventTime", C_I64}, {"Age", C_I16}, {"Sex", C_I16}, {"Income", C_I16}, {"Interests", C_I16}, {"Robotness", C_I16},
    {"RemoteIP", C_I32}, {"WindowName", C_I32}, {"OpenerName", C_I32}, {"HistoryLength", C_I16}, {"BrowserLanguage", C_STR},
    {"BrowserCountry", C_STR}, {"SocialNetwork", C_STR}, {"SocialAction", C_STR}, {"HTTPError", C_I16}, {"SendTiming", C_I32},
    {"DNSTiming", C_I32}, {"ConnectTiming", C_I32}, {"ResponseStartTiming", C_I32}, {"ResponseEndTiming", C_I32},
    {"FetchTiming", C_I32}, {"SocialSourceNetworkID", C_I16}, {"SocialSourcePage", C_STR}, {"ParamPrice", C_I64},
    {"ParamOrderID", C_STR}, {"ParamCurrency", C_STR}, {"ParamCurrencyID", C_I16}, {"OpenstatServiceName", C_STR},
    {"OpenstatCampaignID", C_STR}, {"OpenstatAdID", C_STR}, {"OpenstatSourceID", C_STR}, {"UTMSource", C_STR},
    {"UTMMedium", C_STR}, {"UTMCampaign", C_STR}, {"UTMContent", C_STR}, {"UTMTerm", C_STR}, {"FromTag", C_STR},
    {"HasGCLID", C_I16}, {"RefererHash", C_I64}, {"URLHash", C_I64}, {"CLID", C_I32}};
static constexpr int NC = 105;
static_assert(sizeof(SCHEMA) / sizeof(SCHEMA[0]) == NC, "schema");
static const char* type_str(CT t) {
  switch (t) { case C_I16: return "SMALLINT"; case C_I32: return "INTEGER"; case C_I64: return "BIGINT"; case C_DATE: return "DATE"; case C_TS: return "TIMESTAMP"; default: return "VARCHAR"; }
}
static int raw_size(CT t) { return t == C_I16 ? 2 : (t == C_I32 || t == C_DATE) ? 4 : 8; }
static const uint64_t ZONE_ROWS = 16384;
static const uint32_t SDICT_BLOCK = 16;
static const uint64_t HIST_MAX = 65536;

[[noreturn]] static void die(const std::string& m) { fprintf(stderr, "load: %s\n", m.c_str()); exit(2); }
static double now() { return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count(); }

// ------------------------------------------------------------------------------------------------
// Thread pool: parallel_for(n, f) runs f(i) for i in [0,n) on all threads (caller participates).
// ------------------------------------------------------------------------------------------------
class Pool {
 public:
  explicit Pool(int n) : n_(n) { for (int i = 1; i < n; i++) th_.emplace_back([this] { loop(); }); }
  ~Pool() { { std::lock_guard<std::mutex> l(m_); stop_ = true; gen_++; } cv_.notify_all(); for (auto& t : th_) t.join(); }
  int size() const { return n_; }
  void parallel_for(size_t njobs, const std::function<void(size_t)>& f) {
    if (n_ == 1 || njobs <= 1) { for (size_t i = 0; i < njobs; i++) f(i); return; }
    { std::lock_guard<std::mutex> l(m_); job_ = &f; njobs_ = njobs; next_ = 0; pending_ = n_ - 1; gen_++; }
    cv_.notify_all();
    work();
    std::unique_lock<std::mutex> l(m_);
    done_.wait(l, [&] { return pending_ == 0; });
  }
 private:
  void work() { size_t i; while ((i = next_.fetch_add(1)) < njobs_) (*job_)(i); }
  void loop() {
    uint64_t g = 0;
    for (;;) {
      { std::unique_lock<std::mutex> l(m_); cv_.wait(l, [&] { return gen_ != g; }); g = gen_; if (stop_) return; }
      work();
      { std::lock_guard<std::mutex> l(m_); if (--pending_ == 0) done_.notify_one(); }
    }
  }
  int n_; std::vector<std::thread> th_; std::mutex m_; std::condition_variable cv_, done_;
  const std::function<void(size_t)>* job_ = nullptr; size_t njobs_ = 0; std::atomic<size_t> next_{0};
  int pending_ = 0; uint64_t gen_ = 0; bool stop_ = false;
};

// Parallel sample sort (not stable).
template <class T, class Cmp> static void psort(Pool& pool, std::vector<T>& v, Cmp cmp) {
  size_t n = v.size(); int nt = pool.size();
  if (nt == 1 || n < (1u << 16)) { std::sort(v.begin(), v.end(), cmp); return; }
  const size_t B = (size_t)nt * 4, OS = 32;
  std::vector<T> samp; samp.reserve(B * OS);
  uint64_t x = 0x9E3779B97F4A7C15ull;
  for (size_t i = 0; i < B * OS; i++) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; samp.push_back(v[x % n]); }
  std::sort(samp.begin(), samp.end(), cmp);
  std::vector<T> spl; for (size_t b = 1; b < B; b++) spl.push_back(samp[b * OS]);
  const size_t P = (size_t)nt * 4;
  std::vector<uint16_t> bk(n);
  std::vector<size_t> cnt(P * B, 0);
  pool.parallel_for(P, [&](size_t s) {
    size_t a = n * s / P, e = n * (s + 1) / P; size_t* c = &cnt[s * B];
    for (size_t i = a; i < e; i++) { size_t b = std::upper_bound(spl.begin(), spl.end(), v[i], cmp) - spl.begin(); bk[i] = (uint16_t)b; c[b]++; }
  });
  std::vector<size_t> off(P * B), bstart(B + 1);
  size_t run = 0;
  for (size_t b = 0; b < B; b++) { bstart[b] = run; for (size_t s = 0; s < P; s++) { off[s * B + b] = run; run += cnt[s * B + b]; } }
  bstart[B] = run;
  std::vector<T> out(n);
  pool.parallel_for(P, [&](size_t s) {
    size_t a = n * s / P, e = n * (s + 1) / P; size_t* o = &off[s * B];
    for (size_t i = a; i < e; i++) out[o[bk[i]]++] = v[i];
  });
  pool.parallel_for(B, [&](size_t b) { std::sort(out.begin() + bstart[b], out.begin() + bstart[b + 1], cmp); });
  v.swap(out);
}

// ------------------------------------------------------------------------------------------------
// Output file: sections appended (64-byte aligned, >= 64 zero bytes after each) by any thread;
// writeback is started immediately so disk I/O overlaps the remaining CPU work.
// ------------------------------------------------------------------------------------------------
class Writer {
 public:
  explicit Writer(const std::string& path) {
    fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd_ < 0) die("cannot create " + path);
  }
  uint64_t append(const void* p, size_t n) {
    uint64_t off;
    { std::lock_guard<std::mutex> l(m_); off = end_; end_ = (end_ + n + 64 + 63) & ~uint64_t(63); }
    const char* c = (const char*)p; size_t done = 0;
    while (done < n) {
      ssize_t w = pwrite(fd_, c + done, std::min<size_t>(n - done, 1u << 30), (off_t)(off + done));
      if (w <= 0) die("write failed");
      done += (size_t)w;
    }
    if (n && sync_) sync_file_range(fd_, (off_t)off, (off_t)n, SYNC_FILE_RANGE_WRITE);
    return off;
  }
  void finish() {
    if (ftruncate(fd_, (off_t)end_) != 0) die("ftruncate failed");
    if (sync_ && fdatasync(fd_) != 0) die("fdatasync failed");
    ::close(fd_);
  }
  uint64_t size() const { return end_; }
 private:
  int fd_; std::mutex m_; uint64_t end_ = 0;
  bool sync_ = getenv("ADB_NOSYNC") == nullptr;  // ADB_NOSYNC=1: benchmarking only (store not durable)
};

// ------------------------------------------------------------------------------------------------
// Helpers
// ------------------------------------------------------------------------------------------------
static inline uint64_t hash_bytes(const uint8_t* p, size_t n) {
  uint64_t h = 0x9E3779B97F4A7C15ull ^ (n * 0xff51afd7ed558ccdull);
  while (n >= 8) { uint64_t x; memcpy(&x, p, 8); h = (h ^ x) * 0xbf58476d1ce4e5b9ull; h ^= h >> 31; p += 8; n -= 8; }
  if (n) { uint64_t x = 0; memcpy(&x, p, n); h = (h ^ x) * 0x94d049bb133111ebull; h ^= h >> 29; }
  h *= 0xd6e8feb86659fd93ull;
  return h ^ (h >> 32);
}
// DICT (dense, sorted dictionary codes) is preferred over FOR when it gives narrower codes and the store grows by
// at most 25% for this column: dense codes make GROUP BY / COUNT(DISTINCT) array-indexable.
static inline bool prefer_dict(uint64_t N, int wf, int wd, uint64_t D) { return wd < wf && D * 8 + N * (uint64_t)wd <= N * (uint64_t)wf + N * (uint64_t)wf / 4; }
static inline int width_for(uint64_t maxcode) { return maxcode == 0 ? 0 : maxcode < 256 ? 1 : maxcode < 65536 ? 2 : maxcode <= 0xffffffffull ? 4 : 8; }
static std::string i128_str(__int128 v) {
  if (v == 0) return "0";
  bool neg = v < 0; unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
  std::string s; while (u) { s.push_back('0' + (int)(u % 10)); u /= 10; }
  if (neg) s.push_back('-'); std::reverse(s.begin(), s.end()); return s;
}
static void put_varint(std::vector<uint8_t>& o, uint64_t v) { while (v >= 0x80) { o.push_back((uint8_t)(v | 0x80)); v >>= 7; } o.push_back((uint8_t)v); }
static bool valid_utf8(const uint8_t* s, size_t n) {
  size_t i = 0;
  while (i < n) {
    uint8_t c = s[i];
    if (c < 0x80) { i++; continue; }
    size_t k; uint32_t cp;
    if ((c & 0xE0) == 0xC0) { k = 1; cp = c & 0x1F; } else if ((c & 0xF0) == 0xE0) { k = 2; cp = c & 0x0F; }
    else if ((c & 0xF8) == 0xF0) { k = 3; cp = c & 0x07; } else return false;
    if (i + k >= n) return false;
    for (size_t j = 1; j <= k; j++) { if ((s[i + j] & 0xC0) != 0x80) return false; cp = (cp << 6) | (s[i + j] & 0x3F); }
    if ((k == 1 && cp < 0x80) || (k == 2 && cp < 0x800) || (k == 3 && (cp < 0x10000 || cp > 0x10FFFF)) || (cp >= 0xD800 && cp <= 0xDFFF)) return false;
    i += k + 1;
  }
  return true;
}

// Huffman code lengths (max 12 bits) for byte frequencies; canonical code assignment.
static void huff_lengths(const uint64_t* freq_in, uint8_t* len) {
  uint64_t f[256]; for (int i = 0; i < 256; i++) f[i] = freq_in[i];
  for (;;) {
    memset(len, 0, 256);
    std::vector<std::pair<uint64_t, int>> heap;  // (weight, node)
    int parent[512]; uint64_t w[512]; int nn = 0;
    for (int i = 0; i < 256; i++) if (f[i]) { w[nn] = f[i]; parent[nn] = -1; heap.push_back({f[i], nn}); nn++; }
    if (nn == 0) return;
    int sym_of[256]; { int k = 0; for (int i = 0; i < 256; i++) if (f[i]) sym_of[k++] = i; }
    if (nn == 1) { len[sym_of[0]] = 1; return; }
    const int nleaf = nn;
    auto cmp = [](const std::pair<uint64_t, int>& a, const std::pair<uint64_t, int>& b) { return a > b; };
    std::make_heap(heap.begin(), heap.end(), cmp);
    while (heap.size() > 1) {
      std::pop_heap(heap.begin(), heap.end(), cmp); auto x = heap.back(); heap.pop_back();
      std::pop_heap(heap.begin(), heap.end(), cmp); auto y = heap.back(); heap.pop_back();
      w[nn] = x.first + y.first; parent[nn] = -1; parent[x.second] = nn; parent[y.second] = nn;
      heap.push_back({w[nn], nn}); std::push_heap(heap.begin(), heap.end(), cmp); nn++;
    }
    int depth[512]; depth[nn - 1] = 0; int maxd = 0;
    for (int i = nn - 2; i >= 0; i--) { depth[i] = depth[parent[i]] + 1; }
    for (int i = 0; i < nleaf; i++) { len[sym_of[i]] = (uint8_t)depth[i]; maxd = std::max(maxd, depth[i]); }
    if (maxd <= 12) return;
    for (int i = 0; i < 256; i++) if (f[i]) f[i] = (f[i] >> 1) | 1;
  }
}
static void huff_codes(const uint8_t* len, uint32_t* code) {
  uint32_t next = 0;
  for (int i = 0; i < 256; i++) code[i] = 0;
  for (int l = 1; l <= 12; l++) { next <<= 1; for (int s2 = 0; s2 < 256; s2++) if (len[s2] == l) code[s2] = next++; }
}

// Per-chunk local string dictionary (dedup on the escaped spelling, which is a bijection of the value).
struct LEnt { const char* raw; const char* s; uint32_t rawlen, len; uint64_t h; };
struct Arena {
  std::vector<std::unique_ptr<char[]>> blocks; char* cur = nullptr; size_t left = 0;
  char* alloc(size_t n) {
    if (n > left) { size_t b = std::max<size_t>(n, 1 << 20); blocks.emplace_back(new char[b]); cur = blocks.back().get(); left = b; }
    char* r = cur; cur += n; left -= n; return r;
  }
};
struct LocalDict {
  std::vector<uint32_t> tab; uint64_t mask = 0;
  std::vector<LEnt> ents;
  LocalDict() { tab.assign(64, 0); mask = 63; }
  uint32_t insert(const char* raw, uint32_t rawlen, bool has_esc, Arena& ar) {
    uint64_t h = hash_bytes((const uint8_t*)raw, rawlen);
    uint64_t i = h & mask;
    for (;;) {
      uint32_t e = tab[i];
      if (!e) break;
      const LEnt& x = ents[e - 1];
      if (x.h == h && x.rawlen == rawlen && memcmp(x.raw, raw, rawlen) == 0) return e - 1;
      i = (i + 1) & mask;
    }
    LEnt n; n.raw = raw; n.rawlen = rawlen; n.h = h;
    if (!has_esc) { n.s = raw; n.len = rawlen; }
    else {
      char* d = ar.alloc(rawlen); uint32_t k = 0;
      for (uint32_t j = 0; j < rawlen; j++) {
        char c = raw[j];
        if (c == '\\') {
          if (j + 1 >= rawlen) die("dangling backslash in string field");
          char e2 = raw[++j];
          if (e2 == '\\') c = '\\'; else if (e2 == 't') c = '\t'; else if (e2 == 'n') c = '\n';
          else die(std::string("unknown escape sequence \\") + e2);
        }
        d[k++] = c;
      }
      n.s = d; n.len = k;
    }
    ents.push_back(n);
    uint32_t id = (uint32_t)ents.size();
    tab[i] = id;
    if (ents.size() * 2 > tab.size()) grow();
    return id - 1;
  }
  void grow() {
    std::vector<uint32_t> t(tab.size() * 2, 0); uint64_t m = t.size() - 1;
    for (uint32_t e = 1; e <= ents.size(); e++) { uint64_t i = ents[e - 1].h & m; while (t[i]) i = (i + 1) & m; t[i] = e; }
    tab.swap(t); mask = m;
  }
};

struct SpellExc { uint64_t row; uint32_t col; std::string text; };

struct Chunk {
  const char* b; const char* e; uint64_t row0 = 0, nrows = 0;
  std::vector<LocalDict> dicts;          // per string column
  std::vector<uint64_t> strlen_sum, nempty;
  std::vector<SpellExc> exc;
  Arena arena;
};

// ------------------------------------------------------------------------------------------------
// Parsing
// ------------------------------------------------------------------------------------------------
static inline const char* parse_int(const char* p, int64_t lo, int64_t hi, char term, int64_t& out, bool& canon) {
  bool neg = false;
  if (*p == '-') { neg = true; p++; }
  const char* d0 = p;
  while (*p == '0') p++;
  const char* s0 = p; uint64_t v = 0;
  while ((unsigned)(*p - '0') < 10) { v = v * 10 + (uint64_t)(*p - '0'); p++; }
  size_t nsig = (size_t)(p - s0), nall = (size_t)(p - d0);
  if (nall == 0 || nsig > 19 || *p != term) die("malformed integer field");
  if (nsig == 19 && v < 1000000000000000000ull) die("integer overflow");
  canon = !((nall > 1 && *d0 == '0') || (neg && v == 0));
  if (neg) { if (v > (uint64_t)INT64_MAX + 1) die("integer out of range"); out = (int64_t)(0 - v); }
  else { if (v > (uint64_t)INT64_MAX) die("integer out of range"); out = (int64_t)v; }
  if (out < lo || out > hi) die("integer out of declared range");
  return p + 1;
}
static inline int d2(const char* p) {
  if ((unsigned)(p[0] - '0') > 9 || (unsigned)(p[1] - '0') > 9) die("malformed date/time digit");
  return (p[0] - '0') * 10 + (p[1] - '0');
}
static inline int64_t parse_date_raw(const char* p) {
  if (p[4] != '-' || p[7] != '-') die("malformed DATE");
  int64_t y = d2(p) * 100 + d2(p + 2); int m = d2(p + 5), d = d2(p + 8);
  static const int md[13] = {0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
  if (m < 1 || m > 12 || d < 1 || d > md[m]) die("invalid date");
  if (m == 2 && d == 29 && !((y % 4 == 0 && y % 100 != 0) || y % 400 == 0)) die("invalid date (Feb 29)");
  return days_from_civil(y, (unsigned)m, (unsigned)d);
}

struct Raw {  // parsed column (in input row order)
  CT t; std::vector<uint8_t> ints;   // ints: raw_size(t) bytes per row
  std::vector<uint32_t> ids;         // strings: chunk-local id, later global code
  int sidx = -1;                     // index among string columns
};

static void parse_chunk(Chunk& ch, std::vector<Raw>& cols) {
  const char* p = ch.b; const char* end = ch.e;
  uint64_t r = ch.row0;
  int16_t* i16[NC] = {}; int32_t* i32[NC] = {}; int64_t* i64[NC] = {}; uint32_t* sid[NC] = {};
  for (int c = 0; c < NC; c++) {
    switch (cols[c].t) {
      case C_I16: i16[c] = (int16_t*)cols[c].ints.data(); break;
      case C_I32: case C_DATE: i32[c] = (int32_t*)cols[c].ints.data(); break;
      case C_I64: case C_TS: i64[c] = (int64_t*)cols[c].ints.data(); break;
      default: sid[c] = cols[c].ids.data();
    }
  }
  while (p < end) {
    for (int c = 0; c < NC; c++) {
      const char term = c == NC - 1 ? '\n' : '\t';
      const CT t = cols[c].t;
      if (t == C_STR) {
        const char* e = (const char*)memchr(p, '\t', (size_t)(end - p));
        if (!e) die("truncated row");
        size_t len = (size_t)(e - p);
        bool esc = len && memchr(p, '\\', len) != nullptr;
        if (memchr(p, '\n', len)) die("row has too few fields");
        int si = cols[c].sidx;
        uint32_t id = ch.dicts[si].insert(p, (uint32_t)len, esc, ch.arena);
        sid[c][r] = id;
        uint32_t ulen = ch.dicts[si].ents[id].len;
        ch.strlen_sum[si] += ulen; ch.nempty[si] += (ulen == 0);
        p = e + 1;
      } else if (t == C_DATE) {
        if (end - p < 11 || p[10] != term) die("malformed DATE field");
        i32[c][r] = (int32_t)parse_date_raw(p); p += 11;
      } else if (t == C_TS) {
        if (end - p < 20 || p[10] != ' ' || p[13] != ':' || p[16] != ':' || p[19] != term) die("malformed TIMESTAMP field");
        int hh = d2(p + 11), mi = d2(p + 14), ss = d2(p + 17);
        if (hh > 23 || mi > 59 || ss > 59) die("invalid time");
        i64[c][r] = parse_date_raw(p) * 86400 + hh * 3600 + mi * 60 + ss; p += 20;
      } else {
        int64_t v; bool canon; const char* s = p;
        if (t == C_I16) { p = parse_int(p, INT16_MIN, INT16_MAX, term, v, canon); i16[c][r] = (int16_t)v; }
        else if (t == C_I32) { p = parse_int(p, INT32_MIN, INT32_MAX, term, v, canon); i32[c][r] = (int32_t)v; }
        else { p = parse_int(p, INT64_MIN, INT64_MAX, term, v, canon); i64[c][r] = v; }
        if (!canon) ch.exc.push_back({r, (uint32_t)c, std::string(s, (size_t)(p - 1 - s))});
      }
    }
    r++;
  }
  if (r != ch.row0 + ch.nrows) die("row count mismatch in chunk");
}

// ------------------------------------------------------------------------------------------------
// Column encoding results -> meta text
// ------------------------------------------------------------------------------------------------
struct Meta { std::vector<std::pair<std::string, std::string>> kv; template <class V> void add(const std::string& k, const V& v) { kv.emplace_back(k, std::to_string(v)); } void adds(const std::string& k, const std::string& v) { kv.emplace_back(k, v); } };

// Writes the permuted codes, zone map, sortedness. codes_old(i) gives the code of input row i.
template <class GetCode>
static void finish_codes(Pool* pool, Writer& W, Meta& M, uint64_t N, int width, const std::vector<uint32_t>& perm, GetCode get) {
  uint64_t nz = (N + ZONE_ROWS - 1) / ZONE_ROWS;
  std::vector<uint64_t> zones(2 * nz);
  std::vector<uint8_t> out((size_t)N * (size_t)width);
  std::vector<uint8_t> zsorted(nz, 1);
  auto do_zone = [&](size_t z) {
    uint64_t a = z * ZONE_ROWS, e = std::min(N, a + ZONE_ROWS);
    uint64_t mn = ~0ull, mx = 0, prev = 0; bool s = true;
    for (uint64_t i = a; i < e; i++) {
      uint64_t c = get(perm[i]);
      if (c < mn) mn = c; if (c > mx) mx = c;
      if (i > a && c < prev) s = false;
      prev = c;
      switch (width) {
        case 1: out[i] = (uint8_t)c; break;
        case 2: ((uint16_t*)out.data())[i] = (uint16_t)c; break;
        case 4: ((uint32_t*)out.data())[i] = (uint32_t)c; break;
        case 8: ((uint64_t*)out.data())[i] = c; break;
        default: break;
      }
    }
    zones[2 * z] = mn; zones[2 * z + 1] = mx; zsorted[z] = s;
  };
  if (pool) pool->parallel_for(nz, do_zone); else for (size_t z = 0; z < nz; z++) do_zone(z);
  bool sorted = true;
  for (uint64_t z = 0; z < nz; z++) { if (!zsorted[z]) sorted = false; if (z && zones[2 * z] < zones[2 * z - 1]) sorted = false; }
  if (width) M.add("codes_off", W.append(out.data(), out.size()));
  M.add("codes_bytes", (uint64_t)out.size());
  if (nz) M.add("zones_off", W.append(zones.data(), zones.size() * 8));
  M.add("sorted", (int)sorted);
}

// LSD radix sort of (key,row) pairs on the low `bits` bits of key.
struct KP { uint64_t k; uint64_t row; };
static void radix_pairs(std::vector<KP>& a, int bits) {
  std::vector<KP> b(a.size());
  const int R = 11; int passes = (bits + R - 1) / R;
  for (int ps = 0; ps < passes; ps++) {
    int sh = ps * R; size_t cnt[1 << R] = {0};
    for (auto& x : a) cnt[(x.k >> sh) & ((1 << R) - 1)]++;
    bool trivial = false; for (size_t i = 0; i < (1u << R); i++) if (cnt[i] == a.size()) trivial = true;
    if (trivial) continue;
    size_t s = 0; for (size_t i = 0; i < (1u << R); i++) { size_t t = cnt[i]; cnt[i] = s; s += t; }
    for (auto& x : a) b[cnt[(x.k >> sh) & ((1 << R) - 1)]++] = x;
    a.swap(b);
  }
}

template <class T>
static void encode_int(Writer& W, Meta& M, const T* v, uint64_t N, CT ct, const std::vector<uint32_t>& perm) {
  M.adds("type", type_str(ct));
  if (N == 0) {
    M.adds("enc", "for"); M.add("width", 0); M.add("base", 0); M.add("ncodes", 0); M.add("ndistinct", 0); M.add("hist", 0);
    M.add("codes_bytes", 0); M.add("sorted", 1); M.add("constant", 0); M.add("unique", 1); M.adds("sum", "0");
    return;
  }
  int64_t mn = v[0], mx = v[0]; __int128 sum = 0;
  for (uint64_t i = 0; i < N; i++) { int64_t x = v[i]; if (x < mn) mn = x; if (x > mx) mx = x; sum += x; }
  uint64_t r = (uint64_t)mx - (uint64_t)mn;
  uint64_t D = 0;
  std::vector<uint32_t> counts;     // small range: counts per (v - mn)
  std::vector<uint32_t> rank;       // small range: rank per (v - mn)
  std::vector<int64_t> dict;        // distinct values (sorted)
  std::vector<uint32_t> code_old;   // large range DICT: code per input row
  std::vector<uint32_t> dcounts;    // counts per distinct value (large range, if D <= HIST_MAX)
  const bool small = r < (1u << 22);
  if (small) {
    counts.assign(r + 1, 0);
    for (uint64_t i = 0; i < N; i++) counts[(uint64_t)((int64_t)v[i] - mn)]++;
    for (uint64_t k = 0; k <= r; k++) D += counts[k] != 0;
  } else {
    std::vector<KP> a(N);
    for (uint64_t i = 0; i < N; i++) a[i] = {(uint64_t)((int64_t)v[i]) - (uint64_t)mn, i};
    radix_pairs(a, 64 - __builtin_clzll(r));
    for (uint64_t i = 0; i < N; i++) if (i == 0 || a[i].k != a[i - 1].k) D++;
    int wf = width_for(r), wd = width_for(D - 1);
    if (prefer_dict(N, wf, wd, D)) {
      code_old.resize(N); dict.reserve(D);
      if (D <= HIST_MAX) dcounts.assign(D, 0);
      uint64_t c = 0;
      for (uint64_t i = 0; i < N; i++) {
        if (i && a[i].k != a[i - 1].k) c++;
        if (i == 0 || a[i].k != a[i - 1].k) dict.push_back((int64_t)(a[i].k + (uint64_t)mn));
        code_old[a[i].row] = (uint32_t)c;
        if (!dcounts.empty()) dcounts[c]++;
      }
    } else if (D <= HIST_MAX) { /* FOR with wide range: no hist (ncodes = r+1 > HIST_MAX) */ }
  }
  int wf = width_for(r), wd = width_for(D - 1);
  bool use_dict = prefer_dict(N, wf, wd, D);
  uint64_t ncodes;
  if (use_dict) {
    ncodes = D;
    if (small) {
      rank.assign(r + 1, 0); uint32_t c = 0;
      dict.reserve(D);
      for (uint64_t k = 0; k <= r; k++) if (counts[k]) { rank[k] = c++; dict.push_back((int64_t)(k + (uint64_t)mn)); }
      finish_codes(nullptr, W, M, N, wd, perm, [&](uint32_t i) { return (uint64_t)rank[(uint64_t)((int64_t)v[i] - mn)]; });
    } else {
      finish_codes(nullptr, W, M, N, wd, perm, [&](uint32_t i) { return (uint64_t)code_old[i]; });
    }
    M.adds("enc", "dict"); M.add("width", wd); M.add("ncodes", D);
    M.add("dict_off", W.append(dict.data(), dict.size() * 8));
  } else {
    ncodes = r == ~0ull ? r : r + 1;  // (2^64 codes cannot be represented; clamped)
    finish_codes(nullptr, W, M, N, wf, perm, [&](uint32_t i) { return (uint64_t)v[i] - (uint64_t)mn; });
    M.adds("enc", "for"); M.add("width", wf); M.add("base", mn); M.add("ncodes", ncodes);
  }
  // histogram over codes
  std::vector<uint32_t> hist;
  if (ncodes <= HIST_MAX) {
    if (small) {
      if (use_dict) { for (uint64_t k = 0; k <= r; k++) if (counts[k]) hist.push_back(counts[k]); }
      else hist = counts;
    } else if (use_dict) hist = dcounts;
  }
  M.add("hist", (int)!hist.empty());
  if (!hist.empty()) M.add("hist_off", W.append(hist.data(), hist.size() * 4));
  M.add("ndistinct", D); M.add("min", mn); M.add("max", mx); M.adds("sum", i128_str(sum));
  if (ct == C_DATE) { M.adds("min_text", date_str(mn)); M.adds("max_text", date_str(mx)); }
  if (ct == C_TS) { M.adds("min_text", timestamp_str(mn)); M.adds("max_text", timestamp_str(mx)); }
  M.add("constant", (int)(D == 1)); M.add("unique", (int)(D == N));
}

// ------------------------------------------------------------------------------------------------
int main(int argc, char** argv) {
  if (argc != 4) { fprintf(stderr, "usage: load <csv_dir> <store_dir> <num_threads>\n"); return 1; }
  std::string csv = std::string(argv[1]) + "/hits.tsv", dir = argv[2];
  int T = std::max(1, atoi(argv[3]));
  double t0 = now();
  Pool pool(T);

  // ---- map input ----
  int fd = ::open(csv.c_str(), O_RDONLY);
  if (fd < 0) die("cannot open " + csv);
  struct stat st; fstat(fd, &st);
  size_t fsz = (size_t)st.st_size;
  const char* in = nullptr;
  if (fsz) {
    void* m = mmap(nullptr, fsz, PROT_READ, MAP_PRIVATE, fd, 0);
    if (m == MAP_FAILED) die("mmap input failed");
    in = (const char*)m;
  }
  ::close(fd);
  if (fsz && in[fsz - 1] != '\n') die("input does not end with newline");
  if (mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) die("cannot create store dir " + dir);
  Writer W(dir + "/hits.bin");

  // ---- chunking + line counting ----
  size_t nch = std::max<size_t>((size_t)T * 4, fsz / (64u << 20) + 1);
  if (fsz < (1u << 20)) nch = 1;
  std::vector<Chunk> ch(nch);
  {
    std::vector<size_t> bnd(nch + 1); bnd[0] = 0; bnd[nch] = fsz;
    for (size_t k = 1; k < nch; k++) {
      size_t p = std::max(bnd[k - 1], fsz * k / nch);
      if (p > 0 && p < fsz) { const char* q = (const char*)memchr(in + p - 1, '\n', fsz - p + 1); p = q ? (size_t)(q - in) + 1 : fsz; }
      bnd[k] = std::min(p, fsz);
    }
    for (size_t k = 0; k < nch; k++) { ch[k].b = in + bnd[k]; ch[k].e = in + bnd[k + 1]; }
  }
  pool.parallel_for(nch, [&](size_t k) {
    uint64_t n = 0; const char* p = ch[k].b;
    while (p < ch[k].e) { const char* q = (const char*)memchr(p, '\n', (size_t)(ch[k].e - p)); if (!q) break; n++; p = q + 1; }
    ch[k].nrows = n;
  });
  uint64_t N = 0;
  for (auto& c : ch) { c.row0 = N; N += c.nrows; }
  if (N >= (1ull << 32) - 1) die("too many rows for this format (max 2^32-2)");
  double t_count = now();

  // ---- parse ----
  std::vector<Raw> cols(NC);
  std::vector<int> strcols;
  for (int c = 0; c < NC; c++) {
    cols[c].t = SCHEMA[c].t;
    if (SCHEMA[c].t == C_STR) { cols[c].sidx = (int)strcols.size(); strcols.push_back(c); }
  }
  const int NS = (int)strcols.size();
  pool.parallel_for(NC, [&](size_t c) {
    if (cols[c].t == C_STR) cols[c].ids.resize(N); else cols[c].ints.resize((size_t)N * raw_size(cols[c].t));
  });
  pool.parallel_for(nch, [&](size_t k) {
    ch[k].dicts.resize(NS); ch[k].strlen_sum.assign(NS, 0); ch[k].nempty.assign(NS, 0);
    parse_chunk(ch[k], cols);
  });
  double t_parse = now();

  // ---- row order: sort by (CounterID, EventDate, EventTime) ----
  const int cCounter = 6, cDate = 5, cTime = 4;
  std::vector<uint32_t> perm(N);
  {
    struct PK { uint64_t hi, lo; uint32_t row; };
    std::vector<PK> keys(N);
    const int32_t* cid = (const int32_t*)cols[cCounter].ints.data();
    const int32_t* dd = (const int32_t*)cols[cDate].ints.data();
    const int64_t* tt = (const int64_t*)cols[cTime].ints.data();
    size_t P = (size_t)T * 4;
    pool.parallel_for(P, [&](size_t s) {
      for (uint64_t i = N * s / P; i < N * (s + 1) / P; i++)
        keys[i] = {((uint64_t)((uint32_t)cid[i] ^ 0x80000000u) << 32) | (uint32_t)((uint32_t)dd[i] ^ 0x80000000u), (uint64_t)tt[i] ^ (1ull << 63), (uint32_t)i};
    });
    psort(pool, keys, [](const PK& a, const PK& b) { return a.hi != b.hi ? a.hi < b.hi : a.lo != b.lo ? a.lo < b.lo : a.row < b.row; });
    pool.parallel_for(P, [&](size_t s) { for (uint64_t i = N * s / P; i < N * (s + 1) / P; i++) perm[i] = keys[i].row; });
  }
  double t_sort = now();

  std::vector<Meta> metas(NC);
  // ---- string columns ----
  std::vector<uint64_t> cbase(nch + 1);
  for (int si = 0; si < NS; si++) {
    const int c = strcols[si];
    Meta& M = metas[c];
    M.adds("type", "VARCHAR");
    cbase[0] = 0;
    for (size_t k = 0; k < nch; k++) cbase[k + 1] = cbase[k] + ch[k].dicts[si].ents.size();
    const uint64_t TOT = cbase[nch];
    struct SE { uint64_t pre; const uint8_t* p; uint32_t len; uint32_t g; };
    std::vector<SE> E(TOT);
    pool.parallel_for(nch, [&](size_t k) {
      auto& en = ch[k].dicts[si].ents;
      for (size_t j = 0; j < en.size(); j++) {
        const uint8_t* s = (const uint8_t*)en[j].s; uint32_t l = en[j].len;
        uint64_t pre = 0; for (uint32_t q = 0; q < 8 && q < l; q++) pre |= (uint64_t)s[q] << (56 - 8 * q);
        E[cbase[k] + j] = {pre, s, l, (uint32_t)(cbase[k] + j)};
      }
    });
    auto less = [](const SE& a, const SE& b) {
      if (a.pre != b.pre) return a.pre < b.pre;
      uint32_t m = std::min(a.len, b.len);
      if (m > 8) { int r = memcmp(a.p + 8, b.p + 8, m - 8); if (r) return r < 0; }
      return a.len < b.len;
    };
    psort(pool, E, less);
    // unique + remap
    std::vector<uint32_t> remap(TOT);
    const size_t P = std::max<size_t>(1, std::min<size_t>((size_t)T * 4, TOT / 4096 + 1));
    std::vector<uint64_t> pu(P + 1, 0);
    auto same = [&](size_t i) { return i > 0 && E[i].len == E[i - 1].len && E[i].pre == E[i - 1].pre && (E[i].len <= 8 || memcmp(E[i].p + 8, E[i - 1].p + 8, E[i].len - 8) == 0); };
    pool.parallel_for(P, [&](size_t s) { uint64_t n = 0; for (size_t i = TOT * s / P; i < TOT * (s + 1) / P; i++) n += !same(i); pu[s + 1] = n; });
    for (size_t s = 0; s < P; s++) pu[s + 1] += pu[s];
    const uint64_t D = pu[P];
    std::vector<std::pair<const uint8_t*, uint32_t>> U(D);
    pool.parallel_for(P, [&](size_t s) {
      uint64_t code = pu[s];
      for (size_t i = TOT * s / P; i < TOT * (s + 1) / P; i++) {
        if (!same(i)) { U[code] = {E[i].p, E[i].len}; code++; }
        remap[E[i].g] = (uint32_t)(code - 1);
      }
    });
    std::vector<SE>().swap(E);
    std::vector<uint32_t>& ids = cols[c].ids;
    pool.parallel_for(nch, [&](size_t k) {
      const uint32_t* rm = remap.data() + cbase[k];
      for (uint64_t r = ch[k].row0; r < ch[k].row0 + ch[k].nrows; r++) ids[r] = rm[ids[r]];
    });
    std::vector<uint32_t>().swap(remap);
    int w = width_for(D ? D - 1 : 0);
    finish_codes(&pool, W, M, N, w, perm, [&](uint32_t i) { return (uint64_t)ids[i]; });
    // histogram
    if (D <= HIST_MAX && N) {
      size_t PP = (size_t)T;
      std::vector<std::vector<uint32_t>> part(PP);
      pool.parallel_for(PP, [&](size_t s) { part[s].assign(D, 0); for (uint64_t i = N * s / PP; i < N * (s + 1) / PP; i++) part[s][ids[i]]++; });
      std::vector<uint32_t> h(D, 0);
      for (auto& pt : part) for (uint64_t d = 0; d < D; d++) h[d] += pt[d];
      M.add("hist", 1); M.add("hist_off", W.append(h.data(), h.size() * 4));
    } else M.add("hist", 0);
    std::vector<uint32_t>().swap(ids);
    // front coding (blocks of SDICT_BLOCK) + per-column canonical Huffman code for the suffix bytes.
    // pass 1 (parallel over block groups): shared prefix lengths, byte frequencies, statistics
    const uint64_t NB = (D + SDICT_BLOCK - 1) / SDICT_BLOCK;
    std::vector<uint64_t> boff(NB + 1, 0);
    const size_t G = std::max<size_t>(1, std::min<size_t>((size_t)T * 4, NB / 64 + 1));
    std::vector<std::vector<uint8_t>> gbuf(G);
    std::vector<uint32_t> pre(D);
    std::vector<std::array<uint64_t, 256>> gfreq(G);
    std::vector<uint64_t> gmaxlen(G, 0), gminlen(G, ~0ull), gdict(G, 0); std::vector<uint8_t> gascii(G, 1), gutf8(G, 1);
    pool.parallel_for(G, [&](size_t g) {
      uint64_t b0 = NB * g / G, b1 = NB * (g + 1) / G;
      auto& fr = gfreq[g]; fr.fill(0);
      for (uint64_t cc = b0 * SDICT_BLOCK; cc < std::min<uint64_t>(D, b1 * SDICT_BLOCK); cc++) {
        const uint8_t* s = U[cc].first; uint32_t l = U[cc].second, pr = 0;
        if (cc % SDICT_BLOCK) {
          const uint8_t* q = U[cc - 1].first; uint32_t m = std::min(l, U[cc - 1].second);
          while (pr < m && s[pr] == q[pr]) pr++;
        }
        pre[cc] = pr;
        for (uint32_t j = pr; j < l; j++) fr[s[j]]++;
        gmaxlen[g] = std::max<uint64_t>(gmaxlen[g], l); gminlen[g] = std::min<uint64_t>(gminlen[g], l); gdict[g] += l;
        if (gascii[g]) for (uint32_t j = 0; j < l; j++) if (s[j] & 0x80) { gascii[g] = 0; break; }
        if (gutf8[g] && !gascii[g] && !valid_utf8(s, l)) gutf8[g] = 0;
      }
    });
    uint64_t freq[256] = {0};
    for (size_t g = 0; g < G; g++) for (int k = 0; k < 256; k++) freq[k] += gfreq[g][k];
    uint8_t hlen[256]; uint32_t hcode[256];
    huff_lengths(freq, hlen); huff_codes(hlen, hcode);
    // pass 2: encode blocks: [varint len | (varint pre, varint suf)*] then MSB-first Huffman bits of all suffix bytes
    pool.parallel_for(G, [&](size_t g) {
      uint64_t b0 = NB * g / G, b1 = NB * (g + 1) / G;
      auto& o = gbuf[g];
      for (uint64_t b = b0; b < b1; b++) {
        boff[b + 1] = o.size();  // relative start of block b; fixed below
        uint64_t c0 = b * SDICT_BLOCK, c1 = std::min<uint64_t>(D, c0 + SDICT_BLOCK);
        for (uint64_t cc = c0; cc < c1; cc++) { if (cc != c0) put_varint(o, pre[cc]); put_varint(o, U[cc].second - pre[cc]); }
        uint64_t acc = 0; int nb = 0;
        for (uint64_t cc = c0; cc < c1; cc++) {
          const uint8_t* s = U[cc].first;
          for (uint32_t j = pre[cc]; j < U[cc].second; j++) {
            acc = (acc << hlen[s[j]]) | hcode[s[j]]; nb += hlen[s[j]];
            while (nb >= 8) { nb -= 8; o.push_back((uint8_t)(acc >> nb)); }
          }
        }
        if (nb) o.push_back((uint8_t)(acc << (8 - nb)));
      }
    });
    std::vector<uint32_t>().swap(pre);
    // concatenate groups; block offsets: boff[b] = start of block b
    std::vector<uint8_t> blob; uint64_t tot = 0;
    for (size_t g = 0; g < G; g++) tot += gbuf[g].size();
    blob.reserve(tot);
    std::vector<uint64_t> starts(NB + 1, 0);
    for (size_t g = 0; g < G; g++) {
      uint64_t b0 = NB * g / G, b1 = NB * (g + 1) / G, gb = blob.size();
      for (uint64_t b = b0; b < b1; b++) starts[b] = gb + boff[b + 1];
      blob.insert(blob.end(), gbuf[g].begin(), gbuf[g].end());
      std::vector<uint8_t>().swap(gbuf[g]);
    }
    starts[NB] = blob.size();
    uint64_t maxlen = 0, minlen = D ? ~0ull : 0, dictbytes = 0; bool ascii = true, utf8 = true;
    for (size_t g = 0; g < G; g++) { maxlen = std::max(maxlen, gmaxlen[g]); if (D) minlen = std::min(minlen, gminlen[g]); dictbytes += gdict[g]; ascii &= gascii[g] != 0; utf8 &= gutf8[g] != 0; }
    M.adds("enc", "sdict"); M.add("width", w); M.add("ncodes", D); M.add("ndistinct", D);
    M.add("sdict_block", SDICT_BLOCK);
    M.add("sdict_huff_off", W.append(hlen, 256));
    M.add("sdict_boff_off", W.append(starts.data(), starts.size() * 8));
    M.add("sdict_data_off", W.append(blob.data(), blob.size()));
    M.add("sdict_data_bytes", (uint64_t)blob.size());
    uint64_t lsum = 0, nempty = 0;
    for (auto& k : ch) { lsum += k.strlen_sum[si]; nempty += k.nempty[si]; }
    M.add("dict_bytes", dictbytes); M.add("total_len", lsum); M.add("empty_rows", nempty);
    M.add("empty_code", (int64_t)(D && U[0].second == 0 ? 0 : -1));
    M.add("minlen", minlen); M.add("maxlen", maxlen); M.add("ascii", (int)ascii); M.add("valid_utf8", (int)utf8);
    M.add("constant", (int)(D == 1)); M.add("unique", (int)(D == N));
    if (D) {
      auto esc = [](const uint8_t* s, uint32_t l) { std::string o; for (uint32_t j = 0; j < l && j < 200; j++) { char ch2 = (char)s[j]; if (ch2 == '\\') o += "\\\\"; else if (ch2 == '\n') o += "\\n"; else if (ch2 == '\t') o += "\\t"; else if ((unsigned char)ch2 < 32) o += "?"; else o += ch2; } return o; };
      M.adds("min_text", esc(U[0].first, U[0].second)); M.adds("max_text", esc(U[D - 1].first, U[D - 1].second));
    }
  }
  double t_str = now();

  // ---- integer columns (one task per column) ----
  std::vector<int> intcols;
  for (int c = 0; c < NC; c++) if (SCHEMA[c].t != C_STR) intcols.push_back(c);
  // biggest work first: 64-bit columns
  std::stable_sort(intcols.begin(), intcols.end(), [](int a, int b) { return raw_size(SCHEMA[a].t) > raw_size(SCHEMA[b].t); });
  pool.parallel_for(intcols.size(), [&](size_t k) {
    int c = intcols[k];
    switch (SCHEMA[c].t) {
      case C_I16: encode_int(W, metas[c], (const int16_t*)cols[c].ints.data(), N, SCHEMA[c].t, perm); break;
      case C_I32: case C_DATE: encode_int(W, metas[c], (const int32_t*)cols[c].ints.data(), N, SCHEMA[c].t, perm); break;
      default: encode_int(W, metas[c], (const int64_t*)cols[c].ints.data(), N, SCHEMA[c].t, perm); break;
    }
  });
  double t_int = now();

  // ---- table facts ----
  // EventDate == date part of EventTime for every row?
  std::atomic<bool> fd_date{true};
  {
    const int32_t* dd = (const int32_t*)cols[cDate].ints.data();
    const int64_t* tt = (const int64_t*)cols[cTime].ints.data();
    size_t P = (size_t)T * 4;
    pool.parallel_for(P, [&](size_t s) {
      for (uint64_t i = N * s / P; i < N * (s + 1) / P; i++) if (dd[i] != floor_div(tt[i], 86400)) { fd_date = false; break; }
    });
  }
  // spelling exceptions (non-canonical integers), rows mapped to store order
  std::vector<SpellExc> exc;
  for (auto& k : ch) for (auto& e : k.exc) exc.push_back(e);
  uint64_t exc_off = 0;
  if (!exc.empty()) {
    std::vector<uint32_t> inv(N);
    for (uint64_t i = 0; i < N; i++) inv[perm[i]] = (uint32_t)i;
    std::vector<uint8_t> buf;
    for (auto& e : exc) {
      uint64_t row = inv[e.row]; uint32_t col = e.col, len = (uint32_t)e.text.size();
      buf.insert(buf.end(), (uint8_t*)&row, (uint8_t*)&row + 8); buf.insert(buf.end(), (uint8_t*)&col, (uint8_t*)&col + 4);
      buf.insert(buf.end(), (uint8_t*)&len, (uint8_t*)&len + 4); buf.insert(buf.end(), e.text.begin(), e.text.end());
    }
    exc_off = W.append(buf.data(), buf.size());
  }
  W.finish();

  // ---- meta file ----
  std::string meta = "# AgentDB store metadata. Format documented in CATALOG.md. Read through store.h.\n[table]\n";
  auto line = [&](const std::string& k, const std::string& v) { meta += k; meta += '='; meta += v; meta += '\n'; };
  line("format", "agentdb-hits-1"); line("table", "hits"); line("data_file", "hits.bin");
  line("nrows", std::to_string(N)); line("ncols", std::to_string(NC));
  std::string names; for (int c = 0; c < NC; c++) { if (c) names += ','; names += SCHEMA[c].name; }
  line("columns", names);
  line("zone_rows", std::to_string(ZONE_ROWS));
  line("sort_key", "CounterID,EventDate,EventTime");
  line("eventdate_is_date_of_eventtime", fd_date ? "1" : "0");
  line("spelling_exceptions", std::to_string(exc.size()));
  if (!exc.empty()) line("spelling_exceptions_off", std::to_string(exc_off));
  line("data_bytes", std::to_string(W.size()));
  for (int c = 0; c < NC; c++) {
    meta += "\n[column "; meta += SCHEMA[c].name; meta += "]\n";
    line("index", std::to_string(c));
    for (auto& kv : metas[c].kv) line(kv.first, kv.second);
  }
  {
    std::string mp = dir + "/hits.meta";
    int mfd = ::open(mp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (mfd < 0) die("cannot create " + mp);
    if (write(mfd, meta.data(), meta.size()) != (ssize_t)meta.size()) die("meta write failed");
    if (!getenv("ADB_NOSYNC") && fdatasync(mfd) != 0) die("fsync meta failed");
    ::close(mfd);
    int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
    if (dfd >= 0) { fsync(dfd); ::close(dfd); }
  }
  double t_end = now();
  fprintf(stderr, "load: rows=%llu threads=%d count=%.3f parse=%.3f sort=%.3f strings=%.3f ints=%.3f write+sync=%.3f total=%.3f s, data=%.1f MB\n",
          (unsigned long long)N, T, t_count - t0, t_parse - t_count, t_sort - t_parse, t_str - t_sort, t_int - t_str, t_end - t_int, t_end - t0, W.size() / 1e6);
  return 0;
}
