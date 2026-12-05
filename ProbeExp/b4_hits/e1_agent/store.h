// store.h -- header-only C++17 reader for an AgentDB "hits" store (format agentdb-hits-1).
// See CATALOG.md for the layout, encodings, facts and usage guidance.
//
//   adb::Store st = adb::Store::open("/path/to/store");      // ~10 us: reads hits.meta, maps hits.bin (lazily)
//   adb::Column c = st.column("CounterID");                  // ~2-5 us: parses that column's section only
//   c.visit_codes([&](auto* codes) { ... codes[row] ... });  // raw code array (uint8/16/32/64)
//   int64_t v = c.value_of(code);                            // monotone code -> value
//
// Everything is read-only and thread-safe after construction (Column objects are cheap to copy).
#pragma once
#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace adb {

// ------------------------------------------------------------------------------------------------
// Calendar helpers. DATE = days since 1970-01-01, TIMESTAMP = seconds since 1970-01-01 00:00:00
// (no time zone; proleptic Gregorian). Both are stored/returned as int64.
// ------------------------------------------------------------------------------------------------
inline int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
  y -= m <= 2;
  const int64_t era = (y >= 0 ? y : y - 399) / 400;
  const unsigned yoe = (unsigned)(y - era * 400);
  const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
  const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  return era * 146097 + (int64_t)doe - 719468;
}
inline void civil_from_days(int64_t z, int64_t& y, unsigned& m, unsigned& d) {
  z += 719468;
  const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
  const unsigned doe = (unsigned)(z - era * 146097);
  const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
  const int64_t yy = (int64_t)yoe + era * 400;
  const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  const unsigned mp = (5 * doy + 2) / 153;
  d = doy - (153 * mp + 2) / 5 + 1;
  m = mp < 10 ? mp + 3 : mp - 9;
  y = yy + (m <= 2);
}
inline int64_t floor_div(int64_t a, int64_t b) { int64_t q = a / b; return q - ((a % b != 0) && ((a < 0) != (b < 0))); }
// "YYYY-MM-DD" -> days.  Throws on malformed input.
inline int64_t parse_date(std::string_view s) {
  auto dig = [&](size_t i) { if (i >= s.size() || s[i] < '0' || s[i] > '9') throw std::runtime_error("bad date: " + std::string(s)); return s[i] - '0'; };
  if (s.size() < 10 || s[4] != '-' || s[7] != '-') throw std::runtime_error("bad date: " + std::string(s));
  int64_t y = dig(0) * 1000 + dig(1) * 100 + dig(2) * 10 + dig(3);
  unsigned m = dig(5) * 10 + dig(6), d = dig(8) * 10 + dig(9);
  return days_from_civil(y, m, d);
}
// "YYYY-MM-DD HH:MM:SS" (or just "YYYY-MM-DD" = midnight) -> seconds.
inline int64_t parse_timestamp(std::string_view s) {
  int64_t days = parse_date(s);
  if (s.size() == 10) return days * 86400;
  auto dig = [&](size_t i) { if (i >= s.size() || s[i] < '0' || s[i] > '9') throw std::runtime_error("bad timestamp: " + std::string(s)); return s[i] - '0'; };
  if (s.size() != 19 || s[10] != ' ' || s[13] != ':' || s[16] != ':') throw std::runtime_error("bad timestamp: " + std::string(s));
  return days * 86400 + (dig(11) * 10 + dig(12)) * 3600 + (dig(14) * 10 + dig(15)) * 60 + dig(17) * 10 + dig(18);
}
// Writes exactly 10 chars "YYYY-MM-DD" (years 0..9999).
inline void format_date(int64_t days, char* out) {
  int64_t y; unsigned m, d; civil_from_days(days, y, m, d);
  out[0] = '0' + (char)(y / 1000 % 10); out[1] = '0' + (char)(y / 100 % 10); out[2] = '0' + (char)(y / 10 % 10); out[3] = '0' + (char)(y % 10);
  out[4] = '-'; out[5] = '0' + (char)(m / 10); out[6] = '0' + (char)(m % 10); out[7] = '-'; out[8] = '0' + (char)(d / 10); out[9] = '0' + (char)(d % 10);
}
// Writes exactly 19 chars "YYYY-MM-DD HH:MM:SS".
inline void format_timestamp(int64_t secs, char* out) {
  int64_t days = floor_div(secs, 86400); int64_t r = secs - days * 86400;
  format_date(days, out);
  int h = (int)(r / 3600), mi = (int)(r / 60 % 60), se = (int)(r % 60);
  out[10] = ' '; out[11] = '0' + h / 10; out[12] = '0' + h % 10; out[13] = ':'; out[14] = '0' + mi / 10; out[15] = '0' + mi % 10;
  out[16] = ':'; out[17] = '0' + se / 10; out[18] = '0' + se % 10;
}
inline std::string date_str(int64_t days) { char b[10]; format_date(days, b); return std::string(b, 10); }
inline std::string timestamp_str(int64_t secs) { char b[19]; format_timestamp(secs, b); return std::string(b, 19); }

// LEB128 unsigned varint (used inside string dictionaries).
inline uint64_t read_varint(const uint8_t*& p) {
  uint64_t v = *p & 0x7f; int sh = 7;
  while (*p++ & 0x80) { v |= (uint64_t)(*p & 0x7f) << sh; sh += 7; }
  return v;
}

enum class Type { SMALLINT, INTEGER, BIGINT, DATE, TIMESTAMP, VARCHAR };
enum class Enc { FOR, DICT, SDICT };
inline const char* type_name(Type t) {
  switch (t) { case Type::SMALLINT: return "SMALLINT"; case Type::INTEGER: return "INTEGER"; case Type::BIGINT: return "BIGINT";
    case Type::DATE: return "DATE"; case Type::TIMESTAMP: return "TIMESTAMP"; default: return "VARCHAR"; }
}

namespace detail {
struct Map {  // read-only mmap of a whole file (MAP_SHARED, lazily faulted)
  const uint8_t* p = nullptr; size_t n = 0;
  ~Map() { if (p && n) munmap((void*)p, n); }
};
inline std::shared_ptr<Map> map_file(const std::string& path) {
  int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) throw std::runtime_error("cannot open " + path + ": " + strerror(errno));
  struct stat st; fstat(fd, &st);
  auto m = std::make_shared<Map>();
  m->n = (size_t)st.st_size;
  if (m->n) {
    void* a = mmap(nullptr, m->n, PROT_READ, MAP_SHARED, fd, 0);
    if (a == MAP_FAILED) { ::close(fd); throw std::runtime_error("mmap failed: " + path); }
    m->p = (const uint8_t*)a;
  }
  ::close(fd);
  return m;
}
inline std::shared_ptr<Map> zero_map(size_t n) {  // anonymous all-zero read-only mapping (costs no memory)
  auto m = std::make_shared<Map>(); m->n = n ? n : 1;
  void* a = mmap(nullptr, m->n, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (a == MAP_FAILED) throw std::runtime_error("anonymous mmap failed");
  m->p = (const uint8_t*)a; return m;
}
inline std::string read_small_file(const std::string& path) {
  int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) throw std::runtime_error("cannot open " + path + ": " + strerror(errno));
  struct stat st; fstat(fd, &st);
  std::string s((size_t)st.st_size, '\0'); size_t got = 0;
  while (got < s.size()) { ssize_t r = ::read(fd, &s[got], s.size() - got); if (r <= 0) break; got += (size_t)r; }
  ::close(fd); s.resize(got); return s;
}
using KV = std::vector<std::pair<std::string, std::string>>;
// Parses "key=value" lines of the section starting at `pos` until the next line starting with '['.
inline KV parse_section(const std::string& txt, size_t pos) {
  KV kv;
  while (pos < txt.size() && txt[pos] != '[') {
    size_t e = txt.find('\n', pos); if (e == std::string::npos) e = txt.size();
    if (e > pos && txt[pos] != '#') {
      size_t q = txt.find('=', pos);
      if (q != std::string::npos && q < e) kv.emplace_back(txt.substr(pos, q - pos), txt.substr(q + 1, e - q - 1));
    }
    pos = e + 1;
  }
  return kv;
}
inline __int128 parse_i128(const std::string& s) {
  size_t i = 0; bool neg = false; __int128 v = 0;
  if (i < s.size() && s[i] == '-') { neg = true; i++; }
  if (i >= s.size()) throw std::invalid_argument("not an integer: " + s);
  for (; i < s.size(); i++) { if (s[i] < '0' || s[i] > '9') throw std::invalid_argument("not an integer: " + s); v = v * 10 + (s[i] - '0'); }
  return neg ? -v : v;
}
inline const std::string* kv_find(const KV& kv, std::string_view k) {
  for (auto& p : kv) if (p.first == k) return &p.second;
  return nullptr;
}
}  // namespace detail

// ------------------------------------------------------------------------------------------------
// Front-coded, Huffman-compressed, byte-wise sorted string dictionary. Entry `code` is the code-th
// smallest distinct string of the column (memcmp order; a proper prefix sorts first). Entries are
// grouped in blocks of `block` (=16) entries; block b starts at data + boff[b] and holds
//   header : varint len(entry0), then for each further entry: varint shared_prefix_len_with_previous,
//            varint suffix_len                                         (LEB128 varints)
//   body   : the suffix bytes of all entries of the block (entry0: all its bytes), concatenated and
//            coded with the column's canonical Huffman code (<= 12 bits per byte, MSB-first bit
//            order), padded to a byte boundary.
// The code is given by 256 code lengths (huff_len); codes are assigned canonically: by increasing
// length, then byte value. decode_block()/for_each()/materialize() hide all of this.
// ------------------------------------------------------------------------------------------------
class StrDict {
 public:
  uint64_t n = 0;          // number of entries (= ndistinct)
  uint32_t block = 16;     // entries per block (<= 256)
  const uint64_t* boff = nullptr;  // nblocks()+1 byte offsets into data
  const uint8_t* data = nullptr;
  const uint8_t* huff_len = nullptr;  // 256 Huffman code lengths
  std::shared_ptr<std::vector<uint16_t>> table;  // 4096-entry decode table: (byte << 4) | code length
  uint64_t nblocks() const { return (n + block - 1) / block; }

  void build_table() {
    table = std::make_shared<std::vector<uint16_t>>(4096, 0);
    uint32_t next = 0;
    for (int l = 1; l <= 12; l++) {
      next <<= 1;
      for (int s = 0; s < 256; s++) if (huff_len[s] == l) {
        uint32_t lo = next << (12 - l), hi = (next + 1) << (12 - l);
        for (uint32_t k = lo; k < hi; k++) (*table)[k] = (uint16_t)((s << 4) | l);
        next++;
      }
    }
  }
  // Decodes `cnt` Huffman-coded bytes starting at bit `pos` of `bs` into out; advances pos.
  void huff_decode(const uint8_t* bs, uint64_t& pos, char* out, size_t cnt) const {
    const uint16_t* t = table->data();
    for (size_t i = 0; i < cnt; i++) {
      uint64_t w; memcpy(&w, bs + (pos >> 3), 8);
      w = __builtin_bswap64(w) << (pos & 7);
      uint16_t e = t[w >> 52];
      out[i] = (char)(e >> 4); pos += e & 15;
    }
  }
  // Parses the header of block b: fills pre[]/suf[] (entry count = return value), returns body pointer.
  const uint8_t* block_header(uint64_t b, uint32_t* pre, uint32_t* suf, uint32_t& cnt) const {
    const uint8_t* p = data + boff[b];
    uint64_t c0 = b * block, c1 = std::min<uint64_t>(n, c0 + block);
    cnt = (uint32_t)(c1 - c0);
    for (uint32_t k = 0; k < cnt; k++) { pre[k] = k ? (uint32_t)read_varint(p) : 0; suf[k] = (uint32_t)read_varint(p); }
    return p;
  }

  // Calls f(code, const char* s, size_t len) for every entry of block b, in code order.
  // `s` points into the caller-provided scratch buffer `buf` (valid during the call only).
  template <class F> void decode_block(uint64_t b, std::vector<char>& buf, F&& f) const {
    uint32_t pre[256], suf[256], cnt;
    const uint8_t* bs = block_header(b, pre, suf, cnt);
    uint64_t pos = 0, c0 = b * block;
    for (uint32_t k = 0; k < cnt; k++) {
      size_t need = (size_t)pre[k] + suf[k] + 64;
      if (buf.size() < need) buf.resize(need * 2);
      huff_decode(bs, pos, buf.data() + pre[k], suf[k]);
      f(c0 + k, (const char*)buf.data(), (size_t)pre[k] + suf[k]);
    }
  }
  // Calls f(code, s, len) for codes in [c0, c1) (decodes the covering blocks).
  template <class F> void for_each(uint64_t c0, uint64_t c1, F&& f) const {
    std::vector<char> buf(4096);
    if (c1 > n) c1 = n;
    for (uint64_t b = c0 / block; b * block < c1; b++)
      decode_block(b, buf, [&](uint64_t c, const char* s, size_t l) { if (c >= c0 && c < c1) f(c, s, l); });
  }
  std::string get(uint64_t code) const {
    if (code >= n) throw std::out_of_range("StrDict::get: code out of range");
    std::string r;
    std::vector<char> buf(4096);
    decode_block(code / block, buf, [&](uint64_t c, const char* s, size_t l) { if (c == code) r.assign(s, l); });
    return r;
  }
  // First code whose string is >= key (n if none). O(log(n/16)) block probes + one block decode.
  uint64_t lower_code(std::string_view key) const {
    uint64_t lo = 0, hi = nblocks();  // find last block whose first entry < key
    while (hi - lo > 1) {
      uint64_t mid = (lo + hi) / 2;
      if (first_of_block(mid) < key) lo = mid; else hi = mid;
    }
    uint64_t res = std::min<uint64_t>(n, (lo + 1) * block);
    bool found = false;
    std::vector<char> buf(4096);
    if (n) decode_block(lo, buf, [&](uint64_t c, const char* s, size_t l) { if (!found && std::string_view(s, l) >= key) { res = c; found = true; } });
    return res;
  }
  // Code of exactly `key`, or -1 if absent.
  int64_t find_code(std::string_view key) const {
    uint64_t c = lower_code(key);
    if (c < n && get(c) == key) return (int64_t)c;
    return -1;
  }
  // [lo, hi) range of codes whose string starts with `prefix` (empty range if none).
  std::pair<uint64_t, uint64_t> prefix_range(std::string_view prefix) const {
    uint64_t lo = lower_code(prefix);
    std::string up(prefix);  // smallest string greater than all strings with this prefix
    while (!up.empty() && (unsigned char)up.back() == 0xff) up.pop_back();
    if (up.empty()) return {lo, n};
    up.back() = (char)((unsigned char)up.back() + 1);
    return {lo, lower_code(up)};
  }

  // Fully decoded copy: string of code c = bytes[off[c] .. off[c+1]). `bytes` has 64 zero pad bytes at the end.
  struct Plain {
    std::vector<uint64_t> off;          // size()+1 offsets
    std::unique_ptr<char[]> bytes;      // off[size()] bytes + 64 zero pad bytes
    std::string_view get(uint64_t c) const { return std::string_view(bytes.get() + off[c], off[c + 1] - off[c]); }
    size_t size() const { return off.empty() ? 0 : off.size() - 1; }
    uint64_t nbytes() const { return off.empty() ? 0 : off.back(); }
  };
  // Decodes the whole dictionary using `nthreads` threads (two parallel passes over the blocks).
  Plain materialize(int nthreads = 1) const {
    Plain P; P.off.assign(n + 1, 0);
    uint64_t nb = nblocks();
    if (nthreads < 1) nthreads = 1;
    if ((uint64_t)nthreads > nb) nthreads = (int)std::max<uint64_t>(1, nb);
    auto run = [&](auto&& fn) {
      std::vector<std::thread> th;
      for (int t = 1; t < nthreads; t++) th.emplace_back(fn, t);
      fn(0);
      for (auto& x : th) x.join();
    };
    // pass 1: lengths (headers only)
    run([&](int t) {
      uint64_t b0 = nb * t / nthreads, b1 = nb * (t + 1) / nthreads;
      uint32_t pre[256], suf[256], cnt;
      for (uint64_t b = b0; b < b1; b++) {
        block_header(b, pre, suf, cnt);
        for (uint32_t k = 0; k < cnt; k++) P.off[b * block + k + 1] = (uint64_t)pre[k] + suf[k];
      }
    });
    for (uint64_t c = 0; c < n; c++) P.off[c + 1] += P.off[c];
    P.bytes.reset(new char[P.off[n] + 64]);  // not zero-filled (each byte is written below)
    memset(P.bytes.get() + P.off[n], 0, 64);
    // pass 2: decode in place
    run([&](int t) {
      uint64_t b0 = nb * t / nthreads, b1 = nb * (t + 1) / nthreads;
      uint32_t pre[256], suf[256], cnt;
      for (uint64_t b = b0; b < b1; b++) {
        const uint8_t* bs = block_header(b, pre, suf, cnt);
        uint64_t pos = 0;
        for (uint32_t k = 0; k < cnt; k++) {
          uint64_t c = b * block + k;
          char* dst = P.bytes.get() + P.off[c];
          if (pre[k]) memcpy(dst, P.bytes.get() + P.off[c - 1], pre[k]);
          huff_decode(bs, pos, dst + pre[k], suf[k]);
        }
      }
    });
    return P;
  }

 private:
  std::string first_of_block(uint64_t b) const {
    uint32_t pre[256], suf[256], cnt;
    const uint8_t* bs = block_header(b, pre, suf, cnt);
    std::string r(suf[0], '\0'); uint64_t pos = 0;
    huff_decode(bs, pos, &r[0], suf[0]);
    return r;
  }
};

class Store;

// ------------------------------------------------------------------------------------------------
// One column. Every column (integer or string) is an array of `nrows` unsigned codes of `width`
// bytes (1/2/4/8; width 0 = constant column, codes() then points at an all-zero mapping so it can
// still be read as uint8_t). The code -> value mapping is strictly increasing:
//   FOR  : value = base + code              (codes in [0, ncodes), not every code needs to occur)
//   DICT : value = int_dict()[code]         (sorted distinct values; every code occurs)
//   SDICT: value = str_dict().get(code)     (sorted distinct strings; every code occurs)
// so =, <, BETWEEN, MIN/MAX, ORDER BY and GROUP BY can all be done on codes.
// ------------------------------------------------------------------------------------------------
class Column {
 public:
  std::string name;
  int index = -1;          // position in the schema (0..104)
  Type type = Type::BIGINT;
  Enc enc = Enc::FOR;
  int width = 0;           // bytes per stored code: 0,1,2,4,8
  uint64_t nrows = 0;
  int64_t base = 0;        // FOR only
  uint64_t ncodes = 0;     // size of the code space: FOR max-min+1, DICT/SDICT ndistinct
  uint64_t zone_rows = 0;  // rows per zone of the zone map
  uint64_t nzones = 0;

  bool is_string() const { return type == Type::VARCHAR; }
  // ---- codes ----
  const void* codes() const { return codes_; }
  template <class T> const T* codes_as() const {
    if ((int)sizeof(T) != std::max(width, 1)) throw std::logic_error("codes_as: wrong width for column " + name);
    return (const T*)codes_;
  }
  // Calls f(const uintN_t* codes) with the array type matching width (width 0 -> const uint8_t* of zeros).
  template <class F> decltype(auto) visit_codes(F&& f) const {
    switch (width) {
      case 0: case 1: return f((const uint8_t*)codes_);
      case 2: return f((const uint16_t*)codes_);
      case 4: return f((const uint32_t*)codes_);
      default: return f((const uint64_t*)codes_);
    }
  }
  uint64_t code(uint64_t row) const {
    switch (width) {
      case 0: return 0;
      case 1: return ((const uint8_t*)codes_)[row];
      case 2: return ((const uint16_t*)codes_)[row];
      case 4: return ((const uint32_t*)codes_)[row];
      default: return ((const uint64_t*)codes_)[row];
    }
  }
  // ---- integer values (all non-VARCHAR types; DATE = days, TIMESTAMP = seconds since epoch) ----
  int64_t value_of(uint64_t c) const {
    if (enc == Enc::DICT) return idict_[c];
    if (enc == Enc::FOR) return (int64_t)((uint64_t)base + c);
    throw std::logic_error("value_of on VARCHAR column " + name);
  }
  int64_t value(uint64_t row) const { return value_of(code(row)); }
  const int64_t* int_dict() const { if (enc != Enc::DICT) throw std::logic_error("int_dict: column " + name + " is not DICT"); return idict_; }
  // Smallest code whose value >= v (ncodes if none) / smallest code whose value > v.
  uint64_t lower_code(int64_t v) const {
    if (enc == Enc::DICT) return (uint64_t)(std::lower_bound(idict_, idict_ + ncodes, v) - idict_);
    if (enc != Enc::FOR) throw std::logic_error("lower_code(int) on VARCHAR column " + name);
    if (ncodes == 0 || v <= base) return 0;
    uint64_t d = (uint64_t)v - (uint64_t)base;
    return d >= ncodes ? ncodes : d;
  }
  uint64_t upper_code(int64_t v) const {
    if (enc == Enc::DICT) return (uint64_t)(std::upper_bound(idict_, idict_ + ncodes, v) - idict_);
    if (enc != Enc::FOR) throw std::logic_error("upper_code(int) on VARCHAR column " + name);
    if (ncodes == 0 || v < base) return 0;
    uint64_t d = (uint64_t)v - (uint64_t)base;
    return d >= ncodes - 1 ? ncodes : d + 1;
  }
  // Code of exactly v, or -1 if v cannot occur (FOR: v outside [min,max]; DICT: v not in dictionary).
  // For FOR an in-range v may still have zero rows.
  int64_t find_code(int64_t v) const {
    uint64_t c = lower_code(v);
    if (c < ncodes && value_of(c) == v) return (int64_t)c;
    return -1;
  }
  // ---- strings ----
  const StrDict& str_dict() const { if (enc != Enc::SDICT) throw std::logic_error("str_dict on non-VARCHAR column " + name); return sdict_; }
  std::string string_of(uint64_t c) const { return str_dict().get(c); }
  uint64_t lower_code(std::string_view s) const { return str_dict().lower_code(s); }
  int64_t find_code(std::string_view s) const { return str_dict().find_code(s); }
  int64_t find_code(const char* s) const { return find_code(std::string_view(s)); }
  // ---- statistics ----
  bool has_hist() const { return hist_ != nullptr; }
  // hist()[c] = number of rows with code c (c < ncodes). Present iff ncodes <= 65536 (fact hist=1).
  const uint32_t* hist() const { if (!hist_) throw std::logic_error("column " + name + " has no histogram (hist=0)"); return hist_; }
  // Zone map: zones()[2*z] = min code, zones()[2*z+1] = max code over rows [z*zone_rows, min(nrows,(z+1)*zone_rows)).
  const uint64_t* zones() const { return zones_; }
  uint64_t zone_min(uint64_t z) const { return zones_[2 * z]; }
  uint64_t zone_max(uint64_t z) const { return zones_[2 * z + 1]; }

  // ---- facts (all key=value lines of this column's section in hits.meta) ----
  bool has_fact(std::string_view k) const { return detail::kv_find(kv_, k) != nullptr; }
  const std::string& fact(std::string_view k) const {
    auto* v = detail::kv_find(kv_, k);
    if (!v) throw std::out_of_range("column " + name + ": unknown fact '" + std::string(k) + "'");
    return *v;
  }
  int64_t fact_i64(std::string_view k) const { return std::stoll(fact(k)); }
  uint64_t fact_u64(std::string_view k) const { return std::stoull(fact(k)); }
  __int128 fact_i128(std::string_view k) const { return detail::parse_i128(fact(k)); }  // e.g. "sum"
  bool fact_bool(std::string_view k) const { return fact_i64(k) != 0; }
  const detail::KV& facts() const { return kv_; }
  // Convenience accessors for the most used facts.
  uint64_t ndistinct() const { return (uint64_t)fact_i64("ndistinct"); }
  bool sorted() const { return fact_bool("sorted"); }      // codes (and values) non-decreasing in row order
  int64_t min_value() const { return fact_i64("min"); }      // integers only
  int64_t max_value() const { return fact_i64("max"); }

 private:
  friend class Store;
  detail::KV kv_;
  std::shared_ptr<detail::Map> data_, zero_;
  const void* codes_ = nullptr;
  const int64_t* idict_ = nullptr;
  StrDict sdict_;
  const uint32_t* hist_ = nullptr;
  const uint64_t* zones_ = nullptr;
};

// ------------------------------------------------------------------------------------------------
class Store {
 public:
  // Opens the store: reads `hits.meta` (small text file) and maps `hits.bin` lazily (no page is
  // touched until used). Column sections are parsed only when column() is called.
  static Store open(const std::string& dir) {
    Store s; s.dir_ = dir;
    s.meta_ = detail::read_small_file(dir + "/hits.meta");
    size_t p = s.meta_.find("[table]\n");
    if (p == std::string::npos) throw std::runtime_error("hits.meta: no [table] section");
    s.tkv_ = detail::parse_section(s.meta_, p + 8);
    if (s.fact("format") != "agentdb-hits-1") throw std::runtime_error("unsupported store format " + s.fact("format"));
    s.nrows_ = (uint64_t)s.fact_i64("nrows");
    s.data_ = detail::map_file(dir + "/" + s.fact("data_file"));
    return s;
  }
  uint64_t nrows() const { return nrows_; }
  const std::string& dir() const { return dir_; }
  // Column names in schema order.
  std::vector<std::string> column_names() const {
    std::vector<std::string> r; const std::string& c = fact("columns"); size_t a = 0;
    while (a <= c.size()) { size_t b = c.find(',', a); if (b == std::string::npos) b = c.size(); r.push_back(c.substr(a, b - a)); a = b + 1; }
    return r;
  }
  // Table-level facts ([table] section of hits.meta). Unknown key -> throws std::out_of_range.
  bool has_fact(std::string_view k) const { return detail::kv_find(tkv_, k) != nullptr; }
  const std::string& fact(std::string_view k) const {
    auto* v = detail::kv_find(tkv_, k);
    if (!v) throw std::out_of_range("table: unknown fact '" + std::string(k) + "'");
    return *v;
  }
  int64_t fact_i64(std::string_view k) const { return std::stoll(fact(k)); }
  bool fact_bool(std::string_view k) const { return fact_i64(k) != 0; }
  const detail::KV& facts() const { return tkv_; }

  // Opens one column (throws std::out_of_range for an unknown name).
  Column column(std::string_view name) const {
    std::string hdr = "\n[column " + std::string(name) + "]\n";
    size_t p = meta_.find(hdr);
    if (p == std::string::npos) throw std::out_of_range("unknown column '" + std::string(name) + "'");
    Column c; c.kv_ = detail::parse_section(meta_, p + hdr.size());
    c.name = std::string(name); c.data_ = data_;
    c.index = (int)c.fact_i64("index");
    const std::string& t = c.fact("type");
    c.type = t == "SMALLINT" ? Type::SMALLINT : t == "INTEGER" ? Type::INTEGER : t == "BIGINT" ? Type::BIGINT
           : t == "DATE" ? Type::DATE : t == "TIMESTAMP" ? Type::TIMESTAMP : Type::VARCHAR;
    const std::string& e = c.fact("enc");
    c.enc = e == "for" ? Enc::FOR : e == "dict" ? Enc::DICT : Enc::SDICT;
    c.width = (int)c.fact_i64("width");
    c.nrows = nrows_;
    c.ncodes = c.fact_u64("ncodes");
    c.zone_rows = (uint64_t)fact_i64("zone_rows");
    c.nzones = (nrows_ + c.zone_rows - 1) / c.zone_rows;
    const uint8_t* D = data_->p;
    if (c.enc == Enc::FOR) c.base = c.fact_i64("base");
    if (c.width > 0) c.codes_ = D + c.fact_i64("codes_off");
    else { c.zero_ = detail::zero_map(nrows_ + 64); c.codes_ = c.zero_->p; }
    if (c.enc == Enc::DICT) c.idict_ = (const int64_t*)(D + c.fact_i64("dict_off"));
    if (c.enc == Enc::SDICT) {
      c.sdict_.n = c.ncodes; c.sdict_.block = (uint32_t)c.fact_i64("sdict_block");
      c.sdict_.boff = (const uint64_t*)(D + c.fact_i64("sdict_boff_off"));
      c.sdict_.data = D + c.fact_i64("sdict_data_off");
      c.sdict_.huff_len = D + c.fact_i64("sdict_huff_off");
      if (c.sdict_.block > 256) throw std::runtime_error("sdict_block > 256 unsupported");
      c.sdict_.build_table();
    }
    if (c.fact_bool("hist")) c.hist_ = (const uint32_t*)(D + c.fact_i64("hist_off"));
    if (c.nzones) c.zones_ = (const uint64_t*)(D + c.fact_i64("zones_off"));
    return c;
  }
  // Integer spellings that were not canonical in the source file (e.g. leading zeros); needed only
  // to reproduce the raw text exactly. Each entry: (row, column index, raw text). Usually empty.
  struct SpellingException { uint64_t row; int col; std::string text; };
  std::vector<SpellingException> spelling_exceptions() const {
    std::vector<SpellingException> r;
    uint64_t n = (uint64_t)fact_i64("spelling_exceptions");
    if (!n) return r;
    const uint8_t* p = data_->p + fact_i64("spelling_exceptions_off");
    for (uint64_t i = 0; i < n; i++) {
      SpellingException x; uint32_t col, len;
      memcpy(&x.row, p, 8); memcpy(&col, p + 8, 4); memcpy(&len, p + 12, 4); p += 16;
      x.col = (int)col; x.text.assign((const char*)p, len); p += len; r.push_back(std::move(x));
    }
    return r;
  }

 private:
  std::string dir_, meta_;
  detail::KV tkv_;
  uint64_t nrows_ = 0;
  std::shared_ptr<detail::Map> data_;
};

}  // namespace adb
