// fastmeta.h -- a lean replacement for adb::Store / adb::Column (store.h) for the few columns h4 needs.
// Same file format and the same semantics as store.h (hits.meta: "[table]" section, then one
// "[column <Name>]" section per column of key=value lines; first occurrence of a key wins), but:
//   * hits.meta is mmap'ed instead of read into a std::string,
//   * only the requested keys are looked up (no per-key std::string allocations),
//   * the Huffman decode table of a string dictionary is built only on request.
// Code -> value mapping, lower/upper/find_code are copied from store.h.
#pragma once
#include "store.h"

#include <charconv>
#include <immintrin.h>

namespace h4 {

[[noreturn]] inline void meta_fail(const std::string& m) {
  fprintf(stderr, "store error: %s\n", m.c_str());
  fflush(stderr);
  _exit(1);
}

// Section body that starts at `start`: up to (excluding) the first line that begins with '['.
inline std::string_view section_at(std::string_view all, size_t start) {
  if (start >= all.size() || all[start] == '[') return all.substr(std::min(start, all.size()), 0);
  size_t e = all.find("\n[", start);
  return all.substr(start, (e == std::string_view::npos ? all.size() : e + 1) - start);
}
inline bool find_key(std::string_view sec, std::string_view key, std::string_view& val) {
  size_t pos = 0;
  while (pos < sec.size()) {
    size_t e = sec.find('\n', pos);
    if (e == std::string_view::npos) e = sec.size();
    std::string_view line = sec.substr(pos, e - pos);
    if (!line.empty() && line[0] != '#') {
      size_t q = line.find('=');
      if (q != std::string_view::npos && line.substr(0, q) == key) { val = line.substr(q + 1); return true; }
    }
    pos = e + 1;
  }
  return false;
}
template <class T> inline T parse_num(std::string_view v, std::string_view what) {
  T x{};
  auto r = std::from_chars(v.data(), v.data() + v.size(), x);
  if (r.ec != std::errc() || r.ptr != v.data() + v.size()) meta_fail("bad number for " + std::string(what) + ": " + std::string(v));
  return x;
}

struct FCol {
  std::string name;
  std::string_view sec;
  adb::Enc enc = adb::Enc::FOR;
  int width = 0;
  uint64_t nrows = 0, ncodes = 0, zone_rows = 0, nzones = 0;
  int64_t base = 0;
  const void* codes_ = nullptr;
  const int64_t* idict_ = nullptr;
  const uint64_t* zones_ = nullptr;
  adb::StrDict sd;

  bool has(std::string_view k) const { std::string_view v; return find_key(sec, k, v); }
  std::string_view fact(std::string_view k) const {
    std::string_view v;
    if (!find_key(sec, k, v)) meta_fail("column " + name + ": unknown fact '" + std::string(k) + "'");
    return v;
  }
  int64_t fact_i64(std::string_view k) const { return parse_num<int64_t>(fact(k), k); }
  uint64_t fact_u64(std::string_view k) const { return parse_num<uint64_t>(fact(k), k); }
  bool sorted() const { return fact_i64("sorted") != 0; }

  const void* codes() const { return codes_; }
  template <class F> decltype(auto) visit_codes(F&& f) const {
    switch (width) {
      case 0: case 1: return f((const uint8_t*)codes_);
      case 2: return f((const uint16_t*)codes_);
      case 4: return f((const uint32_t*)codes_);
      default: return f((const uint64_t*)codes_);
    }
  }
  uint64_t zone_min(uint64_t z) const { return zones_[2 * z]; }
  uint64_t zone_max(uint64_t z) const { return zones_[2 * z + 1]; }

  int64_t value_of(uint64_t c) const {
    if (enc == adb::Enc::DICT) return idict_[c];
    return (int64_t)((uint64_t)base + c);
  }
  uint64_t lower_code(int64_t v) const {
    if (enc == adb::Enc::DICT) return (uint64_t)(std::lower_bound(idict_, idict_ + ncodes, v) - idict_);
    if (enc != adb::Enc::FOR) meta_fail("lower_code(int) on VARCHAR column " + name);
    if (ncodes == 0 || v <= base) return 0;
    uint64_t d = (uint64_t)v - (uint64_t)base;
    return d >= ncodes ? ncodes : d;
  }
  uint64_t upper_code(int64_t v) const {
    if (enc == adb::Enc::DICT) return (uint64_t)(std::upper_bound(idict_, idict_ + ncodes, v) - idict_);
    if (enc != adb::Enc::FOR) meta_fail("upper_code(int) on VARCHAR column " + name);
    if (ncodes == 0 || v < base) return 0;
    uint64_t d = (uint64_t)v - (uint64_t)base;
    return d >= ncodes - 1 ? ncodes : d + 1;
  }
  int64_t find_code(int64_t v) const {
    uint64_t c = lower_code(v);
    if (c < ncodes && value_of(c) == v) return (int64_t)c;
    return -1;
  }
  const adb::StrDict& str_dict() const {
    if (enc != adb::Enc::SDICT) meta_fail("str_dict on non-VARCHAR column " + name);
    return sd;
  }
};

// Positions of every line that starts with '[' (section headers), found with one SIMD pass.
inline void header_positions(std::string_view all, std::vector<uint32_t>& out) {
  const char* b = all.data(); size_t n = all.size(), i = 0;
  if (n && b[0] == '[') out.push_back(0);
#ifdef __AVX512BW__
  const __m512i br = _mm512_set1_epi8('['), nl = _mm512_set1_epi8('\n');
  for (i = 1; i + 64 <= n; i += 64) {
    uint64_t m = _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)(b + i)), br);
    if (!m) continue;
    m &= _mm512_cmpeq_epi8_mask(_mm512_loadu_si512((const void*)(b + i - 1)), nl);
    while (m) { out.push_back((uint32_t)(i + __builtin_ctzll(m))); m &= m - 1; }
  }
  if (i == 0) i = 1;
#else
  i = 1;
#endif
  for (; i < n; i++) if (b[i] == '[' && b[i - 1] == '\n') out.push_back((uint32_t)i);
}

struct FStore {
  std::string_view meta, tsec;
  std::vector<std::pair<std::string_view, size_t>> cols;  // column name -> body start
  const uint8_t* data = nullptr;
  uint64_t nrows_ = 0, zone_rows = 0;

  static const uint8_t* map_ro(const std::string& path, size_t& n, bool shared) {
    int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) meta_fail("cannot open " + path + ": " + strerror(errno));
    struct stat st;
    if (fstat(fd, &st) != 0) meta_fail("fstat failed: " + path);
    n = (size_t)st.st_size;
    void* a = nullptr;
    if (n) {
      a = mmap(nullptr, n, PROT_READ, shared ? MAP_SHARED : MAP_PRIVATE, fd, 0);
      if (a == MAP_FAILED) meta_fail("mmap failed: " + path);
    }
    ::close(fd);
    return (const uint8_t*)a;
  }
  static FStore open(const std::string& dir) {
    FStore s;
    size_t n = 0;
    const uint8_t* m = map_ro(dir + "/hits.meta", n, false);
    s.meta = std::string_view((const char*)m, n);
    size_t p = s.meta.find("[table]\n");
    if (p == std::string_view::npos) meta_fail("hits.meta: no [table] section");
    s.tsec = section_at(s.meta, p + 8);
    if (s.fact("format") != "agentdb-hits-1") meta_fail("unsupported store format " + std::string(s.fact("format")));
    s.nrows_ = parse_num<uint64_t>(s.fact("nrows"), "nrows");
    std::vector<uint32_t> hp;
    hp.reserve(256);
    header_positions(s.meta, hp);
    for (uint32_t h : hp) {  // "[column <Name>]\n" (store.h requires the newline before '[' and after ']')
      std::string_view rest = s.meta.substr(h);
      size_t e = rest.find('\n');
      if (h == 0 || e == std::string_view::npos || e < 10 || rest.substr(0, 8) != "[column " || rest[e - 1] != ']') continue;
      s.cols.emplace_back(rest.substr(8, e - 9), h + e + 1);
    }
    s.zone_rows = parse_num<uint64_t>(s.fact("zone_rows"), "zone_rows");
    size_t dn = 0;
    s.data = map_ro(dir + "/" + std::string(s.fact("data_file")), dn, true);
    return s;
  }
  uint64_t nrows() const { return nrows_; }
  bool has_fact(std::string_view k) const { std::string_view v; return find_key(tsec, k, v); }
  std::string_view fact(std::string_view k) const {
    std::string_view v;
    if (!find_key(tsec, k, v)) meta_fail("table: unknown fact '" + std::string(k) + "'");
    return v;
  }
  FCol column(std::string_view name, bool build_huffman = false) const {
    size_t body = std::string_view::npos;
    for (auto& pr : cols) if (pr.first == name) { body = pr.second; break; }  // first occurrence, as find() in store.h
    if (body == std::string_view::npos) meta_fail("unknown column '" + std::string(name) + "'");
    FCol c;
    c.name = std::string(name);
    c.sec = section_at(meta, body);
    std::string_view e = c.fact("enc");
    c.enc = e == "for" ? adb::Enc::FOR : e == "dict" ? adb::Enc::DICT : adb::Enc::SDICT;
    c.width = (int)c.fact_i64("width");
    if (c.width != 0 && c.width != 1 && c.width != 2 && c.width != 4 && c.width != 8) meta_fail("bad width for " + c.name);
    c.nrows = nrows_;
    c.ncodes = c.fact_u64("ncodes");
    c.zone_rows = zone_rows;
    c.nzones = zone_rows ? (nrows_ + zone_rows - 1) / zone_rows : 0;
    if (c.enc == adb::Enc::FOR) c.base = c.fact_i64("base");
    if (c.width > 0) c.codes_ = data + c.fact_i64("codes_off");
    else {  // constant column: all-zero codes, readable as uint8_t with 64 bytes of slack (as in store.h)
      void* a = mmap(nullptr, nrows_ + 64, PROT_READ, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
      if (a == MAP_FAILED) meta_fail("anonymous mmap failed");
      c.codes_ = a;
    }
    if (c.enc == adb::Enc::DICT) c.idict_ = (const int64_t*)(data + c.fact_i64("dict_off"));
    if (c.enc == adb::Enc::SDICT) {
      c.sd.n = c.ncodes;
      c.sd.block = (uint32_t)c.fact_i64("sdict_block");
      if (c.sd.block == 0 || c.sd.block > 256) meta_fail("sdict_block must be 1..256");
      c.sd.boff = (const uint64_t*)(data + c.fact_i64("sdict_boff_off"));
      c.sd.data = data + c.fact_i64("sdict_data_off");
      c.sd.huff_len = data + c.fact_i64("sdict_huff_off");
      if (build_huffman) c.sd.build_table();
    }
    if (c.nzones) c.zones_ = (const uint64_t*)(data + c.fact_i64("zones_off"));
    return c;
  }
};

}  // namespace h4
