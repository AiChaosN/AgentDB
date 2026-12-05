// store.h -- header-only, dependency-free (C++17 std lib + POSIX) reader for an AgentDB pump store.
// See CATALOG.md for the full description of the layout, encodings and recorded facts.
//
//   agentdb::Store st = agentdb::Store::open("/path/to/store");
//   const agentdb::Table&  R = st.table("reading");
//   const agentdb::Column& flow = R.col("r_flow");
//   flow.visit([&](auto p) { for (size_t i = 0; i < R.rows; i++) sum += flow.base + (int64_t)p[i]; });
//
#pragma once
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace agentdb {

// ------------------------------------------------------------------------------------------------
// Logical kinds and physical encodings
// ------------------------------------------------------------------------------------------------
enum class Kind : uint8_t {
    Int,      // BIGINT / INTEGER / SMALLINT. logical value = int64
    Decimal,  // DECIMAL(p,2). logical value = int64 = value * 100 (exact "cents")
    Date,     // DATE. logical value = int64 days since 1970-01-01 (proleptic Gregorian; may be negative)
    String,   // VARCHAR(n): bytes, never empty, no '|' or '\n'
    Char1     // CHAR(1): exactly one byte
};
enum class Enc : uint8_t {
    Seq,    // no data file: value(row i) = base + i  (column is dense & strictly increasing)
    For,    // frame of reference: value(row i) = base + (int64)data[i], data is uint{8,16,32,64}_t (width bytes)
    Dict,   // data[i] = code (uint8 or uint16), string = dict_entry(code); dictionary sorted by memcmp order
    Plain,  // string i = bytes[off[i] .. off[i+1]), off is uint32 or uint64 (off_width bytes), rows+1 entries
    Char1   // data[i] = the byte itself (const char*)
};

inline const char* kind_name(Kind k) {
    switch (k) { case Kind::Int: return "int"; case Kind::Decimal: return "decimal"; case Kind::Date: return "date";
                 case Kind::String: return "string"; default: return "char1"; }
}
inline const char* enc_name(Enc e) {
    switch (e) { case Enc::Seq: return "seq"; case Enc::For: return "for"; case Enc::Dict: return "dict";
                 case Enc::Plain: return "plain"; default: return "char1"; }
}

// Accessor used by Column::visit for Enc::Seq: acc[i] == i, so base + acc[i] is the value, like for For.
struct SeqAcc {
    using value_type = uint64_t;
    uint64_t operator[](size_t i) const { return (uint64_t)i; }
};

// ------------------------------------------------------------------------------------------------
// Date / decimal helpers (exact integer arithmetic, H. Hinnant's algorithms)
// ------------------------------------------------------------------------------------------------
constexpr int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}
struct Ymd { int32_t y; uint32_t m, d; };
constexpr Ymd civil_from_days(int64_t z) {
    z += 719468;
    const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = (unsigned)(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const int64_t y = (int64_t)yoe + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp + (mp < 10 ? 3 : -9);
    return Ymd{(int32_t)(y + (m <= 2)), m, d};
}
// "YYYY-MM-DD" -> days since 1970-01-01
constexpr int64_t date(const char* s) {
    return days_from_civil((s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0'),
                           (unsigned)((s[5] - '0') * 10 + (s[6] - '0')), (unsigned)((s[8] - '0') * 10 + (s[9] - '0')));
}
constexpr int32_t year_of(int64_t days) { return civil_from_days(days).y; }
// writes exactly 10 bytes "YYYY-MM-DD" (years 0..9999)
inline char* format_date(int64_t days, char* o) {
    Ymd c = civil_from_days(days);
    unsigned y = (unsigned)c.y;
    o[0] = char('0' + y / 1000); o[1] = char('0' + y / 100 % 10); o[2] = char('0' + y / 10 % 10); o[3] = char('0' + y % 10);
    o[4] = '-'; o[5] = char('0' + c.m / 10); o[6] = char('0' + c.m % 10);
    o[7] = '-'; o[8] = char('0' + c.d / 10); o[9] = char('0' + c.d % 10);
    return o + 10;
}
// writes a signed integer, returns end pointer
inline char* format_int(int64_t v, char* o) {
    uint64_t u = v < 0 ? (uint64_t)0 - (uint64_t)v : (uint64_t)v;
    if (v < 0) *o++ = '-';
    char tmp[24]; int n = 0;
    do { tmp[n++] = char('0' + u % 10); u /= 10; } while (u);
    while (n) *o++ = tmp[--n];
    return o;
}
// cents -> "[-]I.FF"
inline char* format_decimal(int64_t cents, char* o) {
    uint64_t u = cents < 0 ? (uint64_t)0 - (uint64_t)cents : (uint64_t)cents;
    if (cents < 0) *o++ = '-';
    o = format_int((int64_t)(u / 100), o);
    unsigned f = (unsigned)(u % 100);
    o[0] = '.'; o[1] = char('0' + f / 10); o[2] = char('0' + f % 10);
    return o + 3;
}

// ------------------------------------------------------------------------------------------------
// Column
// ------------------------------------------------------------------------------------------------
struct Column {
    std::string table, name, type;   // type = SQL type from the schema, e.g. "DECIMAL(10,2)"
    Kind kind = Kind::Int;
    Enc enc = Enc::For;
    uint64_t rows = 0;
    int width = 0;                    // bytes per stored element in data (0 for Seq; 1/2 dict codes; 1 char1)

    // ---- numeric facts (Int/Decimal/Date; for Char1 min/max are byte values 0..255) ----
    int64_t base = 0;                 // For/Seq: value = base + stored
    int64_t min = 0, max = 0;         // exact min/max logical value over the whole column (0,0 if rows==0)
    int64_t ndv = -1;                 // exact number of distinct values, -1 = not computed
    bool sorted = false;              // non-decreasing in row order (verified)
    bool strict = false;              // strictly increasing in row order (verified)
    bool unique = false;              // all values distinct (verified: strict, or ndv == rows)
    bool dense = false;               // enc==Seq: value == min + row  (implies unique, sorted, ndv==rows)

    // ---- string facts (String/Char1) ----
    uint32_t min_len = 0, max_len = 0; // byte lengths
    bool ascii = false;                // every byte < 0x80

    // ---- physical ----
    const void* data = nullptr;        // For: uintW_t[rows]; Dict: uint8/16 codes; Char1: char[rows]
    const int64_t* zmap = nullptr;     // numeric kinds: 2*nblocks int64 {min,max} of logical values per block
    uint64_t nblocks = 0, block_rows = 0;
    int off_width = 0;                 // Plain: 4 or 8
    const void* off = nullptr;         // Plain: rows+1 offsets into bytes
    const char* bytes = nullptr;       // Plain: concatenated string bytes
    uint32_t dict_size = 0;            // Dict: number of entries (== ndv)
    const uint32_t* dict_off = nullptr;// Dict: dict_size+1 offsets into dict_bytes
    const char* dict_bytes = nullptr;
    const uint64_t* counts = nullptr;  // Dict: dict_size occurrence counts per code; Char1: 256 counts per byte value

    // ---- spelling exceptions (numeric kinds; normally empty) ----
    // Rows whose raw text was not the canonical spelling of its value (e.g. "-0.00", "007"). The stored VALUE is
    // still exact and is what queries must use; this list only lets dump reproduce the original bytes.
    // Sorted by row.
    std::vector<std::pair<uint64_t, std::string>> exceptions;

    bool is_numeric() const { return kind == Kind::Int || kind == Kind::Decimal || kind == Kind::Date; }

    // Zone map of block b: logical min/max of rows [b*block_rows, min(rows,(b+1)*block_rows))
    int64_t zmin(uint64_t b) const { return zmap[2 * b]; }
    int64_t zmax(uint64_t b) const { return zmap[2 * b + 1]; }

    // Calls f(acc) with acc = SeqAcc, const uint8_t*, const uint16_t*, const uint32_t* or const uint64_t*.
    // Logical value of row i = base + (int64_t)acc[i].  Instantiate your hot loop once per width this way.
    template <class F> decltype(auto) visit(F&& f) const {
        switch (enc) {
            case Enc::Seq: return f(SeqAcc{});
            case Enc::For:
                switch (width) {
                    case 1: return f((const uint8_t*)data);
                    case 2: return f((const uint16_t*)data);
                    case 4: return f((const uint32_t*)data);
                    default: return f((const uint64_t*)data);
                }
            default: throw std::runtime_error("visit(): column " + name + " is not numeric");
        }
    }
    // Dict: f(const uint8_t*) or f(const uint16_t*) codes.  Char1: f(const uint8_t*) raw bytes.
    template <class F> decltype(auto) visit_codes(F&& f) const {
        if (enc == Enc::Char1) return f((const uint8_t*)data);
        if (enc != Enc::Dict) throw std::runtime_error("visit_codes(): column " + name + " is not dict/char1");
        if (width == 1) return f((const uint8_t*)data);
        return f((const uint16_t*)data);
    }
    // Plain: f(const uint32_t* off) or f(const uint64_t* off); string i = bytes[off[i]..off[i+1])
    template <class F> decltype(auto) visit_offsets(F&& f) const {
        if (enc != Enc::Plain) throw std::runtime_error("visit_offsets(): column " + name + " is not plain");
        if (off_width == 4) return f((const uint32_t*)off);
        return f((const uint64_t*)off);
    }

    // Slow-path random access (a switch per call). Fine for small tables / final results.
    int64_t get(size_t i) const {
        switch (enc) {
            case Enc::Seq: return base + (int64_t)i;
            case Enc::For:
                switch (width) {
                    case 1: return base + (int64_t)((const uint8_t*)data)[i];
                    case 2: return base + (int64_t)((const uint16_t*)data)[i];
                    case 4: return base + (int64_t)((const uint32_t*)data)[i];
                    default: return base + (int64_t)((const uint64_t*)data)[i];
                }
            case Enc::Char1: return (int64_t)((const uint8_t*)data)[i];
            default: return (int64_t)code(i);
        }
    }
    uint32_t code(size_t i) const {
        if (enc == Enc::Char1) return ((const uint8_t*)data)[i];
        return width == 1 ? ((const uint8_t*)data)[i] : ((const uint16_t*)data)[i];
    }
    std::string_view dict_entry(uint32_t c) const {
        return std::string_view(dict_bytes + dict_off[c], dict_off[c + 1] - dict_off[c]);
    }
    std::string_view str(size_t i) const {
        switch (enc) {
            case Enc::Dict: return dict_entry(code(i));
            case Enc::Plain:
                if (off_width == 4) {
                    const uint32_t* o = (const uint32_t*)off;
                    return std::string_view(bytes + o[i], o[i + 1] - o[i]);
                } else {
                    const uint64_t* o = (const uint64_t*)off;
                    return std::string_view(bytes + o[i], o[i + 1] - o[i]);
                }
            case Enc::Char1: return std::string_view((const char*)data + i, 1);
            default: throw std::runtime_error("str(): column " + name + " is not a string");
        }
    }
    // Dict: code of string s, or -1 if s does not occur in the column (binary search; dict is sorted).
    int64_t find_code(std::string_view s) const {
        uint32_t lo = 0, hi = dict_size;
        while (lo < hi) {
            uint32_t mid = (lo + hi) / 2;
            if (dict_entry(mid) < s) lo = mid + 1; else hi = mid;
        }
        return (lo < dict_size && dict_entry(lo) == s) ? (int64_t)lo : -1;
    }
    // Dict: first code whose entry is >= s (== dict_size if none). Codes preserve memcmp order, so
    // "col < s" <=> code < lower_code(s), "col <= s" <=> code < upper_code(s).
    uint32_t lower_code(std::string_view s) const {
        uint32_t lo = 0, hi = dict_size;
        while (lo < hi) { uint32_t mid = (lo + hi) / 2; if (dict_entry(mid) < s) lo = mid + 1; else hi = mid; }
        return lo;
    }
    uint32_t upper_code(std::string_view s) const {
        uint32_t lo = 0, hi = dict_size;
        while (lo < hi) { uint32_t mid = (lo + hi) / 2; if (dict_entry(mid) <= s) lo = mid + 1; else hi = mid; }
        return lo;
    }
    // Decode logical values of rows [b, e) into out (numeric kinds).
    void decode(size_t b, size_t e, int64_t* out) const {
        visit([&](auto p) { for (size_t i = b; i < e; i++) *out++ = base + (int64_t)p[i]; });
    }
    // For a column with sorted==true: first row whose value >= v (rows if none).  O(log rows).
    uint64_t lower_bound_row(int64_t v) const {
        if (!sorted) throw std::runtime_error("lower_bound_row(): column " + name + " is not sorted");
        if (rows == 0 || v <= min) return 0;
        if (v > max) return rows;
        return visit([&](auto p) -> uint64_t {
            uint64_t target = (uint64_t)(v - base);
            uint64_t lo = 0, hi = rows;
            while (lo < hi) { uint64_t mid = (lo + hi) / 2; if ((uint64_t)p[mid] < target) lo = mid + 1; else hi = mid; }
            return lo;
        });
    }
    // For a sorted column: first row whose value > v.
    uint64_t upper_bound_row(int64_t v) const {
        if (v == INT64_MAX) return rows;
        return lower_bound_row(v + 1);
    }
};

// ------------------------------------------------------------------------------------------------
// Table / Store
// ------------------------------------------------------------------------------------------------
struct Table {
    std::string name;
    uint64_t rows = 0;
    uint64_t block_rows = 65536;          // zone-map block size (rows); blocks are [b*block_rows, ...)
    uint64_t nblocks = 0;                 // ceil(rows / block_rows)
    std::vector<std::string> sort_key;    // rows are sorted (lexicographically, ascending) by these columns
    std::vector<Column> cols;             // schema order
    const Column& col(std::string_view n) const {
        for (auto& c : cols) if (c.name == n) return c;
        throw std::runtime_error("no column " + std::string(n) + " in table " + name);
    }
    bool has_col(std::string_view n) const {
        for (auto& c : cols) if (c.name == n) return true;
        return false;
    }
    uint64_t block_begin(uint64_t b) const { return b * block_rows; }
    uint64_t block_end(uint64_t b) const { return std::min(rows, (b + 1) * block_rows); }
};

class Store {
  public:
    std::string dir;
    std::vector<Table> tables;   // site, pump, reading, service

    // only_cols: if non-null, a NULL-terminated list of "table.col" names; other columns get no file mappings.
    static Store open(const std::string& dir, bool populate = false, const char* const* only_cols = nullptr) {
        Store s;
        s.only_ = only_cols;
        s.dir = dir;
        s.populate_ = populate;
        s.load_meta();
        return s;
    }
    const Table& table(std::string_view n) const {
        for (auto& t : tables) if (t.name == n) return t;
        throw std::runtime_error("no table " + std::string(n));
    }
    // Pre-fault the pages of a column's files from `nthreads` threads (optional; first touch otherwise faults lazily).
    static void prefault(const void* p, size_t bytes, int nthreads = 8) {
        if (!p || !bytes) return;
        const volatile char* c = (const volatile char*)p;
        auto work = [&](int t) {
            size_t lo = bytes * t / nthreads, hi = bytes * (t + 1) / nthreads;
            for (size_t i = lo; i < hi; i += 4096) (void)c[i];
        };
        std::vector<std::thread> th;
        for (int t = 1; t < nthreads; t++) th.emplace_back(work, t);
        work(0);
        for (auto& x : th) x.join();
    }

    Store() = default;
    Store(Store&&) = default;
    Store& operator=(Store&&) = default;

  private:
    struct Map {
        void* p = nullptr; size_t n = 0;
        Map() = default;
        Map(void* p_, size_t n_) : p(p_), n(n_) {}
        Map(const Map&) = delete;
        ~Map() { if (p) munmap(p, n); }
    };
    std::vector<std::unique_ptr<Map>> maps_;
    bool populate_ = false;
    const char* const* only_ = nullptr;
    bool wanted(const std::string& t, const std::string& c) const {
        if (!only_) return true;
        for (const char* const* w = only_; *w; w++) {
            const char* x = *w; size_t n = t.size();
            if (strncmp(x, t.c_str(), n) == 0 && x[n] == '.' && c == (x + n + 1)) return true;
        }
        return false;
    }

    const void* map_file(const std::string& path, size_t* size_out = nullptr, bool required = true) {
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            if (!required) return nullptr;
            throw std::runtime_error("cannot open " + path);
        }
        struct stat st;
        fstat(fd, &st);
        size_t n = (size_t)st.st_size;
        if (size_out) *size_out = n;
        if (n == 0) { ::close(fd); return nullptr; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED | (populate_ ? MAP_POPULATE : 0), fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) throw std::runtime_error("mmap failed: " + path);
        maps_.push_back(std::make_unique<Map>(p, n));
        return p;
    }

    static std::unordered_map<std::string, std::string> kv(std::istringstream& is) {
        std::unordered_map<std::string, std::string> m;
        std::string tok;
        while (is >> tok) {
            size_t e = tok.find('=');
            if (e != std::string::npos) m[tok.substr(0, e)] = tok.substr(e + 1);
        }
        return m;
    }
    static int64_t I(const std::unordered_map<std::string, std::string>& m, const char* k, int64_t def = 0) {
        auto it = m.find(k);
        return it == m.end() ? def : std::stoll(it->second);
    }

    void load_meta() {
        std::ifstream f(dir + "/meta.txt");
        if (!f) throw std::runtime_error("cannot open " + dir + "/meta.txt");
        std::string line;
        while (std::getline(f, line)) {
            if (line.empty() || line[0] == '#') continue;
            std::istringstream is(line);
            std::string what;
            is >> what;
            if (what == "table") {
                auto m = kv(is);
                Table t;
                t.name = m["name"];
                t.rows = (uint64_t)I(m, "rows");
                t.block_rows = (uint64_t)I(m, "block_rows", 65536);
                t.nblocks = (uint64_t)I(m, "nblocks");
                std::string sk = m["sort_key"], cur;
                for (char ch : sk) { if (ch == ',') { t.sort_key.push_back(cur); cur.clear(); } else cur += ch; }
                if (!cur.empty()) t.sort_key.push_back(cur);
                tables.push_back(std::move(t));
            } else if (what == "col") {
                auto m = kv(is);
                Table& t = tables.back();
                Column c;
                c.table = t.name; c.name = m["name"]; c.type = m["type"];
                c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
                std::string k = m["kind"], e = m["enc"];
                c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                       : k == "string" ? Kind::String : Kind::Char1;
                c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                      : e == "plain" ? Enc::Plain : Enc::Char1;
                c.width = (int)I(m, "width");
                c.base = I(m, "base"); c.min = I(m, "min"); c.max = I(m, "max"); c.ndv = I(m, "ndv", -1);
                c.sorted = I(m, "sorted"); c.strict = I(m, "strict"); c.unique = I(m, "unique"); c.dense = I(m, "dense");
                c.min_len = (uint32_t)I(m, "min_len"); c.max_len = (uint32_t)I(m, "max_len"); c.ascii = I(m, "ascii");
                c.off_width = (int)I(m, "off_width"); c.dict_size = (uint32_t)I(m, "dict_size");
                std::string pre = dir + "/" + t.name + "/" + c.name;
                if (!wanted(t.name, c.name)) { t.cols.push_back(std::move(c)); continue; }
                if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) c.data = map_file(pre + ".data");
                if (c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap");
                if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
                if (c.enc == Enc::Dict) {
                    c.dict_off = (const uint32_t*)map_file(pre + ".dictoff");
                    c.dict_bytes = (const char*)map_file(pre + ".dictstr");
                }
                if (c.enc == Enc::Dict || c.enc == Enc::Char1) c.counts = (const uint64_t*)map_file(pre + ".cnt");
                if (!only_ && I(m, "exc") > 0) {
                    std::ifstream ef(pre + ".exc");
                    std::string el;
                    while (std::getline(ef, el)) {
                        size_t sp = el.find(' ');
                        c.exceptions.emplace_back(std::stoull(el.substr(0, sp)), el.substr(sp + 1));
                    }
                }
                t.cols.push_back(std::move(c));
            }
        }
    }
};

// ------------------------------------------------------------------------------------------------
// Tiny parallel helpers (optional)
// ------------------------------------------------------------------------------------------------
// Runs f(item, thread_id) for item in [0, n) on nthreads threads with dynamic (atomic counter) scheduling.
template <class F> void parallel_for(size_t n, int nthreads, F&& f) {
    if (n == 0) return;
    std::atomic<size_t> next{0};
    auto work = [&](int tid) { size_t i; while ((i = next.fetch_add(1, std::memory_order_relaxed)) < n) f(i, tid); };
    int T = (int)std::min<size_t>((size_t)std::max(1, nthreads), n);
    std::vector<std::thread> th;
    for (int t = 1; t < T; t++) th.emplace_back(work, t);
    work(0);
    for (auto& x : th) x.join();
}
// Runs f(block_index, begin_row, end_row, thread_id) over the table's zone-map blocks.
template <class F> void parallel_blocks(const Table& t, int nthreads, F&& f) {
    parallel_for(t.nblocks, nthreads, [&](size_t b, int tid) { f(b, t.block_begin(b), t.block_end(b), tid); });
}

}  // namespace agentdb
