// q18store.h -- store.h (the published AgentDB reader, see CATALOG.md) extended with LAZY MAPPING:
// the catalog is parsed exactly as in store.h, but a column's files are only opened/mmapped when
// Column::map() is called (or on the first data<T>()/get()/str()/decode() call; call map() on the main
// thread before sharing a column between threads).  A query that touches 8 of the ~75 columns then pays for
// 8 mmaps instead of ~150.  Zone-map files are mapped by map_zone() only.  Mappings live until process exit.
// Further extensions:
//   * point reads without mapping: Column::pget(i) / pread_raw() / pstr(i) use pread() on the value file, so a
//     handful of scattered lookups (e.g. the <=100 output rows of a top-k query) cost one small syscall each
//     instead of a page fault that maps 16 pages which then have to be torn down again at exit;
//   * Store(dir, populate, lazy, want_tables, want_cols): catalog lines of other tables / other `col` lines are
//     skipped while parsing (rowid/aux/fact lines of wanted tables are always kept); the manifest is read with
//     one read() and tokenised in place (no per-token strings; Column::props is not filled in this mode, use
//     the typed members incl. the new has_min/has_max).  Construction drops from 0.15-0.3 ms to ~0.03 ms.
// Everything else (names, members, semantics) is unchanged from store.h.
//
// store.h -- header-only C++17 reader for an AgentDB columnar store (see CATALOG.md).
// Dependencies: C++17 standard library + POSIX (open/mmap). No third-party code.
//
//   adb::Store st("/path/to/store");                 // parses catalog.txt, mmaps every file read-only
//   const adb::Table&  li  = st.table("lineitem");
//   const adb::Column& qty = li.col("l_quantity");    // DECIMAL -> int64 cents, stored at qty.width bytes
//   if (qty.width == 1) { const int8_t* q = qty.data<int8_t>(); ... } else { qty.decode(b, n, buf); ... }
//
// Every object is immutable after construction: share one Store between any number of threads.
#pragma once
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace adb {

// ------------------------------------------------------------------------------------------------
// Dates: stored as int32 days since 1970-01-01 (proleptic Gregorian). 1970-01-01 == 0.
// ------------------------------------------------------------------------------------------------
constexpr int32_t days_from_civil(int y, unsigned m, unsigned d) noexcept {
    y -= m <= 2;
    const int era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int)doe - 719468;
}
struct Ymd { int y; unsigned m, d; };
constexpr Ymd civil_from_days(int32_t z) noexcept {
    z += 719468;
    const int era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = (unsigned)(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const int y = (int)yoe + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp + (mp < 10 ? 3 : -9);
    return Ymd{y + (m <= 2), m, d};
}
// date("1995-03-15") -> days. Usable in constant expressions.
constexpr int32_t date(const char* s) noexcept {
    return days_from_civil((s[0] - '0') * 1000 + (s[1] - '0') * 100 + (s[2] - '0') * 10 + (s[3] - '0'),
                           (unsigned)((s[5] - '0') * 10 + (s[6] - '0')), (unsigned)((s[8] - '0') * 10 + (s[9] - '0')));
}
constexpr int year_of(int32_t days) noexcept { return civil_from_days(days).y; }
// Writes exactly 10 bytes "YYYY-MM-DD" (no terminator).
inline void format_date(int32_t days, char* o) noexcept {
    Ymd c = civil_from_days(days);
    int y = c.y;
    o[0] = char('0' + y / 1000 % 10); o[1] = char('0' + y / 100 % 10); o[2] = char('0' + y / 10 % 10); o[3] = char('0' + y % 10);
    o[4] = '-'; o[5] = char('0' + c.m / 10); o[6] = char('0' + c.m % 10);
    o[7] = '-'; o[8] = char('0' + c.d / 10); o[9] = char('0' + c.d % 10);
}

// DECIMAL(15,2) values are stored as exact integers in hundredths ("cents"): 17.00 -> 1700, -0.04 -> -4.
constexpr int64_t SCALE = 100;

// Ask the kernel to map [p, p+bytes) now (page-table population from the page cache). Optional: call it
// from each worker thread on the range it will scan to spread the minor faults over the threads.
inline void prefault(const void* p, size_t bytes) noexcept {
    if (!p || !bytes) return;
    uintptr_t a = (uintptr_t)p & ~(uintptr_t)4095, e = (uintptr_t)p + bytes;
#ifndef MADV_POPULATE_READ
#define MADV_POPULATE_READ 22
#endif
    if (madvise((void*)a, e - a, MADV_POPULATE_READ) != 0) madvise((void*)a, e - a, MADV_WILLNEED);
}

enum class Enc : uint8_t { Int, Char1, Dict, Str, FixStr };
// Logical type of the values. RowId = int32 row number in another table; Offsets = CSR offsets array.
enum class Sql : uint8_t { Integer, Bigint, Decimal, Date, Char, Varchar, RowId, Offsets };

struct Mapping {
    void* p = nullptr; size_t n = 0;
    ~Mapping() { if (p && n) munmap(p, n); }
};

struct Column {
    std::string table, name;
    std::string kind;        // "col" (SQL column), "rowid" (resolved foreign key), "aux" (CSR offsets etc.)
    Sql sql = Sql::Integer;
    Enc enc = Enc::Int;
    int width = 0;           // Int: bytes per value (1,2,4,8, signed). Dict: bytes per code (1,2, unsigned).
                             // Str: bytes per offset (4 or 8, unsigned). FixStr: the fixed string length. Char1: 1.
    int64_t n = 0;           // number of values (== table rows, except aux arrays)
    int64_t min = 0, max = 0;// Int: value range; Char1: byte range; Dict: code range; Str/FixStr: unused
    int64_t ndv = -1;        // exact number of distinct values, -1 = not recorded
    int decl_len = 0;        // declared n of CHAR(n)/VARCHAR(n)
    int min_len = 0, max_len = 0;   // string byte-length range (all string encodings)
    bool sorted = false;     // values non-decreasing in row order (Int/Char1/Dict codes)
    bool strict = false;     // values strictly increasing in row order (=> unique)
    bool canonical = true;   // every raw spelling is the canonical one (only matters for dump)
    bool has_min = false, has_max = false;   // (extension) the catalog line carries min= / max=
    std::string ref;         // rowid: referenced table; aux: indexed table -> target table
    std::map<std::string, std::string> props;   // every key=value of the catalog line (left EMPTY when the Store
                                                // was opened with want_tables/want_cols: use the typed members)

    mutable const void* values = nullptr;     // Int: int{8,16,32,64}_t[n]; Char1: char[n]; Dict: uint{8,16}_t codes[n];
                                      // Str: bytes; FixStr: char[n*width]
    mutable const void* offsets = nullptr;    // Str: uint{32,64}_t[n+1]; string i = bytes[off[i], off[i+1])
    mutable uint32_t dict_n = 0;              // Dict: number of dictionary entries
    mutable const uint32_t* dict_off = nullptr; mutable const char* dict_bytes = nullptr;  // entry c = bytes[off[c], off[c+1])
    mutable const int64_t* zone = nullptr;    // zone map (after map_zone()): zone[2b] = min, zone[2b+1] = max of block b (rows [b*B,(b+1)*B))
    int64_t nblocks = 0, block_rows = 0;
    std::string path_base;            // <store>/<table>/<column> (files: .v .o .d .z)
    bool has_zone = false;            // a .z file exists (catalog zone=1)

    // --- lazy mapping + point reads (extensions) ---
    mutable int fd_v = -1, fd_o = -1, fd_d = -1;
    static int open_file(const std::string& path) {
        int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) { std::fprintf(stderr, "adb: cannot open %s\n", path.c_str()); std::abort(); }
        return fd;
    }
    static const void* map_fd(int fd, const std::string& path, size_t expect, bool populate = false) {
        struct stat st;
        if (fstat(fd, &st) != 0) { std::fprintf(stderr, "adb: cannot stat %s\n", path.c_str()); std::abort(); }
        size_t n = (size_t)st.st_size;
        if (expect != (size_t)-1 && n != expect) { std::fprintf(stderr, "adb: %s has size %zu, expected %zu\n", path.c_str(), n, expect); std::abort(); }
        if (n == 0) { static const uint64_t zero[2] = {0, 0}; return zero; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED | (populate ? MAP_POPULATE : 0), fd, 0);
        if (p == MAP_FAILED) { std::fprintf(stderr, "adb: mmap %s failed\n", path.c_str()); std::abort(); }
        return p;
    }
    static const void* map_file(const std::string& path, size_t expect, bool populate = false) {
        int fd = open_file(path); const void* p = map_fd(fd, path, expect, populate); ::close(fd); return p;
    }
    // File descriptors (opened once, kept until exit; not thread-safe: call before sharing between threads).
    int vfd() const { if (fd_v < 0) fd_v = open_file(path_base + ".v"); return fd_v; }
    int ofd() const { if (fd_o < 0) fd_o = open_file(path_base + ".o"); return fd_o; }
    int dfd() const { if (fd_d < 0) fd_d = open_file(path_base + ".d"); return fd_d; }
    // Map this column's value files (idempotent; not thread-safe: call before sharing between threads).
    void map(bool populate = false) const {
        if (values) return;
        switch (enc) {
            case Enc::Int: case Enc::Char1: values = map_fd(vfd(), path_base + ".v", (size_t)n * (size_t)width, populate); break;
            case Enc::Dict: {
                auto d = (const uint32_t*)map_fd(dfd(), path_base + ".d", (size_t)-1);
                dict_n = d[0]; dict_off = d + 1; dict_bytes = (const char*)(d + 2 + dict_n);
                values = map_fd(vfd(), path_base + ".v", (size_t)n * (size_t)width, populate);
                break;
            }
            case Enc::Str: offsets = map_fd(ofd(), path_base + ".o", (size_t)(n + 1) * (size_t)width, populate); values = map_fd(vfd(), path_base + ".v", (size_t)-1, populate); break;
            case Enc::FixStr: values = map_fd(vfd(), path_base + ".v", (size_t)n * (size_t)width, populate); break;
        }
    }
    // pread exactly `bytes` bytes at `pos` (aborts on error / short file). Thread-safe once the fd is open.
    void pread_full(int fd, void* buf, size_t bytes, uint64_t pos) const {
        char* b = (char*)buf;
        while (bytes) {
            ssize_t r = ::pread(fd, b, bytes, (off_t)pos);
            if (r <= 0) { if (r < 0 && errno == EINTR) continue; fail("pread(): short read"); }
            b += r; bytes -= (size_t)r; pos += (uint64_t)r;
        }
    }
    // Raw fixed-width values [begin, begin+count) of an Int/Char1/Dict/FixStr column -> buf (count*width bytes).
    void pread_raw(int64_t begin, int64_t count, void* buf) const {
        if (begin < 0 || count < 0 || begin + count > n) fail("pread_raw(): out of range");
        pread_full(fd_v, buf, (size_t)count * (size_t)width, (uint64_t)begin * (uint64_t)width);
    }
    // Same value as get(i), read with pread (call vfd() once on the main thread first).
    int64_t pget(int64_t i) const {
        if (i < 0 || i >= n) fail("pget(): row out of range");
        union { int8_t a; int16_t b; int32_t c; int64_t d; uint8_t ua; uint16_t ub; } u;
        pread_full(fd_v, &u, (size_t)width, (uint64_t)i * (uint64_t)width);
        switch (enc) {
            case Enc::Int:
                switch (width) { case 1: return u.a; case 2: return u.b; case 4: return u.c; default: return u.d; }
            case Enc::Char1: return u.ua;
            case Enc::Dict: return width == 1 ? u.ua : u.ub;
            default: fail("pget(): not an integer-like column"); return 0;
        }
    }
    // Same value as str(i), read with pread (call vfd() / ofd() / dfd() as needed on the main thread first;
    // this function opens missing descriptors itself, which is fine single-threaded).
    std::string pstr(int64_t i) const {
        if (i < 0 || i >= n) fail("pstr(): row out of range");
        std::string s;
        switch (enc) {
            case Enc::Char1: s.resize(1); pread_full(vfd(), &s[0], 1, (uint64_t)i); return s;
            case Enc::FixStr: s.resize((size_t)width); pread_full(vfd(), &s[0], (size_t)width, (uint64_t)i * (uint64_t)width); return s;
            case Enc::Str: {
                uint64_t a, b;
                if (width == 4) { uint32_t o[2]; pread_full(ofd(), o, 8, (uint64_t)i * 4); a = o[0]; b = o[1]; }
                else { uint64_t o[2]; pread_full(ofd(), o, 16, (uint64_t)i * 8); a = o[0]; b = o[1]; }
                if (b < a) fail("pstr(): offsets not monotone");
                s.resize((size_t)(b - a)); if (b > a) pread_full(vfd(), &s[0], (size_t)(b - a), a);
                return s;
            }
            case Enc::Dict: {
                vfd();
                uint32_t code = (uint32_t)pget(i), cnt, o[2];
                pread_full(dfd(), &cnt, 4, 0);
                if (code >= cnt) fail("pstr(): dictionary code out of range");
                pread_full(fd_d, o, 8, 4 + (uint64_t)code * 4);
                if (o[1] < o[0]) fail("pstr(): dictionary offsets not monotone");
                s.resize(o[1] - o[0]); if (o[1] > o[0]) pread_full(fd_d, &s[0], o[1] - o[0], 4 + ((uint64_t)cnt + 1) * 4 + o[0]);
                return s;
            }
            default: fail("pstr(): not a string column"); return s;
        }
    }
    void map_zone() const { if (!zone && has_zone) zone = (const int64_t*)map_file(path_base + ".z", (size_t)nblocks * 16); }

    // --- typed raw access (aborts if T does not match the stored width) ---
    template <class T> const T* data() const {
        if (sizeof(T) != (size_t)(enc == Enc::FixStr || enc == Enc::Str ? 1 : width)) fail("data<T>(): width mismatch");
        if (!values) map();
        return static_cast<const T*>(values);
    }
    // Generic single-value read (Int / Char1 / Dict code). Branchy: use data<T>() or decode() in hot loops.
    int64_t get(int64_t i) const {
        if (__builtin_expect(!values, 0)) map();
        switch (enc) {
            case Enc::Int:
                switch (width) {
                    case 1: return ((const int8_t*)values)[i];
                    case 2: return ((const int16_t*)values)[i];
                    case 4: return ((const int32_t*)values)[i];
                    default: return ((const int64_t*)values)[i];
                }
            case Enc::Char1: return ((const uint8_t*)values)[i];
            case Enc::Dict: return width == 1 ? ((const uint8_t*)values)[i] : ((const uint16_t*)values)[i];
            default: fail("get(): not an integer-like column"); return 0;
        }
    }
    // Widen values [begin, begin+count) into out (any arithmetic T wide enough for [min,max]).
    template <class T> void decode(int64_t begin, int64_t count, T* out) const {
        if (!values) map();
        if (enc == Enc::Int) {
            switch (width) {
                case 1: { auto s = (const int8_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i]; return; }
                case 2: { auto s = (const int16_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i]; return; }
                case 4: { auto s = (const int32_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i]; return; }
                default: { auto s = (const int64_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i]; return; }
            }
        } else if (enc == Enc::Char1 || (enc == Enc::Dict && width == 1)) {
            auto s = (const uint8_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i];
        } else if (enc == Enc::Dict) {
            auto s = (const uint16_t*)values + begin; for (int64_t i = 0; i < count; i++) out[i] = (T)s[i];
        } else fail("decode(): not an integer-like column");
    }
    // String value of row i, for every string encoding (Char1, Dict, Str, FixStr).
    std::string_view str(int64_t i) const {
        if (__builtin_expect(!values, 0)) map();
        switch (enc) {
            case Enc::Char1: return std::string_view((const char*)values + i, 1);
            case Enc::Dict: return dict_value((uint32_t)get(i));
            case Enc::FixStr: return std::string_view((const char*)values + (size_t)i * width, (size_t)width);
            case Enc::Str: {
                const char* b = (const char*)values;
                if (width == 4) { auto o = (const uint32_t*)offsets; return std::string_view(b + o[i], o[i + 1] - o[i]); }
                auto o = (const uint64_t*)offsets; return std::string_view(b + o[i], (size_t)(o[i + 1] - o[i]));
            }
            default: fail("str(): not a string column"); return {};
        }
    }
    std::string_view dict_value(uint32_t code) const {
        return std::string_view(dict_bytes + dict_off[code], dict_off[code + 1] - dict_off[code]);
    }
    // Dictionary is sorted ascending by bytes (memcmp order, shorter prefix first) => code order == string order.
    // Returns the code of s, or -1 if s does not occur in the column.
    int64_t dict_find(std::string_view s) const {
        if (!values) map();
        int64_t lo = 0, hi = (int64_t)dict_n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (dict_value((uint32_t)m) < s) lo = m + 1; else hi = m; }
        return (lo < (int64_t)dict_n && dict_value((uint32_t)lo) == s) ? lo : -1;
    }
    // First code whose string is >= s (dict_n if none): for range predicates on dictionary codes.
    int64_t dict_lower_bound(std::string_view s) const {
        if (!values) map();
        int64_t lo = 0, hi = (int64_t)dict_n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (dict_value((uint32_t)m) < s) lo = m + 1; else hi = m; }
        return lo;
    }
    // Evaluate pred(string_view) once per dictionary entry -> vector<uint8_t> indexed by code (LIKE on dict columns).
    template <class F> std::vector<uint8_t> dict_match(F&& pred) const {
        if (!values) map();
        std::vector<uint8_t> r(dict_n);
        for (uint32_t c = 0; c < dict_n; c++) r[c] = pred(dict_value(c)) ? 1 : 0;
        return r;
    }
    int64_t zone_min(int64_t b) const { if (!zone) map_zone(); return zone[2 * b]; }
    int64_t zone_max(int64_t b) const { if (!zone) map_zone(); return zone[2 * b + 1]; }
    const std::string& prop(const std::string& k) const {
        static const std::string empty;
        auto it = props.find(k); return it == props.end() ? empty : it->second;
    }
    [[noreturn]] void fail(const char* what) const {
        std::fprintf(stderr, "adb: %s.%s: %s\n", table.c_str(), name.c_str(), what); std::abort();
    }
};

struct Table {
    std::string name;
    int64_t rows = 0;
    int64_t block_rows = 0;                         // zone-map block size (rows)
    std::vector<std::unique_ptr<Column>> columns;   // catalog order: SQL columns first (schema order), then extras
    std::unordered_map<std::string, Column*> by_name;
    std::map<std::string, std::string> facts;       // table facts, see CATALOG.md
    // exceptions: non-canonical raw spellings of numeric values (dump only). key = column name, value = (row, text)
    std::map<std::string, std::vector<std::pair<int64_t, std::string>>> exceptions;

    bool has(const std::string& c) const { return by_name.count(c) != 0; }
    const Column& col(const std::string& c) const {
        auto it = by_name.find(c);
        if (it == by_name.end()) { std::fprintf(stderr, "adb: no column %s.%s\n", name.c_str(), c.c_str()); std::abort(); }
        return *it->second;
    }
    bool has_fact(const std::string& k) const { return facts.count(k) != 0; }
    // Fact value as string ("" if absent).
    std::string fact(const std::string& k) const { auto it = facts.find(k); return it == facts.end() ? std::string() : it->second; }
    // Fact value as integer (dflt if absent).
    int64_t fact_i64(const std::string& k, int64_t dflt = 0) const {
        auto it = facts.find(k); return it == facts.end() ? dflt : std::strtoll(it->second.c_str(), nullptr, 10);
    }
    // Is the boolean fact k recorded as true ("1")?
    bool fact_true(const std::string& k) const { auto it = facts.find(k); return it != facts.end() && it->second == "1"; }
};

class Store {
public:
    // lazy = true (default here): nothing is mapped until Column::map(); lazy = false: map every column now.
    // want_tables / want_cols (extension): when non-empty, catalog lines of tables not listed are skipped, and
    // `col` lines whose column name is not listed are skipped (rowid / aux / fact lines of wanted tables are kept).
    explicit Store(const std::string& dir, bool populate = false, bool lazy = true,
                   std::vector<std::string_view> want_tables = {}, std::vector<std::string_view> want_cols = {})
        : dir_(dir), populate_(populate), lazy_(lazy), want_tables_(std::move(want_tables)), want_cols_(std::move(want_cols)) { load_catalog(); }
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;

    const Table& table(const std::string& t) const {
        auto it = tables_.find(t);
        if (it == tables_.end()) { std::fprintf(stderr, "adb: no table %s\n", t.c_str()); std::abort(); }
        return *it->second;
    }
    bool has_table(const std::string& t) const { return tables_.count(t) != 0; }
    const std::vector<std::string>& table_names() const { return order_; }
    const std::string& dir() const { return dir_; }
    std::string fact(const std::string& k) const { auto it = facts_.find(k); return it == facts_.end() ? std::string() : it->second; }

private:
    std::string dir_;
    bool populate_;
    bool lazy_;
    std::vector<std::string_view> want_tables_, want_cols_;
    static bool listed(const std::vector<std::string_view>& l, std::string_view x) {
        for (auto& e : l) if (e == x) return true;
        return false;
    }
    std::map<std::string, std::unique_ptr<Table>> tables_;
    std::vector<std::string> order_;
    std::map<std::string, std::string> facts_;

    struct Tok {   // blank-separated tokens of one line, in place
        std::string_view s; size_t i = 0;
        explicit Tok(std::string_view l) : s(l) {}
        std::string_view next() {
            while (i < s.size() && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r')) i++;
            size_t j = i; while (j < s.size() && s[j] != ' ' && s[j] != '\t' && s[j] != '\r') j++;
            std::string_view r = s.substr(i, j - i); i = j; return r;
        }
    };
    static int64_t to_i64(std::string_view v) {   // strtoll-like: optional sign, digits, stops at the first other byte
        size_t i = 0; bool neg = false;
        if (i < v.size() && (v[i] == '-' || v[i] == '+')) { neg = v[i] == '-'; i++; }
        uint64_t x = 0;
        for (; i < v.size() && v[i] >= '0' && v[i] <= '9'; i++) x = x * 10 + (uint64_t)(v[i] - '0');
        return neg ? (int64_t)(0 - x) : (int64_t)x;
    }
    static Sql parse_sql(std::string_view s) {
        static const std::pair<const char*, Sql> m[] = {{"INTEGER", Sql::Integer}, {"BIGINT", Sql::Bigint}, {"DECIMAL", Sql::Decimal},
            {"DATE", Sql::Date}, {"CHAR", Sql::Char}, {"VARCHAR", Sql::Varchar}, {"ROWID", Sql::RowId}};
        for (auto& e : m) if (s == e.first) return e.second;
        return Sql::Offsets;
    }
    static Enc parse_enc(std::string_view s) {
        static const std::pair<const char*, Enc> m[] = {{"int", Enc::Int}, {"char1", Enc::Char1}, {"dict", Enc::Dict}, {"str", Enc::Str}};
        for (auto& e : m) if (s == e.first) return e.second;
        return Enc::FixStr;
    }
    static void kv(std::string_view w, std::string_view& k, std::string_view& v) {   // split at the first '='
        size_t e = w.find('=');
        k = w.substr(0, e); v = (e == std::string_view::npos) ? w : w.substr(e + 1);
    }
    void load_catalog() {
        std::string path = dir_ + "/catalog.txt";
        // extension: one read() of the whole manifest instead of fgetc() per byte
        int cfd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (cfd < 0) { std::fprintf(stderr, "adb: cannot open %s\n", path.c_str()); std::abort(); }
        std::string text;
        {
            struct stat cst; size_t cap = (fstat(cfd, &cst) == 0 && cst.st_size > 0) ? (size_t)cst.st_size : 0;
            text.resize(cap + 4096);
            size_t got = 0;
            for (;;) {
                if (got == text.size()) text.resize(text.size() * 2);
                ssize_t r = ::read(cfd, &text[got], text.size() - got);
                if (r < 0) { if (errno == EINTR) continue; std::fprintf(stderr, "adb: cannot read %s\n", path.c_str()); std::abort(); }
                if (r == 0) break;
                got += (size_t)r;
            }
            text.resize(got);
            ::close(cfd);
        }
        const bool lean = !want_tables_.empty() || !want_cols_.empty();
        Table* cur = nullptr;                       // cache: catalog lines of one table are consecutive
        for (size_t a = 0; a < text.size();) {
            size_t b = text.find('\n', a);
            if (b == std::string::npos) b = text.size();
            std::string_view l(text.data() + a, b - a);
            a = b + 1;
            if (l.empty() || l[0] == '#') continue;
            Tok tk(l);
            std::string_view kind = tk.next(), w, k, v;
            if (kind.empty()) continue;
            if (kind == "store") {
                while (!(w = tk.next()).empty()) { kv(w, k, v); facts_[std::string(k)] = std::string(v); }
                continue;
            }
            std::string_view tname = tk.next();
            if (!want_tables_.empty() && !listed(want_tables_, tname)) continue;
            if (kind == "table") {
                auto t = std::make_unique<Table>(); t->name = std::string(tname);
                while (!(w = tk.next()).empty()) {
                    kv(w, k, v);
                    if (k == "rows") t->rows = to_i64(v);
                    else if (k == "block") t->block_rows = to_i64(v);
                }
                cur = t.get();
                order_.push_back(t->name); tables_[t->name] = std::move(t); continue;
            }
            if (!cur || cur->name != tname) {
                auto it = tables_.find(std::string(tname));
                if (it == tables_.end()) { std::fprintf(stderr, "adb: catalog line for unknown table %s\n", std::string(tname).c_str()); std::abort(); }
                cur = it->second.get();
            }
            Table& t = *cur;
            if (kind == "fact") { kv(tk.next(), k, v); t.facts[std::string(k)] = std::string(v); continue; }
            if (kind == "col" || kind == "rowid" || kind == "aux") {
                std::string_view cname = tk.next();
                if (kind == "col" && !want_cols_.empty() && !listed(want_cols_, cname)) continue;
                auto c = std::make_unique<Column>(); c->table = t.name; c->name = std::string(cname); c->kind = std::string(kind);
                c->sql = Sql::Offsets; c->enc = Enc::FixStr; c->n = t.rows;      // defaults as in store.h
                bool zone = false;
                while (!(w = tk.next()).empty()) {
                    kv(w, k, v);
                    if (!lean) c->props[std::string(k)] = std::string(v);
                    if (k == "sql") c->sql = parse_sql(v);
                    else if (k == "enc") c->enc = parse_enc(v);
                    else if (k == "width") c->width = (int)to_i64(v);
                    else if (k == "n") c->n = to_i64(v);
                    else if (k == "min") { c->min = to_i64(v); c->has_min = true; }
                    else if (k == "max") { c->max = to_i64(v); c->has_max = true; }
                    else if (k == "ndv") c->ndv = to_i64(v);
                    else if (k == "decl") c->decl_len = (int)to_i64(v);
                    else if (k == "minlen") c->min_len = (int)to_i64(v);
                    else if (k == "maxlen") c->max_len = (int)to_i64(v);
                    else if (k == "sorted") c->sorted = to_i64(v) == 1;
                    else if (k == "strict") c->strict = to_i64(v) == 1;
                    else if (k == "canonical") c->canonical = to_i64(v) == 1;
                    else if (k == "ref") c->ref = std::string(v);
                    else if (k == "zone") zone = to_i64(v) == 1;
                }
                c->path_base = dir_ + "/" + t.name + "/" + c->name;
                if (zone) {
                    c->has_zone = true;
                    c->block_rows = t.block_rows; c->nblocks = c->n == 0 ? 0 : (c->n + t.block_rows - 1) / t.block_rows;
                }
                if (!lazy_) { c->map(populate_); c->map_zone(); }
                t.by_name[c->name] = c.get(); t.columns.push_back(std::move(c));
                continue;
            }
            if (kind == "exceptions") {   // exceptions <table> <file>
                std::string ep = dir_ + "/" + std::string(tk.next());
                FILE* ef = std::fopen(ep.c_str(), "r");
                if (!ef) continue;
                char buf[4096];
                while (std::fgets(buf, sizeof buf, ef)) {
                    Tok x(std::string_view(buf, strcspn(buf, "\n")));
                    std::string_view x0 = x.next(), x1 = x.next(), x2 = x.next();
                    if (!x2.empty() && x.next().empty()) t.exceptions[std::string(x0)].push_back({to_i64(x1), std::string(x2)});
                }
                std::fclose(ef);
            }
        }
    }
};

}  // namespace adb
