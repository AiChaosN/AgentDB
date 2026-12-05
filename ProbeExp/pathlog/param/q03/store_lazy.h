// store_lazy.h -- copy of the published store.h, extended (q03): Store(dir, {"table.column", ...}) maps only the
// listed columns (no zone maps, Column::props left empty, facts kept only for tables with a listed column) and parses
// catalog.txt with string_views. The unfiltered constructor behaves as the original.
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
    std::string ref;         // rowid: referenced table; aux: indexed table -> target table
    std::map<std::string, std::string> props;   // every key=value of the catalog line

    const void* values = nullptr;     // Int: int{8,16,32,64}_t[n]; Char1: char[n]; Dict: uint{8,16}_t codes[n];
                                      // Str: bytes; FixStr: char[n*width]
    const void* offsets = nullptr;    // Str: uint{32,64}_t[n+1]; string i = bytes[off[i], off[i+1])
    uint32_t dict_n = 0;              // Dict: number of dictionary entries
    const uint32_t* dict_off = nullptr; const char* dict_bytes = nullptr;  // entry c = bytes[off[c], off[c+1])
    const int64_t* zone = nullptr;    // zone map: zone[2b] = min, zone[2b+1] = max of block b (rows [b*B,(b+1)*B))
    int64_t nblocks = 0, block_rows = 0;

    // --- typed raw access (aborts if T does not match the stored width) ---
    template <class T> const T* data() const {
        if (sizeof(T) != (size_t)(enc == Enc::FixStr || enc == Enc::Str ? 1 : width)) fail("data<T>(): width mismatch");
        return static_cast<const T*>(values);
    }
    // Generic single-value read (Int / Char1 / Dict code). Branchy: use data<T>() or decode() in hot loops.
    int64_t get(int64_t i) const {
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
        int64_t lo = 0, hi = (int64_t)dict_n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (dict_value((uint32_t)m) < s) lo = m + 1; else hi = m; }
        return (lo < (int64_t)dict_n && dict_value((uint32_t)lo) == s) ? lo : -1;
    }
    // First code whose string is >= s (dict_n if none): for range predicates on dictionary codes.
    int64_t dict_lower_bound(std::string_view s) const {
        int64_t lo = 0, hi = (int64_t)dict_n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (dict_value((uint32_t)m) < s) lo = m + 1; else hi = m; }
        return lo;
    }
    // Evaluate pred(string_view) once per dictionary entry -> vector<uint8_t> indexed by code (LIKE on dict columns).
    template <class F> std::vector<uint8_t> dict_match(F&& pred) const {
        std::vector<uint8_t> r(dict_n);
        for (uint32_t c = 0; c < dict_n; c++) r[c] = pred(dict_value(c)) ? 1 : 0;
        return r;
    }
    int64_t zone_min(int64_t b) const { return zone[2 * b]; }
    int64_t zone_max(int64_t b) const { return zone[2 * b + 1]; }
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
    explicit Store(const std::string& dir, bool populate = false) : dir_(dir), populate_(populate) { load_catalog(); }
    // Map only the files of the listed "table.column" names (zone maps are not mapped); other columns keep
    // their catalog metadata with values == nullptr.
    Store(const std::string& dir, std::vector<std::string> want) : dir_(dir), populate_(false), filter_(true), want_(std::move(want)) { load_catalog(); }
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
    bool filter_ = false;
    std::vector<std::string> want_;
    std::map<std::string, std::unique_ptr<Table>> tables_;
    std::vector<std::string> order_;
    std::map<std::string, std::string> facts_;
    std::vector<std::unique_ptr<Mapping>> maps_;

    const void* map(const std::string& rel, size_t expect) {
        std::string path = dir_ + "/" + rel;
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) { std::fprintf(stderr, "adb: cannot open %s\n", path.c_str()); std::abort(); }
        struct stat st; fstat(fd, &st);
        size_t n = (size_t)st.st_size;
        if (expect != (size_t)-1 && n != expect) { std::fprintf(stderr, "adb: %s has size %zu, expected %zu\n", path.c_str(), n, expect); std::abort(); }
        if (n == 0) { ::close(fd); static const uint64_t zero[2] = {0, 0}; return zero; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED | (populate_ ? MAP_POPULATE : 0), fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) { std::fprintf(stderr, "adb: mmap %s failed\n", path.c_str()); std::abort(); }
        auto m = std::make_unique<Mapping>(); m->p = p; m->n = n; maps_.push_back(std::move(m));
        return p;
    }
    static std::vector<std::string> split(const std::string& s) {
        std::vector<std::string> r; size_t i = 0;
        while (i < s.size()) {
            while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) i++;
            size_t j = i; while (j < s.size() && s[j] != ' ' && s[j] != '\t') j++;
            if (j > i) r.push_back(s.substr(i, j - i));
            i = j;
        }
        return r;
    }
    static Sql parse_sql(const std::string& s) {
        static const std::pair<const char*, Sql> m[] = {{"INTEGER", Sql::Integer}, {"BIGINT", Sql::Bigint}, {"DECIMAL", Sql::Decimal},
            {"DATE", Sql::Date}, {"CHAR", Sql::Char}, {"VARCHAR", Sql::Varchar}, {"ROWID", Sql::RowId}};
        for (auto& e : m) if (s == e.first) return e.second;
        return Sql::Offsets;
    }
    static Enc parse_enc(const std::string& s) {
        static const std::pair<const char*, Enc> m[] = {{"int", Enc::Int}, {"char1", Enc::Char1}, {"dict", Enc::Dict}, {"str", Enc::Str}};
        for (auto& e : m) if (s == e.first) return e.second;
        return Enc::FixStr;
    }
    // Filtered load: string_view parsing, only listed columns (no props map, no zone maps), facts only of tables
    // that have a listed column, files opened relative to one directory fd.
    int dirfd_ = -1;
    const void* map_at(const std::string& rel, size_t expect) {
        int fd = ::openat(dirfd_, rel.c_str(), O_RDONLY);
        if (fd < 0) { std::fprintf(stderr, "adb: cannot open %s/%s\n", dir_.c_str(), rel.c_str()); std::abort(); }
        struct stat st; fstat(fd, &st);
        size_t n = (size_t)st.st_size;
        if (expect != (size_t)-1 && n != expect) { std::fprintf(stderr, "adb: %s has size %zu, expected %zu\n", rel.c_str(), n, expect); std::abort(); }
        if (n == 0) { ::close(fd); static const uint64_t zero[2] = {0, 0}; return zero; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) { std::fprintf(stderr, "adb: mmap %s failed\n", rel.c_str()); std::abort(); }
        auto m = std::make_unique<Mapping>(); m->p = p; m->n = n; maps_.push_back(std::move(m));
        return p;
    }
    static int64_t sv_i64(std::string_view v) {
        bool neg = !v.empty() && v[0] == '-'; size_t i = neg ? 1 : 0; int64_t r = 0;
        for (; i < v.size() && v[i] >= '0' && v[i] <= '9'; i++) r = r * 10 + (v[i] - '0');
        return neg ? -r : r;
    }
    void load_catalog_filtered() {
        dirfd_ = ::open(dir_.c_str(), O_RDONLY | O_DIRECTORY);
        if (dirfd_ < 0) { std::fprintf(stderr, "adb: cannot open %s\n", dir_.c_str()); std::abort(); }
        int cfd = ::openat(dirfd_, "catalog.txt", O_RDONLY);
        if (cfd < 0) { std::fprintf(stderr, "adb: cannot open %s/catalog.txt\n", dir_.c_str()); std::abort(); }
        std::string all; char rb[65536]; ssize_t got;
        while ((got = ::read(cfd, rb, sizeof rb)) > 0) all.append(rb, (size_t)got);
        ::close(cfd);
        std::vector<std::pair<std::string_view, std::string_view>> want;
        for (auto& w : want_) { auto d = w.find('.'); if (d != std::string::npos) want.emplace_back(std::string_view(w).substr(0, d), std::string_view(w).substr(d + 1)); }
        auto table_wanted = [&](std::string_view t) { for (auto& w : want) if (w.first == t) return true; return false; };
        std::string_view A(all);
        std::string_view tok[64];
        for (size_t p = 0; p < A.size();) {
            size_t e = A.find('\n', p); if (e == std::string_view::npos) e = A.size();
            std::string_view l = A.substr(p, e - p); p = e + 1;
            if (l.empty() || l[0] == '#') continue;
            int nt = 0;
            for (size_t i = 0; i < l.size() && nt < 64;) {
                while (i < l.size() && (l[i] == ' ' || l[i] == '\t')) i++;
                size_t j = i; while (j < l.size() && l[j] != ' ' && l[j] != '\t') j++;
                if (j > i) tok[nt++] = l.substr(i, j - i);
                i = j;
            }
            if (nt < 2) continue;
            std::string_view k0 = tok[0];
            if (k0 == "table") {
                auto t = std::make_unique<Table>(); t->name = std::string(tok[1]);
                for (int i = 2; i < nt; i++) {
                    auto q = tok[i].find('='); if (q == std::string_view::npos) continue;
                    auto k = tok[i].substr(0, q), v = tok[i].substr(q + 1);
                    if (k == "rows") t->rows = sv_i64(v); else if (k == "block") t->block_rows = sv_i64(v);
                }
                order_.push_back(t->name); tables_[t->name] = std::move(t); continue;
            }
            if (k0 != "fact" && k0 != "col" && k0 != "rowid" && k0 != "aux") continue;
            if (nt < 3 || !table_wanted(tok[1])) continue;
            auto it = tables_.find(std::string(tok[1]));
            if (it == tables_.end()) continue;
            Table& t = *it->second;
            if (k0 == "fact") { auto q = tok[2].find('='); t.facts[std::string(tok[2].substr(0, q))] = q == std::string_view::npos ? std::string() : std::string(tok[2].substr(q + 1)); continue; }
            bool wanted = false;
            for (auto& w : want) if (w.first == tok[1] && w.second == tok[2]) { wanted = true; break; }
            if (!wanted) continue;
            auto c = std::make_unique<Column>(); c->table = t.name; c->name = std::string(tok[2]); c->kind = std::string(k0);
            c->n = t.rows;
            std::string_view sql, enc;
            for (int i = 3; i < nt; i++) {
                auto q = tok[i].find('='); if (q == std::string_view::npos) continue;
                auto k = tok[i].substr(0, q), v = tok[i].substr(q + 1);
                if (k == "sql") sql = v; else if (k == "enc") enc = v; else if (k == "width") c->width = (int)sv_i64(v);
                else if (k == "n") c->n = sv_i64(v); else if (k == "min") c->min = sv_i64(v); else if (k == "max") c->max = sv_i64(v);
                else if (k == "ndv") c->ndv = sv_i64(v); else if (k == "decl") c->decl_len = (int)sv_i64(v);
                else if (k == "minlen") c->min_len = (int)sv_i64(v); else if (k == "maxlen") c->max_len = (int)sv_i64(v);
                else if (k == "sorted") c->sorted = sv_i64(v) == 1; else if (k == "strict") c->strict = sv_i64(v) == 1;
                else if (k == "canonical") c->canonical = sv_i64(v) == 1; else if (k == "ref") c->ref = std::string(v);
            }
            c->sql = parse_sql(std::string(sql)); c->enc = parse_enc(std::string(enc));
            std::string base = t.name + "/" + c->name;
            switch (c->enc) {
                case Enc::Int: case Enc::Char1: c->values = map_at(base + ".v", (size_t)c->n * (size_t)c->width); break;
                case Enc::Dict: {
                    c->values = map_at(base + ".v", (size_t)c->n * (size_t)c->width);
                    auto d = (const uint32_t*)map_at(base + ".d", (size_t)-1);
                    c->dict_n = d[0]; c->dict_off = d + 1; c->dict_bytes = (const char*)(d + 2 + c->dict_n);
                    break;
                }
                case Enc::Str: c->offsets = map_at(base + ".o", (size_t)(c->n + 1) * (size_t)c->width); c->values = map_at(base + ".v", (size_t)-1); break;
                case Enc::FixStr: c->values = map_at(base + ".v", (size_t)c->n * (size_t)c->width); break;
            }
            t.by_name[c->name] = c.get(); t.columns.push_back(std::move(c));
        }
        ::close(dirfd_); dirfd_ = -1;
    }
    void load_catalog() {
        if (filter_) { load_catalog_filtered(); return; }
        std::string path = dir_ + "/catalog.txt";
        int cfd = ::open(path.c_str(), O_RDONLY);
        if (cfd < 0) { std::fprintf(stderr, "adb: cannot open %s\n", path.c_str()); std::abort(); }
        std::string all; char rb[65536]; ssize_t got;
        while ((got = ::read(cfd, rb, sizeof rb)) > 0) all.append(rb, (size_t)got);
        ::close(cfd);
        std::vector<std::string> lines;
        for (size_t p = 0; p < all.size();) {
            size_t e = all.find('\n', p); if (e == std::string::npos) e = all.size();
            lines.emplace_back(all, p, e - p); p = e + 1;
        }
        for (auto& l : lines) {
            if (l.empty() || l[0] == '#') continue;
            if (filter_ && (l.compare(0, 4, "col ") == 0 || l.compare(0, 6, "rowid ") == 0 || l.compare(0, 4, "aux ") == 0)) {
                // with a filter, columns not listed are skipped entirely (not even parsed): t.has(c) is false for them
                size_t a = l.find(' ');
                while (a < l.size() && l[a] == ' ') a++;
                size_t b = l.find(' ', a);
                if (b == std::string::npos) b = l.size();
                size_t c = b; while (c < l.size() && l[c] == ' ') c++;
                size_t d = l.find(' ', c); if (d == std::string::npos) d = l.size();
                std::string key = l.substr(a, b - a) + "." + l.substr(c, d - c);
                bool wanted = false;
                for (auto& w2 : want_) if (w2 == key) { wanted = true; break; }
                if (!wanted) continue;
            }
            auto w = split(l);
            if (w[0] == "store") { for (size_t i = 1; i < w.size(); i++) { auto e = w[i].find('='); facts_[w[i].substr(0, e)] = w[i].substr(e + 1); } continue; }
            if (w[0] == "table") {
                auto t = std::make_unique<Table>(); t->name = w[1];
                for (size_t i = 2; i < w.size(); i++) {
                    auto e = w[i].find('='); auto k = w[i].substr(0, e), v = w[i].substr(e + 1);
                    if (k == "rows") t->rows = std::strtoll(v.c_str(), nullptr, 10);
                    else if (k == "block") t->block_rows = std::strtoll(v.c_str(), nullptr, 10);
                }
                order_.push_back(w[1]); tables_[w[1]] = std::move(t); continue;
            }
            Table& t = *tables_.at(w[1]);
            if (w[0] == "fact") { auto e = w[2].find('='); t.facts[w[2].substr(0, e)] = w[2].substr(e + 1); continue; }
            if (w[0] == "col" || w[0] == "rowid" || w[0] == "aux") {
                auto c = std::make_unique<Column>(); c->table = t.name; c->name = w[2]; c->kind = w[0];
                for (size_t i = 3; i < w.size(); i++) { auto e = w[i].find('='); c->props[w[i].substr(0, e)] = w[i].substr(e + 1); }
                auto P = [&](const char* k) -> std::string { auto it = c->props.find(k); return it == c->props.end() ? std::string() : it->second; };
                auto I = [&](const char* k, int64_t d) -> int64_t { auto s = P(k); return s.empty() ? d : std::strtoll(s.c_str(), nullptr, 10); };
                c->sql = parse_sql(P("sql")); c->enc = parse_enc(P("enc")); c->width = (int)I("width", 0); c->n = I("n", t.rows);
                c->min = I("min", 0); c->max = I("max", 0); c->ndv = I("ndv", -1); c->decl_len = (int)I("decl", 0);
                c->min_len = (int)I("minlen", 0); c->max_len = (int)I("maxlen", 0); c->sorted = I("sorted", 0) == 1;
                c->strict = I("strict", 0) == 1; c->canonical = I("canonical", 1) == 1; c->ref = P("ref");
                std::string base = t.name + "/" + c->name;
                bool want = !filter_;
                for (auto& w2 : want_) if (w2.size() == t.name.size() + 1 + c->name.size() && w2.compare(0, t.name.size(), t.name) == 0 &&
                                           w2[t.name.size()] == '.' && w2.compare(t.name.size() + 1, std::string::npos, c->name) == 0) want = true;
                if (want) switch (c->enc) {
                    case Enc::Int: case Enc::Char1: c->values = map(base + ".v", (size_t)c->n * (size_t)c->width); break;
                    case Enc::Dict: {
                        c->values = map(base + ".v", (size_t)c->n * (size_t)c->width);
                        auto d = (const uint32_t*)map(base + ".d", (size_t)-1);
                        c->dict_n = d[0]; c->dict_off = d + 1; c->dict_bytes = (const char*)(d + 2 + c->dict_n);
                        break;
                    }
                    case Enc::Str: c->offsets = map(base + ".o", (size_t)(c->n + 1) * (size_t)c->width); c->values = map(base + ".v", (size_t)-1); break;
                    case Enc::FixStr: c->values = map(base + ".v", (size_t)c->n * (size_t)c->width); break;
                }
                if (I("zone", 0) == 1 && !filter_) {
                    c->block_rows = t.block_rows; c->nblocks = c->n == 0 ? 0 : (c->n + t.block_rows - 1) / t.block_rows;
                    c->zone = (const int64_t*)map(base + ".z", (size_t)c->nblocks * 16);
                }
                t.by_name[c->name] = c.get(); t.columns.push_back(std::move(c));
                continue;
            }
            if (w[0] == "exceptions" && !filter_) {   // exceptions <table> <file> (dump only; skipped with a filter)
                std::string ep = dir_ + "/" + w[2];
                FILE* ef = std::fopen(ep.c_str(), "r");
                if (!ef) continue;
                char buf[4096];
                while (std::fgets(buf, sizeof buf, ef)) {
                    auto x = split(std::string(buf, strcspn(buf, "\n")));
                    if (x.size() == 3) t.exceptions[x[0]].push_back({std::strtoll(x[1].c_str(), nullptr, 10), x[2]});
                }
                std::fclose(ef);
            }
        }
    }
};

}  // namespace adb
