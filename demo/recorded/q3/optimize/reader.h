// Minimal AgentDB store reader (format: CATALOG.md sections 2 and 7). Only the requested columns are described,
// files are opened on first use, and a column can be mapped (scans) or read with pread (a few single values).
#pragma once
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace rd {
using sv = std::string_view;

[[noreturn]] inline void die(const char* what, sv a = {}, sv b = {}) {
    std::fprintf(stderr, "store error: %s %.*s %.*s\n", what, (int)a.size(), a.data(), (int)b.size(), b.data());
    _exit(4);
}

enum Enc : uint8_t { Int, Char1, Dict, Str, FixStr };

inline int g_dir = -1;  // store directory

struct File { const char* p = nullptr; int64_t size = 0; };

inline int open_col(sv table, sv name, const char* ext, int64_t* size) {
    char path[256];
    int k = std::snprintf(path, sizeof path, "%.*s/%.*s%s", (int)table.size(), table.data(), (int)name.size(), name.data(), ext);
    if (k < 0 || k >= (int)sizeof path) die("path too long", table, name);
    int fd = openat(g_dir, path, O_RDONLY);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) die("cannot open", path);
    *size = (int64_t)st.st_size;
    return fd;
}
inline const char* map_fd(int fd, int64_t size) {
    static const uint64_t zero[2] = {0, 0};
    if (size == 0) return (const char*)zero;
    void* p = mmap(nullptr, (size_t)size, PROT_READ, MAP_SHARED, fd, 0);
    if (p == MAP_FAILED) die("mmap failed");
    return (const char*)p;
}

struct Col {
    sv table, name;
    bool has = false, sorted = false;
    Enc enc = Int;
    int width = 0;
    int64_t n = 0, min = 0, max = 0;
    bool has_minmax = false;
    int fd = -1;
    const char* v = nullptr;    // mapped values
    const char* o = nullptr;    // mapped string offsets (Str)
    uint32_t dict_n = 0;
    const uint32_t* dict_off = nullptr;
    const char* dict_bytes = nullptr;

    Col(sv t, sv c) : table(t), name(c) {}

    void open() {
        if (fd >= 0) return;
        int64_t size;
        fd = open_col(table, name, ".v", &size);
        if (enc == Str ? false : size != n * width) die("unexpected file size", table, name);
        vsize = size;
    }
    void map() {
        if (v) return;
        open();
        v = map_fd(fd, vsize);
        if (enc == Str) {
            int64_t s;
            int f = open_col(table, name, ".o", &s);
            if (s != (n + 1) * width) die("unexpected offsets size", table, name);
            o = map_fd(f, s);
        }
    }
    void open_dict() {
        int64_t s;
        int f = open_col(table, name, ".d", &s);
        const char* d = map_fd(f, s);
        if (s < 8) die("bad dictionary", table, name);
        std::memcpy(&dict_n, d, 4);
        dict_off = (const uint32_t*)(d + 4);
        if ((int64_t)(dict_n + 2) * 4 > s) die("bad dictionary", table, name);
        dict_bytes = d + 8 + 4 * (int64_t)dict_n;
        if ((int64_t)(dict_n + 2) * 4 + dict_off[dict_n] > s) die("bad dictionary", table, name);
    }
    sv dict_value(uint32_t c) const { return sv(dict_bytes + dict_off[c], dict_off[c + 1] - dict_off[c]); }
    int64_t dict_find(sv s) const {  // entries are sorted by bytes
        int64_t lo = 0, hi = dict_n;
        while (lo < hi) { int64_t m = (lo + hi) / 2; if (dict_value((uint32_t)m) < s) lo = m + 1; else hi = m; }
        return lo < (int64_t)dict_n && dict_value((uint32_t)lo) == s ? lo : -1;
    }
    int64_t load(const char* p) const {  // one integer-like value stored at p
        if (enc == Int) switch (width) {
            case 1: return *(const int8_t*)p;
            case 2: { int16_t x; std::memcpy(&x, p, 2); return x; }
            case 4: { int32_t x; std::memcpy(&x, p, 4); return x; }
            case 8: { int64_t x; std::memcpy(&x, p, 8); return x; }
            default: die("bad width", table, name);
        }
        if (enc == Char1 || (enc == Dict && width == 1)) return *(const uint8_t*)p;
        if (enc == Dict && width == 2) { uint16_t x; std::memcpy(&x, p, 2); return x; }
        die("not an integer column", table, name);
    }
    int64_t get(int64_t i) const { return load(v + i * (enc == Char1 ? 1 : width)); }  // mapped
    void pread_raw(int64_t i, int64_t cnt, char* buf) const {  // opened; thread-safe
        int64_t w = width, left = cnt * w, at = i * w;
        while (left > 0) {
            ssize_t k = ::pread(fd, buf, (size_t)left, at);
            if (k <= 0) die("pread failed", table, name);
            buf += k; left -= k; at += k;
        }
    }
    int64_t pget(int64_t i) const { char b[8] = {}; pread_raw(i, 1, b); return load(b); }  // opened; thread-safe
    sv str(int64_t i) const {  // mapped
        switch (enc) {
            case Char1: return sv(v + i, 1);
            case FixStr: return sv(v + i * width, (size_t)width);
            case Str: {
                if (width == 4) { auto f = (const uint32_t*)o; return sv(v + f[i], f[i + 1] - f[i]); }
                if (width != 8) die("bad offset width", table, name);
                auto f = (const uint64_t*)o; return sv(v + f[i], (size_t)(f[i + 1] - f[i]));
            }
            default: die("str(): unexpected encoding", table, name);
        }
    }
    template <class T> const T* data() const {
        if (!v || enc == Str || enc == FixStr || (size_t)width != sizeof(T)) die("width mismatch", table, name);
        return (const T*)v;
    }
private:
    int64_t vsize = 0;
};

struct Fact { sv table, key, value{}; bool is(sv x) const { return value == x; } };
struct Rows { sv table; int64_t rows = -1; };

inline int64_t to_i64(sv s) {
    bool neg = !s.empty() && s[0] == '-';
    size_t i = neg;
    if (i >= s.size() || s.size() - i > 19) die("bad integer in catalog", s);
    uint64_t x = 0;
    for (; i < s.size(); i++) {
        if (s[i] < '0' || s[i] > '9') die("bad integer in catalog", s);
        x = x * 10 + (uint64_t)(s[i] - '0');
    }
    return neg ? (int64_t)(0 - x) : (int64_t)x;
}

// Opens the store and fills the given table sizes, columns and facts. The catalog text stays in memory.
inline void open_store(const char* dir, Rows* const* rows, int nr, Col* const* cols, int nc, Fact* const* facts, int nf) {
    g_dir = ::open(dir, O_RDONLY | O_DIRECTORY);
    int fd = g_dir < 0 ? -1 : openat(g_dir, "catalog.txt", O_RDONLY);
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) die("cannot open catalog.txt in", dir);
    static char small[1 << 16];
    size_t sz = (size_t)st.st_size, got = 0;
    char* buf = sz <= sizeof small ? small : (char*)std::malloc(sz);
    if (!buf) die("out of memory");
    while (got < sz) {
        ssize_t k = ::read(fd, buf + got, sz - got);
        if (k <= 0) die("cannot read catalog.txt");
        got += (size_t)k;
    }
    ::close(fd);
    const char *p = buf, *end = buf + sz;
    bool fmt = false;
    while (p < end) {
        const char* nl = (const char*)std::memchr(p, '\n', (size_t)(end - p));
        const char* e = nl ? nl : end;
        const char* q = p;
        p = e + 1;
        auto tok = [&]() -> sv {
            while (q < e && (*q == ' ' || *q == '\t')) q++;
            const char* b = q;
            while (q < e && *q != ' ' && *q != '\t') q++;
            return sv(b, (size_t)(q - b));
        };
        sv kind = tok();
        if (kind.empty() || kind[0] == '#') continue;
        if (kind != "store") {  // skip lines of other tables early
            const char* save = q;
            sv t = tok();
            bool want = false;
            for (int i = 0; i < nr; i++) want |= rows[i]->table == t;
            if (!want) continue;
            q = save;
        }
        if (kind == "store") {
            for (sv t; !(t = tok()).empty();) if (t == "format=adb1") fmt = true;
        } else if (kind == "table") {
            sv t = tok();
            for (int i = 0; i < nr; i++) if (rows[i]->table == t)
                for (sv x; !(x = tok()).empty();) if (x.substr(0, 5) == "rows=") rows[i]->rows = to_i64(x.substr(5));
        } else if (kind == "fact") {
            sv t = tok(), kv = tok();
            size_t eq = kv.find('=');
            if (eq == sv::npos) continue;
            for (int i = 0; i < nf; i++)
                if (facts[i]->table == t && facts[i]->key == kv.substr(0, eq)) facts[i]->value = kv.substr(eq + 1);
        } else if (kind == "col" || kind == "rowid" || kind == "aux") {
            sv t = tok(), name = tok();
            for (int i = 0; i < nc; i++) {
                Col& c = *cols[i];
                if (c.name != name || c.table != t) continue;
                c.has = true;
                c.n = -1;
                int mm = 0;
                bool enc_ok = false;
                for (sv x; !(x = tok()).empty();) {
                    size_t eq = x.find('=');
                    if (eq == sv::npos) continue;
                    sv k = x.substr(0, eq), val = x.substr(eq + 1);
                    if (k == "enc") {
                        enc_ok = true;
                        if (val == "int") c.enc = Int;
                        else if (val == "char1") c.enc = Char1;
                        else if (val == "dict") c.enc = Dict;
                        else if (val == "str") c.enc = Str;
                        else if (val == "fixstr") c.enc = FixStr;
                        else enc_ok = false;
                    } else if (k == "width") c.width = (int)to_i64(val);
                    else if (k == "n") c.n = to_i64(val);
                    else if (k == "min") { c.min = to_i64(val); mm |= 1; }
                    else if (k == "max") { c.max = to_i64(val); mm |= 2; }
                    else if (k == "sorted") c.sorted = val == "1";
                }
                c.has_minmax = mm == 3;
                if (!enc_ok || c.n < 0 || c.width < 0) die("bad catalog line for", t, name);
            }
        }
    }
    if (!fmt) die("unknown store format");
    for (int i = 0; i < nr; i++) if (rows[i]->rows < 0) die("missing table", rows[i]->table);
}
}  // namespace rd
