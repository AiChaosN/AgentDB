// lean_store.h -- a reduced copy of the published store.h (same Column semantics: Kind/Enc/base/visit/...), with
//   * a meta.txt parser written with POSIX read() instead of iostreams (no static iostream init in the binary),
//   * lazy mapping: nothing is mmapped at open; map(col, parts) maps only the files of the columns a query touches.
// Everything not needed by the query (exceptions list, prefault, parallel helpers) is left out.
#pragma once
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <string_view>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace lean {

enum class Kind : uint8_t { Int, Decimal, Date, String, Char1 };
enum class Enc : uint8_t { Seq, For, Dict, Plain, Char1 };

struct SeqAcc {
    using value_type = uint64_t;
    uint64_t operator[](size_t i) const { return (uint64_t)i; }
};

constexpr int64_t days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = (unsigned)(y - era * 400);
    const unsigned doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int64_t)doe - 719468;
}

[[noreturn]] inline void die(const char* what, const char* detail = "") {
    std::string m = std::string("error: ") + what + " " + detail + "\n";
    (void)!write(2, m.data(), m.size());
    _exit(2);
}

struct Column {
    std::string table, name;
    Kind kind = Kind::Int;
    Enc enc = Enc::For;
    uint64_t rows = 0;
    int width = 0;
    int64_t base = 0, min = 0, max = 0, ndv = -1;
    bool sorted = false, strict = false, unique = false, dense = false;
    uint32_t min_len = 0, max_len = 0;
    int off_width = 0;
    uint32_t dict_size = 0;
    uint64_t nblocks = 0, block_rows = 0;
    // physical (filled by Store::map)
    const void* data = nullptr;
    const int64_t* zmap = nullptr;
    const void* off = nullptr;
    const char* bytes = nullptr;
    const uint32_t* dict_off = nullptr;
    const char* dict_bytes = nullptr;
    const uint64_t* counts = nullptr;

    bool is_numeric() const { return kind == Kind::Int || kind == Kind::Decimal || kind == Kind::Date; }
    int64_t zmin(uint64_t b) const { return zmap[2 * b]; }
    int64_t zmax(uint64_t b) const { return zmap[2 * b + 1]; }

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
            default: die("visit(): column is not numeric:", name.c_str());
        }
    }
    template <class F> decltype(auto) visit_codes(F&& f) const {
        if (enc == Enc::Char1) return f((const uint8_t*)data);
        if (enc != Enc::Dict) die("visit_codes(): column is not dict/char1:", name.c_str());
        if (width == 1) return f((const uint8_t*)data);
        return f((const uint16_t*)data);
    }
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
            default: die("str(): column is not a string:", name.c_str());
        }
    }
    int64_t find_code(std::string_view s) const {
        uint32_t lo = 0, hi = dict_size;
        while (lo < hi) {
            uint32_t mid = (lo + hi) / 2;
            if (dict_entry(mid) < s) lo = mid + 1; else hi = mid;
        }
        return (lo < dict_size && dict_entry(lo) == s) ? (int64_t)lo : -1;
    }
};

struct Table {
    std::string name;
    uint64_t rows = 0, block_rows = 65536, nblocks = 0;
    std::vector<Column> cols;
    const Column* find(std::string_view n) const {
        for (auto& c : cols) if (c.name == n) return &c;
        return nullptr;
    }
    Column& col(std::string_view n) {
        for (auto& c : cols) if (c.name == n) return c;
        die("no column", std::string(n).c_str());
    }
};

// Which files of a column to map.
enum Part : unsigned { DATA = 1, ZMAP = 2, STRINGS = 4, COUNTS = 8 };

class Store {
  public:
    std::string dir;
    std::vector<Table> tables;

    void open(const std::string& d) {
        dir = d;
        std::string meta = read_file(dir + "/meta.txt");
        parse(meta);
    }
    Table& table(std::string_view n) {
        for (auto& t : tables) if (t.name == n) return t;
        die("no table", std::string(n).c_str());
    }
    // Maps the requested parts of column c (only those that exist for its encoding).
    void map(Column& c, unsigned parts) {
        std::string pre = dir + "/" + c.table + "/" + c.name;
        if ((parts & DATA) && (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1))
            c.data = map_file(pre + ".data");
        if ((parts & ZMAP) && c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap");
        if (parts & STRINGS) {
            if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
            if (c.enc == Enc::Dict) {
                c.dict_off = (const uint32_t*)map_file(pre + ".dictoff");
                c.dict_bytes = (const char*)map_file(pre + ".dictstr");
            }
        }
        if ((parts & COUNTS) && (c.enc == Enc::Dict || c.enc == Enc::Char1))
            c.counts = (const uint64_t*)map_file(pre + ".cnt");
    }

  private:
    static std::string read_file(const std::string& path) {
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) die("cannot open", path.c_str());
        std::string s;
        char buf[16384];
        ssize_t n;
        while ((n = ::read(fd, buf, sizeof buf)) > 0) s.append(buf, (size_t)n);
        ::close(fd);
        return s;
    }
    static const void* map_file(const std::string& path) {
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) die("cannot open", path.c_str());
        struct stat st;
        fstat(fd, &st);
        size_t n = (size_t)st.st_size;
        if (n == 0) { ::close(fd); return nullptr; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) die("mmap failed", path.c_str());
        return p;  // never unmapped: the process exits with _exit
    }
    static int64_t num(std::string_view v) {
        // strict signed decimal (meta values are canonical integers)
        bool neg = !v.empty() && v[0] == '-';
        size_t i = neg ? 1 : 0;
        if (i >= v.size()) die("bad number in meta.txt:", std::string(v).c_str());
        uint64_t x = 0;
        for (; i < v.size(); i++) {
            if (v[i] < '0' || v[i] > '9') die("bad number in meta.txt:", std::string(v).c_str());
            x = x * 10 + (uint64_t)(v[i] - '0');
        }
        return neg ? -(int64_t)x : (int64_t)x;
    }
    void parse(const std::string& meta) {
        size_t pos = 0;
        while (pos < meta.size()) {
            size_t eol = meta.find('\n', pos);
            if (eol == std::string::npos) eol = meta.size();
            std::string_view line(meta.data() + pos, eol - pos);
            pos = eol + 1;
            if (line.empty() || line[0] == '#') continue;
            // tokens
            std::vector<std::string_view> tok;
            size_t i = 0;
            while (i < line.size()) {
                while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
                size_t j = i;
                while (j < line.size() && !(line[j] == ' ' || line[j] == '\t' || line[j] == '\r')) j++;
                if (j > i) tok.push_back(line.substr(i, j - i));
                i = j;
            }
            if (tok.empty()) continue;
            auto get = [&](std::string_view k, bool* found = nullptr) -> std::string_view {
                for (size_t t = 1; t < tok.size(); t++) {
                    size_t e = tok[t].find('=');
                    if (e != std::string_view::npos && tok[t].substr(0, e) == k) {
                        if (found) *found = true;
                        return tok[t].substr(e + 1);
                    }
                }
                if (found) *found = false;
                return {};
            };
            auto I = [&](std::string_view k, int64_t def) -> int64_t {
                bool f;
                std::string_view v = get(k, &f);
                return f ? num(v) : def;
            };
            if (tok[0] == "table") {
                Table t;
                t.name = std::string(get("name"));
                t.rows = (uint64_t)I("rows", 0);
                t.block_rows = (uint64_t)I("block_rows", 65536);
                t.nblocks = (uint64_t)I("nblocks", 0);
                tables.push_back(std::move(t));
            } else if (tok[0] == "col") {
                if (tables.empty()) die("meta.txt: col before table");
                Table& t = tables.back();
                Column c;
                c.table = t.name;
                c.name = std::string(get("name"));
                c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
                std::string_view k = get("kind"), e = get("enc");
                c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                       : k == "string" ? Kind::String : Kind::Char1;
                c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                      : e == "plain" ? Enc::Plain : Enc::Char1;
                c.width = (int)I("width", 0);
                c.base = I("base", 0); c.min = I("min", 0); c.max = I("max", 0); c.ndv = I("ndv", -1);
                c.sorted = I("sorted", 0); c.strict = I("strict", 0); c.unique = I("unique", 0);
                c.dense = I("dense", 0);
                c.min_len = (uint32_t)I("min_len", 0); c.max_len = (uint32_t)I("max_len", 0);
                c.off_width = (int)I("off_width", 0); c.dict_size = (uint32_t)I("dict_size", 0);
                t.cols.push_back(std::move(c));
            }
        }
    }
};

}  // namespace lean
