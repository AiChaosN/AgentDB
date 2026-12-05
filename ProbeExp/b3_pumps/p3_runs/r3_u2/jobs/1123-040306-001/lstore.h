// lstore.h -- lean variant of the published store.h (same layout/semantics, see CATALOG.md).
// Differences: meta.txt is parsed without iostreams, and only the files of the columns the query names are mmapped
// (zone maps only on request). Facts are read exactly as store.h reads them.
#pragma once
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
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
    uint64_t operator[](size_t i) const { return (uint64_t)i; }
};

struct Column {
    std::string name;
    Kind kind = Kind::Int;
    Enc enc = Enc::For;
    uint64_t rows = 0;
    int width = 0;
    int64_t base = 0, min = 0, max = 0, ndv = -1;
    bool sorted = false, strict = false, unique = false, dense = false;
    uint32_t min_len = 0, max_len = 0;
    bool ascii = false;
    int off_width = 0;
    uint32_t dict_size = 0;
    bool mapped = false;
    const void* data = nullptr;
    const int64_t* zmap = nullptr;
    const void* off = nullptr;
    const char* bytes = nullptr;
    const uint32_t* dict_off = nullptr;
    const char* dict_bytes = nullptr;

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
            default: throw std::runtime_error("visit(): column " + name + " is not numeric");
        }
    }
    template <class F> decltype(auto) visit_codes(F&& f) const {
        if (enc == Enc::Char1) return f((const uint8_t*)data);
        if (enc != Enc::Dict) throw std::runtime_error("visit_codes(): column " + name + " is not dict/char1");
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
            default: throw std::runtime_error("str(): column " + name + " is not a string");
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
    const Column& col(std::string_view n) const {
        for (auto& c : cols) if (c.name == n) return c;
        throw std::runtime_error("no column " + std::string(n) + " in table " + name);
    }
};

// A column the query needs: "table.col", plus whether its zone map is wanted.
struct Need { const char* table; const char* col; bool zmap; };

class Store {
  public:
    std::vector<Table> tables;
    const Table& table(std::string_view n) const {
        for (auto& t : tables) if (t.name == n) return t;
        throw std::runtime_error("no table " + std::string(n));
    }
    static Store open(const std::string& dir, const std::vector<Need>& needs) {
        Store s;
        s.load(dir, needs);
        return s;
    }
    Store() = default;
    Store(Store&& o) noexcept : tables(std::move(o.tables)), maps_(std::move(o.maps_)) { o.maps_.clear(); }
    ~Store() { for (auto& m : maps_) munmap(m.first, m.second); }

  private:
    std::vector<std::pair<void*, size_t>> maps_;

    const void* map_file(const std::string& path, size_t min_bytes) {
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) throw std::runtime_error("cannot open " + path);
        struct stat st;
        if (fstat(fd, &st) != 0) { ::close(fd); throw std::runtime_error("cannot stat " + path); }
        size_t n = (size_t)st.st_size;
        if (n < min_bytes) { ::close(fd); throw std::runtime_error("file too short: " + path); }
        if (n == 0) { ::close(fd); return nullptr; }
        void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
        ::close(fd);
        if (p == MAP_FAILED) throw std::runtime_error("mmap failed: " + path);
        maps_.emplace_back(p, n);
        return p;
    }

    static int64_t num(std::string_view v) {
        if (v.empty()) return 0;
        bool neg = v[0] == '-';
        size_t i = neg ? 1 : 0;
        uint64_t x = 0;
        for (; i < v.size(); i++) {
            if (v[i] < '0' || v[i] > '9') throw std::runtime_error("bad number in meta.txt");
            x = x * 10 + (uint64_t)(v[i] - '0');
        }
        return neg ? -(int64_t)x : (int64_t)x;
    }

    void load(const std::string& dir, const std::vector<Need>& needs) {
        std::string path = dir + "/meta.txt";
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) throw std::runtime_error("cannot open " + path);
        std::string text;
        char buf[65536];
        ssize_t r;
        while ((r = ::read(fd, buf, sizeof buf)) > 0) text.append(buf, (size_t)r);
        ::close(fd);

        size_t pos = 0;
        while (pos < text.size()) {
            size_t eol = text.find('\n', pos);
            if (eol == std::string::npos) eol = text.size();
            std::string_view line(text.data() + pos, eol - pos);
            pos = eol + 1;
            if (line.empty() || line[0] == '#') continue;
            // tokens
            std::vector<std::pair<std::string_view, std::string_view>> kv;
            std::string_view what;
            size_t i = 0;
            bool first = true;
            while (i < line.size()) {
                while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
                size_t j = i;
                while (j < line.size() && line[j] != ' ' && line[j] != '\t' && line[j] != '\r') j++;
                if (j > i) {
                    std::string_view tok = line.substr(i, j - i);
                    if (first) { what = tok; first = false; }
                    else {
                        size_t e = tok.find('=');
                        if (e != std::string_view::npos) kv.emplace_back(tok.substr(0, e), tok.substr(e + 1));
                    }
                }
                i = j;
            }
            auto get = [&](std::string_view k) -> std::string_view {
                for (auto& p : kv) if (p.first == k) return p.second;
                return std::string_view();
            };
            auto I = [&](std::string_view k, int64_t def) -> int64_t {
                std::string_view v = get(k);
                return v.empty() ? def : num(v);
            };
            if (what == "table") {
                Table t;
                t.name = std::string(get("name"));
                t.rows = (uint64_t)I("rows", 0);
                t.block_rows = (uint64_t)I("block_rows", 65536);
                t.nblocks = (uint64_t)I("nblocks", 0);
                tables.push_back(std::move(t));
            } else if (what == "col") {
                if (tables.empty()) throw std::runtime_error("meta.txt: col before table");
                Table& t = tables.back();
                Column c;
                c.name = std::string(get("name"));
                c.rows = t.rows;
                std::string_view k = get("kind"), e = get("enc");
                c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                       : k == "string" ? Kind::String : Kind::Char1;
                c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                      : e == "plain" ? Enc::Plain : Enc::Char1;
                c.width = (int)I("width", 0);
                c.base = I("base", 0); c.min = I("min", 0); c.max = I("max", 0); c.ndv = I("ndv", -1);
                c.sorted = I("sorted", 0); c.strict = I("strict", 0); c.unique = I("unique", 0); c.dense = I("dense", 0);
                c.min_len = (uint32_t)I("min_len", 0); c.max_len = (uint32_t)I("max_len", 0); c.ascii = I("ascii", 0);
                c.off_width = (int)I("off_width", 0); c.dict_size = (uint32_t)I("dict_size", 0);
                const Need* nd = nullptr;
                for (auto& n : needs) if (t.name == n.table && c.name == n.col) nd = &n;
                if (nd) {
                    std::string pre = dir + "/" + t.name + "/" + c.name;
                    if (c.enc == Enc::For) {
                        if (c.width != 1 && c.width != 2 && c.width != 4 && c.width != 8)
                            throw std::runtime_error("bad width for " + c.name);
                        c.data = map_file(pre + ".data", (size_t)c.rows * (size_t)c.width);
                    }
                    if (c.enc == Enc::Dict) {
                        if (c.width != 1 && c.width != 2) throw std::runtime_error("bad dict width for " + c.name);
                        c.data = map_file(pre + ".data", (size_t)c.rows * (size_t)c.width);
                        c.dict_off = (const uint32_t*)map_file(pre + ".dictoff", 4 * ((size_t)c.dict_size + 1));
                        c.dict_bytes = (const char*)map_file(pre + ".dictstr", 0);
                    }
                    if (c.enc == Enc::Char1) c.data = map_file(pre + ".data", (size_t)c.rows);
                    if (c.enc == Enc::Plain) {
                        c.off = map_file(pre + ".off", (size_t)(c.off_width == 4 ? 4 : 8) * ((size_t)c.rows + 1));
                        c.bytes = (const char*)map_file(pre + ".str", 0);
                    }
                    if (nd->zmap && c.is_numeric()) c.zmap = (const int64_t*)map_file(pre + ".zmap", 16 * (size_t)t.nblocks);
                    c.mapped = true;
                }
                t.cols.push_back(std::move(c));
            }
        }
        for (auto& n : needs) {
            const Column& c = table(n.table).col(n.col);
            if (!c.mapped) throw std::runtime_error("column not mapped");
        }
    }
};

}  // namespace lean
