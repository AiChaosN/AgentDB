// Minimal store opener for this query: parses meta.txt without iostreams and maps only the files of the
// columns selected by want(). Mappings are never released (the program ends with _exit).
#pragma once
#include "store_lazy.h"
#include <string_view>
namespace mini {
using namespace agentdb;
static const void* map_file(const std::string& path) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) { fprintf(stderr, "cannot open %s\n", path.c_str()); _exit(2); }
    struct stat st; fstat(fd, &st);
    size_t n = (size_t)st.st_size;
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) { fprintf(stderr, "mmap failed %s\n", path.c_str()); _exit(2); }
    return p;
}
static int64_t to_i64(std::string_view v) {
    bool neg = false; size_t i = 0; int64_t x = 0;
    if (i < v.size() && (v[i] == '-' || v[i] == '+')) { neg = v[i] == '-'; i++; }
    for (; i < v.size() && v[i] >= '0' && v[i] <= '9'; i++) x = x * 10 + (v[i] - '0');
    return neg ? -x : x;
}
struct KV { std::string_view k[40], v[40]; int n = 0;
    std::string_view get(std::string_view key) const { for (int i = 0; i < n; i++) if (k[i] == key) return v[i]; return {}; }
    bool has(std::string_view key) const { for (int i = 0; i < n; i++) if (k[i] == key) return true; return false; }
    int64_t I(std::string_view key, int64_t def = 0) const { for (int i = 0; i < n; i++) if (k[i] == key) return to_i64(v[i]); return def; }
};
// tables: output vector, filled with every table (columns not wanted get metadata only)
template <class Want>
static void open(const std::string& dir, std::vector<Table>& tables, Want want) {
    std::string mp = dir + "/meta.txt";
    int fd = ::open(mp.c_str(), O_RDONLY);
    if (fd < 0) { fprintf(stderr, "cannot open %s\n", mp.c_str()); _exit(2); }
    std::string txt; char buf[65536]; ssize_t r;
    while ((r = ::read(fd, buf, sizeof buf)) > 0) txt.append(buf, (size_t)r);
    ::close(fd);
    tables.reserve(16);
    size_t pos = 0;
    while (pos < txt.size()) {
        size_t eol = txt.find('\n', pos); if (eol == std::string::npos) eol = txt.size();
        std::string_view line(txt.data() + pos, eol - pos); pos = eol + 1;
        if (line.empty() || line[0] == '#') continue;
        KV kv; std::string_view what; bool first = true;
        size_t i = 0;
        while (i < line.size()) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t' || line[i] == '\r')) i++;
            size_t j = i; while (j < line.size() && line[j] != ' ' && line[j] != '\t' && line[j] != '\r') j++;
            if (j > i) {
                std::string_view tok = line.substr(i, j - i);
                if (first) { what = tok; first = false; }
                else { size_t e = tok.find('='); if (e != std::string_view::npos && kv.n < 40) { kv.k[kv.n] = tok.substr(0, e); kv.v[kv.n] = tok.substr(e + 1); kv.n++; } }
            }
            i = j;
        }
        if (what == "table") {
            Table t; t.name = std::string(kv.get("name")); t.rows = (uint64_t)kv.I("rows");
            t.block_rows = (uint64_t)kv.I("block_rows", 65536); t.nblocks = (uint64_t)kv.I("nblocks");
            std::string_view sk = kv.get("sort_key"); std::string cur;
            for (char ch : sk) { if (ch == ',') { t.sort_key.push_back(cur); cur.clear(); } else cur += ch; }
            if (!cur.empty()) t.sort_key.push_back(cur);
            tables.push_back(std::move(t));
        } else if (what == "col") {
            if (tables.empty()) { fprintf(stderr, "bad meta.txt\n"); _exit(2); }
            Table& t = tables.back();
            Column c;
            c.table = t.name; c.name = std::string(kv.get("name")); c.type = std::string(kv.get("type"));
            c.rows = t.rows; c.nblocks = t.nblocks; c.block_rows = t.block_rows;
            std::string_view k = kv.get("kind"), e = kv.get("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)kv.I("width");
            c.base = kv.I("base"); c.min = kv.I("min"); c.max = kv.I("max"); c.ndv = kv.I("ndv", -1);
            c.sorted = kv.I("sorted"); c.strict = kv.I("strict"); c.unique = kv.I("unique"); c.dense = kv.I("dense");
            c.min_len = (uint32_t)kv.I("min_len"); c.max_len = (uint32_t)kv.I("max_len"); c.ascii = kv.I("ascii");
            c.off_width = (int)kv.I("off_width"); c.dict_size = (uint32_t)kv.I("dict_size");
            if (want(t.name, c.name)) {
                std::string pre = dir + "/" + t.name + "/" + c.name;
                if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) c.data = map_file(pre + ".data");
                if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
                if (c.enc == Enc::Dict) { c.dict_off = (const uint32_t*)map_file(pre + ".dictoff"); c.dict_bytes = (const char*)map_file(pre + ".dictstr"); }
                if (c.enc == Enc::Dict || c.enc == Enc::Char1) c.counts = (const uint64_t*)map_file(pre + ".cnt");
            }
            t.cols.push_back(std::move(c));
        }
    }
}
static const Table& table(const std::vector<Table>& ts, std::string_view n) {
    for (auto& t : ts) if (t.name == n) return t;
    fprintf(stderr, "no table %.*s\n", (int)n.size(), n.data()); _exit(2);
}
}  // namespace mini
