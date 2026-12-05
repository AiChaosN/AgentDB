// dump.cpp -- ./dump <store_dir> <table> : prints the table in the raw .tbl spelling (DATA.md), store row order.
#include "store.h"

#include <algorithm>
#include <atomic>
#include <thread>
#include <unordered_map>

using namespace std;

static inline char* put_u64(char* o, uint64_t v) {
    char tmp[24]; int k = 0;
    do { tmp[k++] = char('0' + v % 10); v /= 10; } while (v);
    while (k) *o++ = tmp[--k];
    return o;
}
static inline char* put_i64(char* o, int64_t v) {
    if (v < 0) { *o++ = '-'; return put_u64(o, 0 - (uint64_t)v); }
    return put_u64(o, (uint64_t)v);
}
static inline char* put_dec(char* o, int64_t v) {
    uint64_t u = (uint64_t)v;
    if (v < 0) { *o++ = '-'; u = 0 - u; }
    o = put_u64(o, u / 100);
    unsigned f = (unsigned)(u % 100);
    *o++ = '.'; *o++ = char('0' + f / 10); *o++ = char('0' + f % 10);
    return o;
}

static void write_all(const char* p, size_t n) {
    while (n) {
        ssize_t w = ::write(1, p, n);
        if (w < 0) { if (errno == EINTR) continue; perror("dump: write"); exit(1); }
        p += w; n -= (size_t)w;
    }
}

int main(int argc, char** argv) {
    if (argc != 3) { fprintf(stderr, "usage: %s <store_dir> <table>\n", argv[0]); return 2; }
    adb::Store st(argv[1]);
    const adb::Table& t = st.table(argv[2]);
    vector<const adb::Column*> cols;
    for (auto& c : t.columns) if (c->kind == "col") cols.push_back(c.get());
    const int64_t n = t.rows;
    const int nc = (int)cols.size();
    // pre-formatted dates for compact date ranges
    vector<vector<char>> dtab(nc);
    for (int k = 0; k < nc; k++) {
        auto* c = cols[k];
        if (c->sql == adb::Sql::Date && n && c->max - c->min < (1 << 22)) {
            dtab[k].resize((size_t)(c->max - c->min + 1) * 10);
            for (int64_t d = c->min; d <= c->max; d++) adb::format_date((int32_t)d, &dtab[k][(size_t)(d - c->min) * 10]);
        }
    }
    // exceptions: (col, row) -> raw spelling
    vector<unordered_map<int64_t, string>> exc(nc);
    bool any_exc = false;
    for (int k = 0; k < nc; k++) {
        auto it = t.exceptions.find(cols[k]->name);
        if (it != t.exceptions.end()) for (auto& [r, s] : it->second) { exc[k][r] = s; any_exc = true; }
    }
    int nt = (int)min<unsigned>(32, max(1u, thread::hardware_concurrency()));
    const int64_t SEG = 32768;
    int64_t nseg = (n + SEG - 1) / SEG;
    vector<string> buf(nt);
    for (int64_t w0 = 0; w0 < nseg; w0 += nt) {
        int64_t w1 = min(nseg, w0 + nt);
        vector<thread> th;
        for (int64_t s = w0; s < w1; s++) {
            th.emplace_back([&, s]() {
                string& out = buf[s - w0];
                int64_t r0 = s * SEG, r1 = min(n, r0 + SEG);
                size_t cap = 0;
                for (auto* c : cols) cap += (size_t)(c->max_len > 0 ? c->max_len : 24) + 1;
                out.resize((size_t)(r1 - r0) * cap + 64);
                char* o = &out[0];
                for (int64_t r = r0; r < r1; r++) {
                    for (int k = 0; k < nc; k++) {
                        const adb::Column& c = *cols[k];
                        if (any_exc && !exc[k].empty()) {
                            auto it = exc[k].find(r);
                            if (it != exc[k].end()) { memcpy(o, it->second.data(), it->second.size()); o += it->second.size(); *o++ = (k == nc - 1) ? '\n' : '|'; continue; }
                        }
                        switch (c.sql) {
                            case adb::Sql::Integer: case adb::Sql::Bigint: o = put_i64(o, c.get(r)); break;
                            case adb::Sql::Decimal: o = put_dec(o, c.get(r)); break;
                            case adb::Sql::Date: {
                                int64_t d = c.get(r);
                                if (!dtab[k].empty()) memcpy(o, &dtab[k][(size_t)(d - c.min) * 10], 10); else adb::format_date((int32_t)d, o);
                                o += 10; break;
                            }
                            default: { string_view v = c.str(r); memcpy(o, v.data(), v.size()); o += v.size(); break; }
                        }
                        *o++ = (k == nc - 1) ? '\n' : '|';
                    }
                }
                out.resize((size_t)(o - &out[0]));
            });
        }
        for (auto& x : th) x.join();
        for (int64_t s = w0; s < w1; s++) write_all(buf[s - w0].data(), buf[s - w0].size());
    }
    return 0;
}
