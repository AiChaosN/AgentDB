// dump.cpp -- prints one table of an AgentDB pump store in the raw .tbl spelling (rows in store order).
//   ./dump <store_dir> <table>
// Uses only store.h (it doubles as a test of the reader library).
#include "store.h"

using namespace agentdb;

int main(int argc, char** argv) {
    if (argc != 3) { fprintf(stderr, "usage: %s <store_dir> <table>\n", argv[0]); return 2; }
    try {
        Store st = Store::open(argv[1]);
        const Table& t = st.table(argv[2]);
        const int nc = (int)t.cols.size();
        unsigned hw = std::thread::hardware_concurrency();
        const int T = (int)std::max(1u, std::min(16u, hw ? hw : 1u));
        const uint64_t nb = t.nblocks;
        size_t rowmax = 256;  // longest canonical row is < 200 bytes; raw exception spellings may be longer
        for (auto& c : t.cols) {
            size_t m = 0;
            for (auto& e : c.exceptions) m = std::max(m, e.second.size());
            rowmax += m;
        }
        // process blocks in waves of W, each block formatted by one thread, written in order
        const size_t W = (size_t)T * 2;
        std::vector<std::string> out(W);
        for (uint64_t b0 = 0; b0 < nb; b0 += W) {
            size_t n = (size_t)std::min<uint64_t>(W, nb - b0);
            parallel_for(n, T, [&](size_t j, int) {
                uint64_t b = b0 + j;
                uint64_t lo = t.block_begin(b), hi = t.block_end(b);
                std::string& s = out[j];
                s.resize((hi - lo) * rowmax);
                char* o = s.data();
                // cursors into each column's (sorted) spelling-exception list
                std::vector<size_t> ex(nc);
                for (int c = 0; c < nc; c++) {
                    auto& e = t.cols[c].exceptions;
                    ex[c] = (size_t)(std::lower_bound(e.begin(), e.end(), std::make_pair(lo, std::string())) - e.begin());
                }
                for (uint64_t r = lo; r < hi; r++) {
                    for (int c = 0; c < nc; c++) {
                        const Column& col = t.cols[c];
                        if (c) *o++ = '|';
                        if (ex[c] < col.exceptions.size() && col.exceptions[ex[c]].first == r) {
                            const std::string& raw = col.exceptions[ex[c]++].second;
                            memcpy(o, raw.data(), raw.size());
                            o += raw.size();
                            continue;
                        }
                        switch (col.kind) {
                            case Kind::Int: o = format_int(col.get(r), o); break;
                            case Kind::Decimal: o = format_decimal(col.get(r), o); break;
                            case Kind::Date: o = format_date(col.get(r), o); break;
                            case Kind::Char1: *o++ = ((const char*)col.data)[r]; break;
                            case Kind::String: {
                                std::string_view v = col.str(r);
                                memcpy(o, v.data(), v.size());
                                o += v.size();
                                break;
                            }
                        }
                    }
                    *o++ = '\n';
                }
                s.resize((size_t)(o - s.data()));
            });
            for (size_t j = 0; j < n; j++)
                if (fwrite(out[j].data(), 1, out[j].size(), stdout) != out[j].size()) return 1;
        }
        fflush(stdout);
    } catch (const std::exception& e) {
        fprintf(stderr, "dump: %s\n", e.what());
        return 1;
    }
    return 0;
}
