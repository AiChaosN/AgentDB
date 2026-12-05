// q18.cpp -- TPC-H Q18 (large volume customer) on an AgentDB store.
// Plan: per orders row, sum l_quantity over its lineitems (CSR li_offsets when the store facts allow it,
// otherwise a generic pass over l_orderkey_row); keep orders with sum > 300; join customer via o_custkey_row;
// sort by o_totalprice DESC, o_orderdate ASC; print the first 100.
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"

#include <algorithm>
#include <atomic>
#include <string>
#include <thread>
#include <vector>

typedef __int128 i128;

struct Cand { int64_t orow; i128 qsum; };

[[noreturn]] static void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

static std::string fmt_i128(i128 v) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    char buf[64]; int p = 63; buf[p] = 0;
    do { buf[--p] = char('0' + (int)(u % 10)); u /= 10; } while (u);
    std::string s(buf + p);
    return neg ? "-" + s : s;
}
// value in hundredths -> plain decimal with 2 fractional digits
static std::string fmt_dec2(i128 v) {
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    unsigned __int128 ip = u / 100; int fp = (int)(u % 100);
    std::string s = fmt_i128((i128)ip);
    char f[4]; f[0] = '.'; f[1] = char('0' + fp / 10); f[2] = char('0' + fp % 10); f[3] = 0;
    return (neg ? "-" : "") + s + f;
}

template <class QT>
static void scan_csr(const QT* q, const int32_t* off, int64_t nord, int nthreads, std::vector<Cand>& out) {
    const int64_t CH = 16384;
    std::atomic<int64_t> next{0};
    std::vector<std::vector<Cand>> loc(nthreads);
    auto work = [&](int t) {
        auto& v = loc[t];
        for (;;) {
            int64_t b = next.fetch_add(CH);
            if (b >= nord) break;
            int64_t e = std::min(nord, b + CH);
            for (int64_t r = b; r < e; r++) {
                i128 s = 0;
                for (int64_t j = off[r]; j < off[r + 1]; j++) s += (int64_t)q[j];
                if (s > 30000) v.push_back({r, s});
            }
        }
    };
    std::vector<std::thread> th;
    for (int t = 1; t < nthreads; t++) th.emplace_back(work, t);
    work(0);
    for (auto& x : th) x.join();
    for (auto& v : loc) out.insert(out.end(), v.begin(), v.end());
}

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nthreads = std::max(1, std::atoi(argv[2]));
    adb::Store st(argv[1]);
    const adb::Table& C = st.table("customer");
    const adb::Table& O = st.table("orders");
    const adb::Table& L = st.table("lineitem");

    // Join semantics rely on unique primary keys (one order per l_orderkey, one customer per o_custkey).
    if (O.fact("pk") != "o_orderkey" || !O.fact_true("pk_unique")) violated("orders.o_orderkey not verified unique");
    if (C.fact("pk") != "c_custkey" || !C.fact_true("pk_unique")) violated("customer.c_custkey not verified unique");

    const adb::Column& lq = L.col("l_quantity");
    const adb::Column& ocr = O.col("o_custkey_row");
    if (ocr.width != 4) violated("o_custkey_row width != 4");
    const int64_t nord = O.rows;

    std::vector<Cand> cands;
    bool fast = O.fact_true("li_offsets") && L.fact_true("clustered_by_order") && O.has("li_offsets");
    if (fast) {
        const adb::Column& lo = O.col("li_offsets");
        fast = lo.width == 4 && lo.n == nord + 1;
        if (fast) {
            const int32_t* off = lo.data<int32_t>();
            fast = off[0] == 0 && off[nord] == L.rows;
        }
    }
    if (fast) {
        const int32_t* off = O.col("li_offsets").data<int32_t>();
        switch (lq.width) {
            case 1: scan_csr(lq.data<int8_t>(), off, nord, nthreads, cands); break;
            case 2: scan_csr(lq.data<int16_t>(), off, nord, nthreads, cands); break;
            case 4: scan_csr(lq.data<int32_t>(), off, nord, nthreads, cands); break;
            default: scan_csr(lq.data<int64_t>(), off, nord, nthreads, cands); break;
        }
    } else {
        // Generic path: group lineitem by its resolved order row (unresolved rows = -1 join nothing).
        const adb::Column& lor = L.col("l_orderkey_row");
        if (lor.width != 4) violated("l_orderkey_row width != 4");
        const int32_t* rid = lor.data<int32_t>();
        std::vector<i128> sums(nord, 0);
        std::vector<int64_t> buf(L.block_rows > 0 ? L.block_rows : 16384);
        const int64_t B = (int64_t)buf.size();
        for (int64_t b = 0; b < L.rows; b += B) {
            int64_t n = std::min(B, L.rows - b);
            lq.decode(b, n, buf.data());
            for (int64_t i = 0; i < n; i++) {
                int32_t r = rid[b + i];
                if (r >= 0 && r < nord) sums[r] += buf[i];
            }
        }
        for (int64_t r = 0; r < nord; r++) if (sums[r] > 30000) cands.push_back({r, sums[r]});
    }

    // Join customer (inner): drop orders whose customer is unresolved.
    const int32_t* crow = ocr.data<int32_t>();
    const adb::Column& otp = O.col("o_totalprice");
    const adb::Column& odt = O.col("o_orderdate");
    const adb::Column& okey = O.col("o_orderkey");
    struct Row { int64_t orow, crow; int64_t price, date, okey; i128 qsum; };
    std::vector<Row> rows;
    rows.reserve(cands.size());
    for (auto& c : cands) {
        int32_t cr = crow[c.orow];
        if (cr < 0 || cr >= C.rows) continue;
        rows.push_back({c.orow, cr, otp.get(c.orow), odt.get(c.orow), okey.get(c.orow), c.qsum});
    }
    std::sort(rows.begin(), rows.end(), [](const Row& a, const Row& b) {
        if (a.price != b.price) return a.price > b.price;
        if (a.date != b.date) return a.date < b.date;
        return a.okey < b.okey;
    });
    if (rows.size() > 100) rows.resize(100);

    const adb::Column& cname = C.col("c_name");
    const adb::Column& ckey = C.col("c_custkey");
    std::string out;
    for (auto& r : rows) {
        auto nm = cname.str(r.crow);
        out.append(nm.data(), nm.size());
        out += '|'; out += std::to_string(ckey.get(r.crow));
        out += '|'; out += std::to_string(r.okey);
        char d[11]; adb::format_date((int32_t)r.date, d); d[10] = 0;
        out += '|'; out += d;
        out += '|'; out += fmt_dec2(r.price);
        out += '|'; out += fmt_dec2(r.qsum);
        out += '\n';
    }
    std::fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
