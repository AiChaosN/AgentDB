// Example query program against the store (see CATALOG.md §8).
//   SELECT s_region, count(*), sum(r_flow), avg(r_power)
//   FROM reading JOIN pump ON r_pump = p_id JOIN site ON p_site = s_id
//   WHERE r_day BETWEEN DATE '2024-03-01' AND DATE '2024-03-31' AND r_note LIKE '%valve%' AND r_state = 'R'
//   GROUP BY s_region ORDER BY s_region;
// Build: g++ -O3 -march=native -std=c++17 -pthread -I.. example_query.cpp -o example_query
#include "store.h"
#include <map>
using namespace agentdb;

int main(int argc, char** argv) {
    Store st = Store::open(argc > 1 ? argv[1] : "store_s1");
    const int T = 32;
    const Table& R = st.table("reading");
    const Table& P = st.table("pump");
    const Table& S = st.table("site");
    const Column& r_pump = R.col("r_pump"); const Column& r_day = R.col("r_day");
    const Column& r_flow = R.col("r_flow"); const Column& r_power = R.col("r_power");
    const Column& r_state = R.col("r_state"); const Column& r_note = R.col("r_note");
    const Column& p_id = P.col("p_id"); const Column& p_site = P.col("p_site");
    const Column& s_id = S.col("s_id"); const Column& s_region = S.col("s_region");

    // 1. date range -> row range (fast path only when the fact holds on this store)
    const int64_t d0 = date("2024-03-01"), d1 = date("2024-03-31");
    uint64_t lo = 0, hi = R.rows;
    if (r_day.sorted) { lo = r_day.lower_bound_row(d0); hi = r_day.upper_bound_row(d1); }

    // 2. dimension lookup: pump row -> region code (dense keys => array index; else hash map fallback)
    if (!p_id.dense || !s_id.dense || s_region.enc != Enc::Dict) { fprintf(stderr, "slow path not shown\n"); return 1; }
    std::vector<uint16_t> region_of_pump(P.rows);
    for (uint64_t i = 0; i < P.rows; i++) region_of_pump[i] = (uint16_t)s_region.code((uint64_t)(p_site.get(i) - s_id.base));

    // 3. LIKE on a dictionary column: evaluate once per dictionary entry
    std::vector<uint8_t> note_ok;
    if (r_note.enc == Enc::Dict)
        for (uint32_t c = 0; c < r_note.dict_size; c++) note_ok.push_back(r_note.dict_entry(c).find("valve") != std::string_view::npos);

    // 4. parallel scan over row range, split into chunks; per-thread aggregates
    const uint32_t G = s_region.dict_size;
    struct Agg { std::vector<int64_t> cnt, flow, power; };
    std::vector<Agg> agg(T, Agg{std::vector<int64_t>(G), std::vector<int64_t>(G), std::vector<int64_t>(G)});
    const uint64_t CH = 65536, nch = (hi - lo + CH - 1) / CH;
    parallel_for(nch, T, [&](size_t ch, int tid) {
        uint64_t b = lo + ch * CH, e = std::min(hi, b + CH);
        Agg& a = agg[tid];
        const uint8_t* st8 = (const uint8_t*)r_state.data;
        r_pump.visit([&](auto pump) { r_flow.visit([&](auto flow) { r_power.visit([&](auto power) {
          r_note.visit_codes([&](auto note) {
            for (uint64_t i = b; i < e; i++) {
                if (st8[i] != 'R' || !note_ok[note[i]]) continue;
                uint16_t g = region_of_pump[(uint64_t)(r_pump.base + (int64_t)pump[i] - p_id.base)];
                a.cnt[g]++; a.flow[g] += r_flow.base + (int64_t)flow[i]; a.power[g] += r_power.base + (int64_t)power[i];
            }
          }); }); }); });
    });
    // (r_day.sorted is guaranteed by the sort key; otherwise the day would be tested per row)
    for (uint32_t g = 0; g < G; g++) {
        int64_t c = 0, f = 0, p = 0;
        for (auto& a : agg) { c += a.cnt[g]; f += a.flow[g]; p += a.power[g]; }
        if (!c) continue;
        char buf[32]; *format_decimal(f, buf) = 0;
        printf("%.*s|%lld|%s|%.4f\n", (int)s_region.dict_entry(g).size(), s_region.dict_entry(g).data(), (long long)c, buf, (double)p / c);
    }
}
