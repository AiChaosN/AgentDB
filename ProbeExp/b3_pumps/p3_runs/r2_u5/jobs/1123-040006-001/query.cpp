// U5: readings whose note contains $1, since day $2, grouped by split_part(p_fw,'.',1):
//     count(*), count(DISTINCT r_pump), avg(r_pressure); ORDER BY n DESC, fw_major.
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cstring>
#include <string>
#include <unordered_map>

using namespace agentdb;

static void path(const char* fact, bool fast) { fprintf(stderr, "PATH %s=%s\n", fact, fast ? "fast" : "general"); }

static bool parse_date(const std::string& s, int64_t& out) {
    // YYYY-MM-DD (also tolerates 1-2 digit month/day)
    int y = 0, m = 0, d = 0;
    if (sscanf(s.c_str(), "%d-%d-%d", &y, &m, &d) != 3) return false;
    if (m < 1 || m > 12 || d < 1 || d > 31) return false;
    out = days_from_civil(y, (unsigned)m, (unsigned)d);
    return true;
}

static inline bool contains(std::string_view hay, std::string_view needle) {
    if (needle.empty()) return true;
    if (needle.size() > hay.size()) return false;
    return memmem(hay.data(), hay.size(), needle.data(), needle.size()) != nullptr;
}

struct alignas(64) Agg {
    std::vector<int64_t> cnt, sum;  // per group: count, sum of stored pressure
};

int main(int argc, char** argv) {
    if (argc < 5) { fprintf(stderr, "usage: %s <store_dir> <num_threads> <text> <since>\n", argv[0]); return 2; }
    const std::string dir = argv[1];
    int T = std::max(1, atoi(argv[2]));
    const std::string needle = argv[3];
    int64_t since;
    if (!parse_date(argv[4], since)) { fprintf(stderr, "bad date %s\n", argv[4]); return 2; }

    Store st = Store::open(dir);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_pump = R.col("r_pump"), &r_day = R.col("r_day"), &r_note = R.col("r_note"),
                 &r_pressure = R.col("r_pressure");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---------------- pump side: fw_major group per pump slot ----------------
    // group strings, sorted (memcmp order) so that group id order == fw_major order
    std::vector<std::string> gname;
    std::vector<uint32_t> gid_of_prow(P.rows);
    {
        std::unordered_map<std::string_view, uint32_t> tmp;
        auto major = [](std::string_view s) { size_t k = s.find('.'); return k == std::string_view::npos ? s : s.substr(0, k); };
        std::vector<std::string_view> names;
        auto idof = [&](std::string_view m) -> uint32_t {
            auto it = tmp.find(m);
            if (it != tmp.end()) return it->second;
            uint32_t id = (uint32_t)names.size();
            tmp.emplace(m, id); names.push_back(m);
            return id;
        };
        bool fwdict = p_fw.enc == Enc::Dict;
        path("p_fw_dict", fwdict);
        if (fwdict) {
            std::vector<uint32_t> of_code(p_fw.dict_size);
            for (uint32_t c = 0; c < p_fw.dict_size; c++) of_code[c] = idof(major(p_fw.dict_entry(c)));
            p_fw.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) gid_of_prow[i] = of_code[codes[i]]; });
        } else {
            for (uint64_t i = 0; i < P.rows; i++) gid_of_prow[i] = idof(major(p_fw.str(i)));
        }
        // renumber in sorted order
        std::vector<uint32_t> ord(names.size());
        for (uint32_t i = 0; i < ord.size(); i++) ord[i] = i;
        std::sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) { return names[a] < names[b]; });
        std::vector<uint32_t> rank(names.size());
        for (uint32_t i = 0; i < ord.size(); i++) rank[ord[i]] = i;
        gname.resize(names.size());
        for (uint32_t i = 0; i < ord.size(); i++) gname[i] = std::string(names[ord[i]]);
        for (auto& g : gid_of_prow) g = rank[g];
    }
    const uint32_t G = (uint32_t)gname.size();

    // ---------------- note predicate ----------------
    bool note_dict = r_note.enc == Enc::Dict;
    path("r_note_dict", note_dict);
    std::vector<uint8_t> note_ok;
    bool all_ok = needle.empty(), none_ok = false;
    if (note_dict) {
        note_ok.resize(std::max<uint32_t>(r_note.dict_size, 1));
        bool any = false, all = true;
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            note_ok[c] = contains(r_note.dict_entry(c), needle);
            any |= note_ok[c]; all &= note_ok[c];
        }
        all_ok = all; none_ok = !any;
    } else if (!needle.empty() && r_note.max_len < needle.size()) {
        none_ok = true;
    }

    // ---------------- row range from r_day ----------------
    bool day_sorted = r_day.sorted;
    path("r_day_sorted", day_sorted);
    uint64_t lo = 0, hi = R.rows;
    if (day_sorted) lo = r_day.lower_bound_row(since);
    if (since > r_day.max) lo = hi;  // nothing qualifies
    const bool need_day_filter = !day_sorted && since > r_day.min;
    if (none_ok) lo = hi;

    // ---------------- pump key -> slot ----------------
    // slot space: gid_slot[slot], seen[slot]
    enum Mode { DENSE, RANGE, HASH } mode;
    std::vector<uint32_t> gid_slot;
    std::unordered_map<int64_t, uint32_t> key2row;
    int64_t koff = 0;  // dense/range: slot = r_pump_logical - koff
    if (p_id.dense) {
        mode = DENSE; koff = p_id.base;
        gid_slot = std::move(gid_of_prow);
    } else if (P.rows > 0 && (uint64_t)(p_id.max - p_id.min) < std::max<uint64_t>(4 * P.rows, 1u << 22)) {
        mode = RANGE; koff = p_id.min;
        gid_slot.assign((size_t)(p_id.max - p_id.min + 1), UINT32_MAX);
        for (uint64_t i = 0; i < P.rows; i++) gid_slot[(size_t)(p_id.get(i) - koff)] = gid_of_prow[i];
    } else {
        mode = HASH;
        key2row.reserve(P.rows * 2);
        for (uint64_t i = 0; i < P.rows; i++) key2row.emplace(p_id.get(i), (uint32_t)i);
        gid_slot = std::move(gid_of_prow);
    }
    path("p_id_dense", mode == DENSE);
    const size_t S = gid_slot.size();
    std::vector<uint8_t> seen(S + 1, 0);

    // ---------------- scan ----------------
    const uint64_t CH = 16384;
    const uint64_t nrows = hi > lo ? hi - lo : 0;
    const uint64_t nch = (nrows + CH - 1) / CH;
    T = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(nch, 1));
    std::vector<Agg> aggs(T);

    std::atomic<int> err{0};
    auto run = [&](auto pump, auto press, auto note, auto day, auto slot_of) {
        parallel_for(nch, T, [&](size_t ch, int tid) {
            Agg& A = aggs[tid];
            if (A.cnt.empty()) { A.cnt.assign(G, 0); A.sum.assign(G, 0); }
            int64_t* __restrict cnt = A.cnt.data();
            int64_t* __restrict sum = A.sum.data();
            const uint32_t* gs = gid_slot.data();
            uint8_t* sn = seen.data();
            uint64_t b = lo + ch * CH, e = std::min(hi, b + CH);
            uint32_t sel[CH];
            uint32_t n = 0;
            const uint8_t* ok = note_ok.data();
            const int64_t dlim = since - r_day.base;  // stored-domain bound (dlim may be <0)
            for (uint64_t i = b; i < e; i++) {
                bool m = true;
                if constexpr (!std::is_same_v<decltype(note), std::nullptr_t>) m = ok[note[i]];
                if constexpr (!std::is_same_v<decltype(day), std::nullptr_t>) m = m && ((int64_t)day[i] >= dlim);
                sel[n] = (uint32_t)(i - b);
                n += m;
            }
            for (uint32_t k = 0; k < n; k++) {
                uint64_t i = b + sel[k];
                size_t s = slot_of((int64_t)pump[i]);
                uint32_t g = gs[s];
                if (__builtin_expect(g >= G, 0)) { err = 1; continue; }
                if (!__atomic_load_n(&sn[s], __ATOMIC_RELAXED)) __atomic_store_n(&sn[s], 1, __ATOMIC_RELAXED);
                cnt[g]++;
                sum[g] += (int64_t)press[i];
            }
        });
    };
    auto with_slot = [&](auto pump, auto press, auto note, auto day) {
        const int64_t rb = r_pump.base;
        if (mode == DENSE || mode == RANGE) {
            const int64_t off = rb - koff;
            const uint64_t lim = S;
            run(pump, press, note, day, [off, lim, &err](int64_t v) -> size_t {
                uint64_t s = (uint64_t)(v + off);
                if (__builtin_expect(s >= lim, 0)) { err = 1; return lim; }
                return (size_t)s;
            });
        } else {
            const size_t lim = S;
            run(pump, press, note, day, [&key2row, rb, lim, &err](int64_t v) -> size_t {
                auto it = key2row.find(rb + v);
                if (it == key2row.end()) { err = 1; return lim; }
                return it->second;
            });
        }
    };
    // gid_slot needs a sentinel entry for out-of-range slots
    gid_slot.push_back(UINT32_MAX);

    if (nrows > 0) {
        if (note_dict && !all_ok) {
            r_pump.visit([&](auto pump) { r_pressure.visit([&](auto press) { r_note.visit_codes([&](auto note) {
                if (need_day_filter) r_day.visit([&](auto day) { with_slot(pump, press, note, day); });
                else with_slot(pump, press, note, nullptr);
            }); }); });
        } else if (all_ok) {
            r_pump.visit([&](auto pump) { r_pressure.visit([&](auto press) {
                if (need_day_filter) r_day.visit([&](auto day) { with_slot(pump, press, nullptr, day); });
                else with_slot(pump, press, nullptr, nullptr);
            }); });
        } else {
            // Plain-encoded notes: evaluate contains() per row into a byte mask, then use it like codes.
            std::vector<uint8_t> mask(R.rows - lo);  // index (i - lo)
            note_ok.assign(2, 0); note_ok[1] = 1;
            r_note.visit_offsets([&](auto off) {
                parallel_for(nch, T, [&](size_t ch, int) {
                    uint64_t b = lo + ch * CH, e = std::min(hi, b + CH);
                    for (uint64_t i = b; i < e; i++)
                        mask[i - lo] = contains(std::string_view(r_note.bytes + off[i], off[i + 1] - off[i]), needle);
                });
            });
            const uint8_t* mk = mask.data() - lo;
            r_pump.visit([&](auto pump) { r_pressure.visit([&](auto press) {
                if (need_day_filter) r_day.visit([&](auto day) { with_slot(pump, press, mk, day); });
                else with_slot(pump, press, mk, nullptr);
            }); });
        }
    }
    if (err) { fprintf(stderr, "ASSUMPTION VIOLATED: r_pump value without matching p_id (FK contract)\n"); return 3; }

    // ---------------- merge ----------------
    std::vector<int64_t> cnt(G, 0), sum(G, 0), pumps(G, 0);
    for (auto& A : aggs)
        if (!A.cnt.empty())
            for (uint32_t g = 0; g < G; g++) { cnt[g] += A.cnt[g]; sum[g] += A.sum[g]; }
    for (size_t s = 0; s < S; s++)
        if (seen[s]) pumps[gid_slot[s]]++;
    std::vector<uint32_t> out;
    for (uint32_t g = 0; g < G; g++) if (cnt[g] > 0) out.push_back(g);
    std::sort(out.begin(), out.end(), [&](uint32_t a, uint32_t b) { return cnt[a] != cnt[b] ? cnt[a] > cnt[b] : a < b; });

    std::string o;
    char buf[64];
    for (uint32_t g : out) {
        o += gname[g]; o += '|';
        o.append(buf, format_int(cnt[g], buf)); o += '|';
        o.append(buf, format_int(pumps[g], buf)); o += '|';
        int64_t s = sum[g] + r_pressure.base * cnt[g];       // cents
        double avg = (double)s / ((double)cnt[g] * 100.0);   // DuckDB: double(sum) / (count * 10^scale)
        auto r = std::to_chars(buf, buf + sizeof buf, avg);
        o.append(buf, r.ptr); o += '\n';
    }
    fwrite(o.data(), 1, o.size(), stdout);
    return 0;
}
