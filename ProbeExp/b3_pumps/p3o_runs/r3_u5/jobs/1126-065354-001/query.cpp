#include "store.h"
#include <cstdio>
#include <cstring>
#include <string>
#include <map>
#include <unordered_map>
#include <vector>
#include <algorithm>
using namespace agentdb;

struct Local { std::vector<uint64_t> cnt; std::vector<int64_t> sum; std::vector<uint64_t> bits; };

static bool parse_date(const char* s, int64_t& out) {
    if (strlen(s) != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0,1,2,3,5,6,8,9}) if (s[i] < '0' || s[i] > '9') return false;
    out = date(s); return true;
}

int main(int argc, char** argv) {
    if (argc < 5) { fprintf(stderr, "usage: query <store> <threads> <text> <since>\n"); return 2; }
    int T = std::max(1, atoi(argv[2]));
    std::string needle = argv[3];
    int64_t since;
    if (!parse_date(argv[4], since)) { fprintf(stderr, "bad date\n"); return 2; }

    Store st = Store::open(argv[1]);
    const Table &R = st.table("reading"), &P = st.table("pump");
    const Column &r_day = R.col("r_day"), &r_pump = R.col("r_pump"), &r_note = R.col("r_note"),
                 &r_pres = R.col("r_pressure");
    const Column &p_id = P.col("p_id"), &p_fw = P.col("p_fw");

    // ---- groups: fw major per pump row ----
    std::map<std::string, uint32_t> gmap;
    std::vector<uint32_t> gid_of_prow(P.rows);
    auto major = [](std::string_view s) { size_t k = s.find('.'); return std::string(k == std::string_view::npos ? s : s.substr(0, k)); };
    if (p_fw.enc == Enc::Dict) {
        fprintf(stderr, "PATH p_fw_dict=fast\n");
        std::vector<uint32_t> gc(p_fw.dict_size);
        for (uint32_t c = 0; c < p_fw.dict_size; c++) {
            auto it = gmap.emplace(major(p_fw.dict_entry(c)), (uint32_t)gmap.size()).first;
            gc[c] = it->second;
        }
        p_fw.visit_codes([&](auto codes) { for (uint64_t i = 0; i < P.rows; i++) gid_of_prow[i] = gc[codes[i]]; });
    } else {
        fprintf(stderr, "PATH p_fw_dict=general\n");
        for (uint64_t i = 0; i < P.rows; i++) {
            auto it = gmap.emplace(major(p_fw.str(i)), (uint32_t)gmap.size()).first;
            gid_of_prow[i] = it->second;
        }
    }
    uint32_t G = gmap.size();

    // ---- row range ----
    uint64_t lo = 0, hi = R.rows;
    bool day_sorted = !R.sort_key.empty() && R.sort_key[0] == "r_day" && r_day.sorted;
    if (day_sorted) {
        fprintf(stderr, "PATH r_day_sorted=fast\n");
        lo = r_day.lower_bound_row(since);
    } else fprintf(stderr, "PATH r_day_sorted=general\n");

    // ---- note filter ----
    int note_mode; // 0: all match, 1: dict codes, 2: plain memmem
    std::vector<uint8_t> note_ok;
    if (r_note.enc == Enc::Dict) {
        fprintf(stderr, "PATH r_note_dict=fast\n");
        note_ok.resize(r_note.dict_size);
        uint64_t nm = 0;
        for (uint32_t c = 0; c < r_note.dict_size; c++) { note_ok[c] = r_note.dict_entry(c).find(needle) != std::string_view::npos; nm += note_ok[c]; }
        if (nm == 0) hi = lo;
        note_mode = (nm == r_note.dict_size) ? 0 : 1;
    } else {
        fprintf(stderr, "PATH r_note_dict=general\n");
        note_mode = needle.empty() ? 0 : 2;
    }

    // ---- pump key -> (bit index, group) ----
    int64_t pmin = p_id.min;
    uint64_t prange = P.rows ? (uint64_t)(p_id.max - p_id.min) + 1 : 0;
    bool arr = p_id.dense || prange <= (uint64_t)1 << 28;
    std::vector<uint32_t> gid_of_key;  // indexed by key - pmin
    std::unordered_map<int64_t, uint32_t> row_of_key;
    uint64_t nbits;
    if (p_id.dense) {
        fprintf(stderr, "PATH p_id_dense=fast\n");
        nbits = P.rows;
    } else if (arr) {
        fprintf(stderr, "PATH p_id_dense=general\n");
        gid_of_key.assign(prange, 0);
        for (uint64_t i = 0; i < P.rows; i++) gid_of_key[p_id.get(i) - pmin] = gid_of_prow[i];
        nbits = prange;
    } else {
        fprintf(stderr, "PATH p_id_dense=general\n");
        row_of_key.reserve(P.rows * 2);
        for (uint64_t i = 0; i < P.rows; i++) row_of_key[p_id.get(i)] = (uint32_t)i;
        nbits = P.rows;
    }
    const uint32_t* gk = p_id.dense ? gid_of_prow.data() : gid_of_key.data();
    uint64_t nwords = (nbits + 63) / 64;

    // ---- scan ----
    const uint64_t CH = 65536;
    uint64_t n = hi > lo ? hi - lo : 0;
    size_t nch = (n + CH - 1) / CH;
    int TT = (int)std::max<size_t>(1, std::min<size_t>((size_t)T, nch));
    std::vector<Local> loc(TT);
    for (auto& l : loc) { l.cnt.assign(G, 0); l.sum.assign(G, 0); }
    const int64_t koff = r_pump.base - pmin;
    const uint8_t* ok = note_ok.data();

    parallel_for(nch, TT, [&](size_t c, int tid) {
        Local& L = loc[tid];
        if (L.bits.empty()) L.bits.assign(nwords, 0);
        uint64_t b = lo + c * CH, e = std::min(hi, b + CH);
        uint64_t* bits = L.bits.data(); uint64_t* cnt = L.cnt.data(); int64_t* sum = L.sum.data();
        r_pump.visit([&](auto pump) { r_pres.visit([&](auto pres) {
            auto body = [&](uint64_t i) {
                if (!day_sorted && r_day.get(i) < since) return;
                uint64_t key; uint32_t g;
                if (arr) { key = (uint64_t)((int64_t)pump[i] + koff); g = gk[key]; }
                else {
                    auto it = row_of_key.find(r_pump.base + (int64_t)pump[i]);
                    if (it == row_of_key.end()) { fprintf(stderr, "ASSUMPTION VIOLATED: FK r_pump\n"); exit(3); }
                    key = it->second; g = gid_of_prow[key];
                }
                bits[key >> 6] |= 1ull << (key & 63);
                cnt[g]++; sum[g] += (int64_t)pres[i];
            };
            if (note_mode == 0) { for (uint64_t i = b; i < e; i++) body(i); }
            else if (note_mode == 1) {
                r_note.visit_codes([&](auto codes) { for (uint64_t i = b; i < e; i++) if (ok[codes[i]]) body(i); });
            } else {
                r_note.visit_offsets([&](auto off) {
                    for (uint64_t i = b; i < e; i++) {
                        std::string_view s(r_note.bytes + off[i], off[i + 1] - off[i]);
                        if (s.find(needle) != std::string_view::npos) body(i);
                    }
                });
            }
        }); });
    });

    // ---- merge ----
    std::vector<uint64_t> cnt(G, 0), dist(G, 0); std::vector<int64_t> sum(G, 0);
    std::vector<uint64_t> bits(nwords, 0);
    for (auto& l : loc) {
        for (uint32_t g = 0; g < G; g++) { cnt[g] += l.cnt[g]; sum[g] += l.sum[g]; }
        if (!l.bits.empty()) for (uint64_t w = 0; w < nwords; w++) bits[w] |= l.bits[w];
    }
    for (uint64_t w = 0; w < nwords; w++) {
        uint64_t x = bits[w];
        while (x) {
            uint64_t k = w * 64 + __builtin_ctzll(x); x &= x - 1;
            uint32_t g = arr ? gk[k] : gid_of_prow[k];
            dist[g]++;
        }
    }
    std::vector<std::pair<const std::string*, uint32_t>> out;
    for (auto& kv : gmap) if (cnt[kv.second]) out.push_back({&kv.first, kv.second});
    std::stable_sort(out.begin(), out.end(), [&](auto& a, auto& b2) { return cnt[a.second] > cnt[b2.second]; }); // gmap order = byte order
    std::string o;
    char buf[64];
    for (auto& [s, g] : out) {
        int64_t tot = sum[g] + r_pres.base * (int64_t)cnt[g];
        double avg = (double)tot / ((double)cnt[g] * 100.0);
        snprintf(buf, sizeof buf, "|%llu|%llu|%.17g\n", (unsigned long long)cnt[g], (unsigned long long)dist[g], avg);
        o += *s; o += buf;
    }
    fwrite(o.data(), 1, o.size(), stdout);
    return 0;
}
