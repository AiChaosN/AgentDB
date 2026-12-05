// U5: SELECT split_part(p_fw,'.',1) fw_major, count(*), count(DISTINCT r_pump), avg(r_pressure)
//     FROM reading JOIN pump ON r_pump = p_id
//     WHERE contains(r_note,$1) AND r_day >= $2 GROUP BY fw_major ORDER BY n DESC, fw_major
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cstring>
#include <string>
#include <unordered_map>
#include <vector>

using namespace agentdb;

[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}

static bool parse_date(const char* s, int64_t& out) {
    // YYYY-MM-DD (DATE literal)
    size_t n = strlen(s);
    if (n != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9})
        if (s[i] < '0' || s[i] > '9') return false;
    out = date(s);
    return true;
}

static constexpr uint64_t CHUNK = 16384;

int main(int argc, char** argv) {
    if (argc < 5) {
        fprintf(stderr, "usage: %s <store_dir> <num_threads> <text> <since YYYY-MM-DD>\n", argv[0]);
        return 2;
    }
    const std::string dir = argv[1];
    int T = atoi(argv[2]);
    if (T < 1) T = 1;
    const std::string_view needle(argv[3]);
    int64_t since;
    if (!parse_date(argv[4], since)) {
        fprintf(stderr, "bad date: %s\n", argv[4]);
        return 2;
    }

    Store st = Store::open(dir);
    const Table& R = st.table("reading");
    const Table& P = st.table("pump");
    const Column& r_pump = R.col("r_pump");
    const Column& r_day = R.col("r_day");
    const Column& r_pres = R.col("r_pressure");
    const Column& r_note = R.col("r_note");
    const Column& p_id = P.col("p_id");
    const Column& p_fw = P.col("p_fw");

    // ---------------- groups: fw_major per pump row ----------------
    std::vector<std::string> gname;          // sorted, distinct majors
    std::vector<uint32_t> grp_of_prow(P.rows);
    {
        auto major = [](std::string_view s) {
            size_t d = s.find('.');
            return d == std::string_view::npos ? s : s.substr(0, d);
        };
        if (p_fw.enc == Enc::Dict) {
            fprintf(stderr, "PATH p_fw_dict=fast\n");
            std::vector<std::string_view> mj(p_fw.dict_size);
            for (uint32_t c = 0; c < p_fw.dict_size; c++) mj[c] = major(p_fw.dict_entry(c));
            // dictionary sorted => majors are non-decreasing? Not necessarily ("1.x" < "10" < "1x"?): sort explicitly
            std::vector<std::string_view> u(mj);
            std::sort(u.begin(), u.end());
            u.erase(std::unique(u.begin(), u.end()), u.end());
            for (auto& x : u) gname.emplace_back(x);
            std::vector<uint32_t> gid_of_code(p_fw.dict_size);
            for (uint32_t c = 0; c < p_fw.dict_size; c++)
                gid_of_code[c] = (uint32_t)(std::lower_bound(u.begin(), u.end(), mj[c]) - u.begin());
            p_fw.visit_codes([&](auto codes) {
                for (uint64_t i = 0; i < P.rows; i++) grp_of_prow[i] = gid_of_code[codes[i]];
            });
        } else {
            fprintf(stderr, "PATH p_fw_dict=general\n");
            std::unordered_map<std::string_view, uint32_t> tmp;
            std::vector<std::string_view> names;
            for (uint64_t i = 0; i < P.rows; i++) {
                auto m = major(p_fw.str(i));
                auto it = tmp.find(m);
                uint32_t id;
                if (it == tmp.end()) { id = (uint32_t)names.size(); tmp.emplace(m, id); names.push_back(m); }
                else id = it->second;
                grp_of_prow[i] = id;
            }
            std::vector<uint32_t> ord(names.size());
            for (uint32_t i = 0; i < ord.size(); i++) ord[i] = i;
            std::sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) { return names[a] < names[b]; });
            std::vector<uint32_t> rank(names.size());
            for (uint32_t i = 0; i < ord.size(); i++) { rank[ord[i]] = i; gname.emplace_back(names[ord[i]]); }
            for (auto& g : grp_of_prow) g = rank[g];
        }
    }
    const uint32_t G = (uint32_t)gname.size();

    // ---------------- note predicate ----------------
    const bool note_dict = r_note.enc == Enc::Dict;
    fprintf(stderr, "PATH r_note_dict=%s\n", note_dict ? "fast" : "general");
    std::vector<uint8_t> note_ok;
    bool note_all = needle.empty();
    if (note_dict && !note_all) {
        note_ok.assign(r_note.dict_size, 0);
        uint32_t nmatch = 0;
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            note_ok[c] = r_note.dict_entry(c).find(needle) != std::string_view::npos;
            nmatch += note_ok[c];
        }
        if (nmatch == r_note.dict_size) note_all = true;
        if (nmatch == 0) return 0;  // no note contains the text: empty result
    }

    // ---------------- day range ----------------
    const bool day_sorted = r_day.sorted;
    fprintf(stderr, "PATH r_day_sorted=%s\n", day_sorted ? "fast" : "general");
    uint64_t lo = 0, hi = R.rows;
    if (day_sorted) lo = r_day.lower_bound_row(since);
    else if (R.rows && since > r_day.max) lo = hi;
    const bool day_all = !day_sorted && R.rows && since <= r_day.min;  // general path, all rows qualify
    if (lo >= hi) return 0;

    // ---------------- pump key -> slot k, group of slot ----------------
    // slot k = stored r_pump value - koff (direct) or index in sorted p_id list (search).
    const bool dense = p_id.dense;
    fprintf(stderr, "PATH p_id_dense=%s\n", dense ? "fast" : "general");
    if (r_pump.min < p_id.min || r_pump.max > p_id.max) violated("r_pump outside p_id range (foreign key)");
    uint64_t K;
    int64_t koff = r_pump.min - r_pump.base;  // stored value of the smallest r_pump
    std::vector<uint32_t> grp_k;
    std::vector<int64_t> skeys;                // search mode: sorted p_id values
    bool search = false;
    const uint32_t NOGRP = 0xFFFFFFFFu;
    {
        uint64_t range = (uint64_t)(r_pump.max - r_pump.min) + 1;
        if (dense) {
            K = range;
            grp_k.resize(K);
            int64_t prow0 = r_pump.min - p_id.base;
            for (uint64_t k = 0; k < K; k++) grp_k[k] = grp_of_prow[prow0 + k];
        } else if (range <= (uint64_t)1 << 26 || range <= 4 * P.rows) {
            K = range;
            grp_k.assign(K, NOGRP);
            for (uint64_t i = 0; i < P.rows; i++) {
                int64_t key = p_id.get(i);
                if (key >= r_pump.min && key <= r_pump.max) grp_k[key - r_pump.min] = grp_of_prow[i];
            }
        } else {
            search = true;
            K = P.rows;
            std::vector<std::pair<int64_t, uint32_t>> kv(P.rows);
            for (uint64_t i = 0; i < P.rows; i++) kv[i] = {p_id.get(i), grp_of_prow[i]};
            std::sort(kv.begin(), kv.end());
            skeys.resize(K);
            grp_k.resize(K);
            for (uint64_t i = 0; i < K; i++) { skeys[i] = kv[i].first; grp_k[i] = kv[i].second; }
        }
    }

    // ---------------- parallel scan ----------------
    const uint64_t nrows = hi - lo;
    const uint64_t nchunks = (nrows + CHUNK - 1) / CHUNK;
    const int TE = (int)std::min<uint64_t>((uint64_t)T, nchunks);
    const bool shared_seen = search || (K * (uint64_t)TE) > ((uint64_t)512 << 20);
    std::vector<uint8_t> shared_buf;
    if (shared_seen) shared_buf.assign(K, 0);

    struct alignas(64) Local {
        std::vector<uint64_t> cnt, sum, dcnt;
        std::vector<uint8_t> seen;
    };
    std::vector<Local> loc(TE);
    std::atomic<uint64_t> next{0};
    std::atomic<int> arrived{0};

    const int64_t day_stored_since = since - r_day.base;  // used by general day path (compare in logical domain)

    auto worker = [&](int tid) {
        Local& L = loc[tid];
        L.cnt.assign(G, 0);
        L.sum.assign(G, 0);
        uint8_t* seen;
        if (shared_seen) seen = shared_buf.data();
        else { L.seen.assign(K, 0); seen = L.seen.data(); }
        uint64_t* cnt = L.cnt.data();
        uint64_t* sum = L.sum.data();
        const uint32_t* gk = grp_k.data();
        uint32_t sel[CHUNK];

        uint64_t c;
        while ((c = next.fetch_add(1, std::memory_order_relaxed)) < nchunks) {
            const uint64_t b = lo + c * CHUNK, e = std::min(hi, b + CHUNK);
            // zone-map skip for the unsorted day path
            if (!day_sorted && !day_all) {
                bool any = false;
                for (uint64_t blk = b / R.block_rows; blk <= (e - 1) / R.block_rows; blk++)
                    if (r_day.zmax(blk) >= since) { any = true; break; }
                if (!any) continue;
            }
            // 1) note filter -> selection vector (offsets from b)
            uint32_t n = 0;
            if (note_all) {
                for (uint64_t i = b; i < e; i++) sel[n++] = (uint32_t)(i - b);
            } else if (note_dict) {
                const uint8_t* ok = note_ok.data();
                r_note.visit_codes([&](auto codes) {
                    for (uint64_t i = b; i < e; i++) { sel[n] = (uint32_t)(i - b); n += ok[codes[i]]; }
                });
            } else {
                r_note.visit_offsets([&](auto off) {
                    const char* bytes = r_note.bytes;
                    for (uint64_t i = b; i < e; i++) {
                        std::string_view s(bytes + off[i], (size_t)(off[i + 1] - off[i]));
                        sel[n] = (uint32_t)(i - b);
                        n += s.find(needle) != std::string_view::npos;
                    }
                });
            }
            // 2) day filter (general path only)
            if (!day_sorted && !day_all && n) {
                uint32_t m = 0;
                r_day.visit([&](auto d) {
                    for (uint32_t j = 0; j < n; j++) {
                        uint32_t o = sel[j];
                        sel[m] = o;
                        m += (int64_t)d[b + o] >= day_stored_since;
                    }
                });
                n = m;
            }
            if (!n) continue;
            // 3) aggregate
            r_pump.visit([&](auto pp) {
                r_pres.visit([&](auto pr) {
                    if (!search) {
                        for (uint32_t j = 0; j < n; j++) {
                            uint64_t i = b + sel[j];
                            uint64_t k = (uint64_t)((int64_t)pp[i] - koff);
                            uint32_t g = gk[k];
                            cnt[g]++;
                            sum[g] += (uint64_t)pr[i];
                            if (shared_seen) {
                                if (!__atomic_load_n(&seen[k], __ATOMIC_RELAXED)) __atomic_store_n(&seen[k], 1, __ATOMIC_RELAXED);
                            } else seen[k] = 1;
                        }
                    } else {
                        for (uint32_t j = 0; j < n; j++) {
                            uint64_t i = b + sel[j];
                            int64_t key = r_pump.base + (int64_t)pp[i];
                            uint64_t k = (uint64_t)(std::lower_bound(skeys.begin(), skeys.end(), key) - skeys.begin());
                            uint32_t g = gk[k];
                            cnt[g]++;
                            sum[g] += (uint64_t)pr[i];
                            if (!__atomic_load_n(&seen[k], __ATOMIC_RELAXED)) __atomic_store_n(&seen[k], 1, __ATOMIC_RELAXED);
                        }
                    }
                });
            });
        }
        if (shared_seen) return;
        // barrier, then merge seen over a slice of k
        arrived.fetch_add(1, std::memory_order_acq_rel);
        while (arrived.load(std::memory_order_acquire) < TE) std::this_thread::yield();
        L.dcnt.assign(G, 0);
        uint64_t k0 = K * (uint64_t)tid / TE, k1 = K * (uint64_t)(tid + 1) / TE;
        const uint64_t SL = 4096;
        uint8_t acc[SL];
        for (uint64_t a = k0; a < k1; a += SL) {
            uint64_t z = std::min(k1, a + SL), len = z - a;
            memcpy(acc, loc[0].seen.data() + a, len);
            for (int t = 1; t < TE; t++) {
                const uint8_t* s = loc[t].seen.data() + a;
                for (uint64_t x = 0; x < len; x++) acc[x] |= s[x];
            }
            for (uint64_t x = 0; x < len; x++)
                if (acc[x]) L.dcnt[gk[a + x]]++;
        }
    };

    {
        std::vector<std::thread> th;
        th.reserve(TE);
        for (int t = 1; t < TE; t++) th.emplace_back(worker, t);
        worker(0);
        for (auto& x : th) x.join();
    }

    // ---------------- merge & output ----------------
    std::vector<uint64_t> cnt(G, 0), sum(G, 0), dcnt(G, 0);
    for (auto& L : loc)
        for (uint32_t g = 0; g < G; g++) { cnt[g] += L.cnt[g]; sum[g] += L.sum[g]; }
    if (shared_seen) {
        for (uint64_t k = 0; k < K; k++)
            if (shared_buf[k]) dcnt[grp_k[k]]++;
    } else {
        for (auto& L : loc)
            for (uint32_t g = 0; g < G; g++) dcnt[g] += L.dcnt[g];
    }
    std::vector<uint32_t> ord;
    for (uint32_t g = 0; g < G; g++)
        if (cnt[g]) ord.push_back(g);
    std::sort(ord.begin(), ord.end(), [&](uint32_t a, uint32_t b) {
        if (cnt[a] != cnt[b]) return cnt[a] > cnt[b];
        return a < b;  // group ids are in byte order of fw_major
    });
    std::string out;
    out.reserve(ord.size() * 64);
    char buf[64];
    for (uint32_t g : ord) {
        out += gname[g];
        out += '|';
        out.append(buf, format_int((int64_t)cnt[g], buf));
        out += '|';
        out.append(buf, format_int((int64_t)dcnt[g], buf));
        out += '|';
        int64_t s = (int64_t)sum[g] + r_pres.base * (int64_t)cnt[g];  // logical cents
        double avg = (double)s / ((double)cnt[g] * 100.0);
        auto r = std::to_chars(buf, buf + sizeof buf, avg);
        out.append(buf, r.ptr);
        out += '\n';
    }
    fwrite(out.data(), 1, out.size(), stdout);
    return 0;
}
