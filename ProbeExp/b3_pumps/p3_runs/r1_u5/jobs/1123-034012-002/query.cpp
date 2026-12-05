// U5: SELECT split_part(p_fw,'.',1) fw_major, count(*), count(DISTINCT r_pump), avg(r_pressure)
//     FROM reading JOIN pump ON r_pump = p_id
//     WHERE contains(r_note,$1) AND r_day >= $2 GROUP BY fw_major ORDER BY n DESC, fw_major
//
// Stage "optimize". Main ideas (see REPORT.md):
//  - static binary; own meta.txt parser that maps only the files of the 6 columns used;
//  - per-thread lane-split group accumulators (count and stored pressure packed in one uint64 per chunk),
//    per-thread "pump seen" byte arrays for count(DISTINCT), merged in parallel after a barrier;
//  - threads: count sized to the scanned rows, tree-spawned on preallocated stacks, the pump->group table is
//    built while they start, only threads that arrive while work remains take part, never joined (_exit);
//  - AVX-512 VBMI byte-LUT note filter for 1-byte dictionary codes.
// Build flags for tests only: -DTIMING (phase times on stderr), -DFORCE=<bits> (take general paths).
#include "/path/to/AgentDB/ProbeExp/b3_pumps/published/store.h"

#include <charconv>
#include <cstring>
#include <string>
#include <type_traits>
#include <functional>
#include <unordered_map>
#include <vector>

#include <immintrin.h>
#include <pthread.h>
#include <time.h>

using namespace agentdb;

#ifdef TIMING
static double now_us() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1e6 + ts.tv_nsec / 1e3;
}
#define TMARK(name) double name = now_us()
#else
#define TMARK(name)
#endif

[[noreturn]] static void violated(const char* what) {
    fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    fflush(stderr);
    _exit(3);
}
[[noreturn]] static void fail(const std::string& what) {
    fprintf(stderr, "error: %s\n", what.c_str());
    fflush(stderr);
    _exit(1);
}

static bool parse_date(const char* s, int64_t& out) {  // YYYY-MM-DD (DATE literal)
    size_t n = strlen(s);
    if (n != 10 || s[4] != '-' || s[7] != '-') return false;
    for (int i : {0, 1, 2, 3, 5, 6, 8, 9})
        if (s[i] < '0' || s[i] > '9') return false;
    out = date(s);
    return true;
}

// ------------------------------------------------------------------------------------------------
// Minimal store opener: parses meta.txt like store.h does, but maps only the files of the needed columns.
// ------------------------------------------------------------------------------------------------
static const void* map_file(const std::string& path, bool required = true) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        if (!required) return nullptr;
        fail("cannot open " + path);
    }
    struct stat st;
    if (fstat(fd, &st) != 0) fail("cannot stat " + path);
    size_t n = (size_t)st.st_size;
    if (n == 0) { ::close(fd); return nullptr; }
    void* p = mmap(nullptr, n, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) fail("mmap failed: " + path);
    return p;  // never unmapped: the process exits
}

struct MiniTable {
    bool found = false;
    uint64_t rows = 0, block_rows = 65536, nblocks = 0;
};

static int64_t kv_int(std::string_view v) {
    int64_t x = 0;
    auto r = std::from_chars(v.data(), v.data() + v.size(), x);
    if (r.ec != std::errc()) fail("bad number in meta.txt: " + std::string(v));
    return x;
}

// Fills the requested columns. want: {table, column, Column*}
struct Want { const char* table; const char* col; Column* out; bool need_zmap; bool found; };

static void open_store(const std::string& dir, MiniTable& R, MiniTable& P, Want* want, int nwant) {
    std::string meta;
    {
        int fd = ::open((dir + "/meta.txt").c_str(), O_RDONLY);
        if (fd < 0) fail("cannot open " + dir + "/meta.txt");
        char buf[65536];
        ssize_t n;
        while ((n = ::read(fd, buf, sizeof buf)) > 0) meta.append(buf, (size_t)n);
        ::close(fd);
    }
    std::string cur_table;
    MiniTable* curT = nullptr;
    size_t pos = 0;
    std::vector<std::pair<std::string_view, std::string_view>> kv;
    while (pos < meta.size()) {
        size_t eol = meta.find('\n', pos);
        if (eol == std::string::npos) eol = meta.size();
        std::string_view line(meta.data() + pos, eol - pos);
        pos = eol + 1;
        // tokens
        kv.clear();
        std::string_view what;
        size_t i = 0;
        bool first = true;
        while (i < line.size()) {
            while (i < line.size() && isspace((unsigned char)line[i])) i++;
            if (i >= line.size()) break;
            size_t j = i;
            while (j < line.size() && !isspace((unsigned char)line[j])) j++;
            std::string_view tok = line.substr(i, j - i);
            i = j;
            if (first) { what = tok; first = false; continue; }
            size_t e = tok.find('=');
            if (e != std::string_view::npos) kv.emplace_back(tok.substr(0, e), tok.substr(e + 1));
        }
        if (what.empty() || what[0] == '#') continue;
        auto get = [&](std::string_view k) -> std::string_view {
            // last occurrence wins (store.h: map assignment)
            std::string_view r;
            bool have = false;
            for (auto& p : kv) if (p.first == k) { r = p.second; have = true; }
            return have ? r : std::string_view();
        };
        auto geti = [&](std::string_view k, int64_t def) -> int64_t {
            std::string_view v = get(k);
            return v.empty() ? def : kv_int(v);
        };
        if (what == "table") {
            cur_table = std::string(get("name"));
            curT = cur_table == "reading" ? &R : cur_table == "pump" ? &P : nullptr;
            if (curT) {
                curT->found = true;
                curT->rows = (uint64_t)geti("rows", 0);
                curT->block_rows = (uint64_t)geti("block_rows", 65536);
                curT->nblocks = (uint64_t)geti("nblocks", 0);
            }
        } else if (what == "col") {
            if (!curT) continue;
            std::string_view name = get("name");
            Want* w = nullptr;
            for (int t = 0; t < nwant; t++)
                if (cur_table == want[t].table && name == want[t].col) w = &want[t];
            if (!w) continue;
            Column& c = *w->out;
            c.table = cur_table;
            c.name = std::string(name);
            c.type = std::string(get("type"));
            c.rows = curT->rows; c.nblocks = curT->nblocks; c.block_rows = curT->block_rows;
            std::string_view k = get("kind"), e = get("enc");
            c.kind = k == "int" ? Kind::Int : k == "decimal" ? Kind::Decimal : k == "date" ? Kind::Date
                   : k == "string" ? Kind::String : Kind::Char1;
            c.enc = e == "seq" ? Enc::Seq : e == "for" ? Enc::For : e == "dict" ? Enc::Dict
                  : e == "plain" ? Enc::Plain : Enc::Char1;
            c.width = (int)geti("width", 0);
            c.base = geti("base", 0); c.min = geti("min", 0); c.max = geti("max", 0); c.ndv = geti("ndv", -1);
            c.sorted = geti("sorted", 0); c.strict = geti("strict", 0); c.unique = geti("unique", 0);
            c.dense = geti("dense", 0);
            c.min_len = (uint32_t)geti("min_len", 0); c.max_len = (uint32_t)geti("max_len", 0);
            c.ascii = geti("ascii", 0);
            c.off_width = (int)geti("off_width", 0);
            c.dict_size = (uint32_t)geti("dict_size", 0);
            std::string pre = dir + "/" + cur_table + "/" + c.name;
            if (c.enc == Enc::For || c.enc == Enc::Dict || c.enc == Enc::Char1) c.data = map_file(pre + ".data");
            if (w->need_zmap && c.is_numeric() && !c.sorted) c.zmap = (const int64_t*)map_file(pre + ".zmap");
            if (c.enc == Enc::Plain) { c.off = map_file(pre + ".off"); c.bytes = (const char*)map_file(pre + ".str"); }
            if (c.enc == Enc::Dict) {
                c.dict_off = (const uint32_t*)map_file(pre + ".dictoff");
                c.dict_bytes = (const char*)map_file(pre + ".dictstr");
            }
            w->found = true;
        }
    }
    if (!R.found || !P.found) fail("meta.txt lacks table reading or pump");
    for (int t = 0; t < nwant; t++)
        if (!want[t].found) fail(std::string("meta.txt lacks column ") + want[t].col);
}

// ------------------------------------------------------------------------------------------------
// Detached worker threads (see main)
static std::function<void(int)>* g_worker = nullptr;
static int g_TE = 1;
static constexpr uint64_t CLOSED = (uint64_t)1 << 63, PMASK = 0xFFFFFFFFu;
static std::atomic<uint64_t> g_state{0};
static std::atomic<bool> g_ready{false};  // group tables built  // participants (low 32 bits) | CLOSED
static constexpr size_t STACK = (size_t)256 << 10;
static uint8_t* g_stacks = nullptr;       // one mapping for all thread stacks (no per-thread mmap/mprotect)
static void spawn_children(int tid);
static void* thread_entry(void* arg) {
    const int tid = (int)(intptr_t)arg;
    if (!(g_state.load(std::memory_order_acquire) & CLOSED)) {
        spawn_children(tid);
        (*g_worker)(tid);
    }
    for (;;) pause();  // killed by _exit() in main
    return nullptr;
}
static void spawn_children(int tid) {
    pthread_attr_t at;
    pthread_attr_init(&at);
    pthread_attr_setdetachstate(&at, PTHREAD_CREATE_DETACHED);
    for (int c = 2 * tid + 1; c <= 2 * tid + 2 && c < g_TE; c++) {
        pthread_t th;
        pthread_attr_setstack(&at, g_stacks + (size_t)c * STACK, STACK);
        if (pthread_create(&th, &at, thread_entry, (void*)(intptr_t)c) != 0) {
            fprintf(stderr, "error: pthread_create failed\n");
            _exit(1);
        }
    }
    pthread_attr_destroy(&at);
}

#ifndef CHUNK_ROWS
#define CHUNK_ROWS 32768
#endif
#ifndef RPT
#define RPT (1 << 18)
#endif
static constexpr uint64_t CHUNK = CHUNK_ROWS;           // rows per work item
static_assert(CHUNK_ROWS * (uint64_t)65535 < ((uint64_t)1 << 32), "packed accumulator needs chunk sum < 2^32");
static constexpr uint64_t ROWS_PER_THREAD = RPT;  // do not start a thread for less work than this


int main(int argc, char** argv) {
    TMARK(t0);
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

    MiniTable R, P;
    Column r_pump, r_day, r_pres, r_note, p_id, p_fw;
    Want want[] = {{"reading", "r_pump", &r_pump, false, false}, {"reading", "r_day", &r_day, true, false},
                   {"reading", "r_pressure", &r_pres, false, false}, {"reading", "r_note", &r_note, false, false},
                   {"pump", "p_id", &p_id, false, false},          {"pump", "p_fw", &p_fw, false, false}};
    open_store(dir, R, P, want, 6);
    if (r_note.enc != Enc::Dict && r_note.enc != Enc::Plain) fail("r_note is not a string column");
    if (p_fw.enc != Enc::Dict && p_fw.enc != Enc::Plain) fail("p_fw is not a string column");
    TMARK(t_open);

    // ---------------- facts (decided once, reported once) ----------------
    bool fw_dict = p_fw.enc == Enc::Dict;
    const bool note_dict = r_note.enc == Enc::Dict;
    bool day_sorted = r_day.sorted;
    bool dense = p_id.dense;
#ifdef FORCE  // test builds only: take general paths although the facts hold
    if (FORCE & 1) day_sorted = false;
    if (FORCE & 2) dense = false;
    if (FORCE & 16) fw_dict = false;
#endif
    {
        char msg[256];
        int n = snprintf(msg, sizeof msg, "PATH p_fw_dict=%s\nPATH r_note_dict=%s\nPATH r_day_sorted=%s\nPATH p_id_dense=%s\n",
                         fw_dict ? "fast" : "general", note_dict ? "fast" : "general",
                         day_sorted ? "fast" : "general", dense ? "fast" : "general");
        fwrite(msg, 1, (size_t)n, stderr);
    }

    // ---------------- note predicate ----------------
    std::vector<uint8_t> note_ok;
    alignas(64) uint8_t note_lut[256] = {0};  // 1-byte codes: 0xFF where the note matches
    bool note_all = needle.empty();
    if (note_dict && !note_all) {
        note_ok.assign(r_note.dict_size, 0);
        uint32_t nmatch = 0;
        for (uint32_t c = 0; c < r_note.dict_size; c++) {
            note_ok[c] = r_note.dict_entry(c).find(needle) != std::string_view::npos;
            nmatch += note_ok[c];
        }
        if (nmatch == r_note.dict_size) note_all = true;
        for (uint32_t c = 0; c < r_note.dict_size && c < 256; c++) note_lut[c] = note_ok[c] ? 0xFF : 0;
        if (nmatch == 0) { fflush(stdout); _exit(0); }  // no note contains the text: empty result
    }

    // ---------------- day range ----------------
    uint64_t lo = 0, hi = R.rows;
    if (day_sorted) lo = r_day.lower_bound_row(since);
    else if (R.rows && since > r_day.max) lo = hi;
    const bool day_all = !day_sorted && R.rows && since <= r_day.min;  // general path, all rows qualify
    if (lo >= hi) { fflush(stdout); _exit(0); }
    TMARK(t_range);

    // ---------------- groups: fw_major per pump row ----------------
    auto major = [](std::string_view s) {
        size_t d = s.find('.');
        return d == std::string_view::npos ? s : s.substr(0, d);
    };
    std::vector<std::string_view> gname;  // distinct majors in byte order (group id order)
    std::vector<uint32_t> gid_of_code;    // fw_dict: group of each p_fw dictionary code
    std::vector<uint32_t> grp_of_prow;    // otherwise: group of each pump row
    if (fw_dict) {
        const uint32_t D = p_fw.dict_size;
        gid_of_code.resize(D);
        const char* db = p_fw.dict_bytes;
        const uint32_t* doff = p_fw.dict_off;
        bool mono = true;
        const char* pm = nullptr;  // previous major
        size_t pl = 0;
        for (uint32_t c = 0; c < D; c++) {
            const char* s = db + doff[c];
            const size_t len = doff[c + 1] - doff[c];
            const void* d = memchr(s, '.', len);
            const size_t ml = d ? (size_t)((const char*)d - s) : len;
            if (c == 0 || ml != pl || memcmp(s, pm, ml) != 0) {
                if (c) {
                    int r = memcmp(s, pm, std::min(ml, pl));
                    if (r < 0 || (r == 0 && ml < pl)) mono = false;
                }
                gname.emplace_back(s, ml);
                pm = s; pl = ml;
            }
            gid_of_code[c] = (uint32_t)gname.size() - 1;
        }
        if (!mono) {  // majors not in dictionary order (possible, e.g. "1!x" < "1.y"): sort explicitly
            std::vector<std::string_view> u(gname);
            std::sort(u.begin(), u.end());
            u.erase(std::unique(u.begin(), u.end()), u.end());
            std::vector<uint32_t> remap(gname.size());
            for (size_t g = 0; g < gname.size(); g++)
                remap[g] = (uint32_t)(std::lower_bound(u.begin(), u.end(), gname[g]) - u.begin());
            for (auto& g : gid_of_code) g = remap[g];
            gname = u;
        }
    } else {
        grp_of_prow.resize(P.rows);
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
        for (uint32_t i = 0; i < ord.size(); i++) { rank[ord[i]] = i; gname.push_back(names[ord[i]]); }
        for (auto& g : grp_of_prow) g = rank[g];
    }
    auto group_of_prow = [&](uint64_t prow) -> uint32_t {
        return fw_dict ? gid_of_code[p_fw.code(prow)] : grp_of_prow[prow];
    };
    const uint32_t G = (uint32_t)gname.size();
    // group G is a guard: pump slots without a pump row (only possible if the foreign key were violated)
    const uint32_t G1 = G + 1;
    // lanes: G small -> 4 accumulator copies per group, indexed by row & 3 (breaks store-to-load chains)
    int ls = G1 <= 64 ? 4 : G1 <= 4096 ? 2 : 0;
#ifdef FORCE
    if (FORCE & 32) ls = 0;
#endif
    const uint64_t lm = (1u << ls) - 1;
    const uint64_t GL = (uint64_t)G1 << ls;

    TMARK(t_dict);
    // ---------------- pump key -> slot k, group of slot ----------------
    // slot k = stored r_pump value - koff (direct) or index in sorted p_id list (search).
    if (r_pump.min < p_id.min || r_pump.max > p_id.max) violated("r_pump outside p_id range (foreign key)");
    uint64_t K;
    const int64_t koff = r_pump.min - r_pump.base;  // stored value of the smallest r_pump
    std::vector<uint32_t> grp_k;
    std::vector<int64_t> skeys;  // search mode: sorted p_id values
    bool search = false;
    const uint32_t NOGRP = G;
    // decide the slot mode and allocate here; the tables are filled by fill_groups() while threads spawn
    const uint64_t prange = (uint64_t)(r_pump.max - r_pump.min) + 1;
    if (dense) {
        K = prange;
        grp_k.resize(K);
    } else if ((prange <= (uint64_t)1 << 26 || prange <= 4 * P.rows)
#ifdef FORCE
               && !(FORCE & 4)
#endif
    ) {
        K = prange;
        grp_k.assign(K, NOGRP);
    } else {
        search = true;
        K = P.rows;
        skeys.resize(K);
        grp_k.resize(K);
    }
    auto fill_groups = [&]() {
        if (dense) {
            const int64_t prow0 = r_pump.min - p_id.base;
            if (fw_dict) {
                const uint32_t* gc = gid_of_code.data();
                uint32_t* out = grp_k.data();
                const uint64_t KK = K;
                p_fw.visit_codes([&](auto codes) {
                    for (uint64_t k = 0; k < KK; k++) out[k] = gc[codes[prow0 + k]];
                });
            } else memcpy(grp_k.data(), grp_of_prow.data() + prow0, K * sizeof(uint32_t));
        } else if (!search) {
            for (uint64_t i = 0; i < P.rows; i++) {
                int64_t key = p_id.get(i);
                if (key >= r_pump.min && key <= r_pump.max) grp_k[key - r_pump.min] = group_of_prow(i);
            }
        } else {
            std::vector<std::pair<int64_t, uint32_t>> kv(P.rows);
            for (uint64_t i = 0; i < P.rows; i++) kv[i] = {p_id.get(i), group_of_prow(i)};
            std::sort(kv.begin(), kv.end());
            for (uint64_t i = 0; i < K; i++) { skeys[i] = kv[i].first; grp_k[i] = kv[i].second; }
        }
    };
    TMARK(t_groups);

    // ---------------- parallel scan ----------------
    const uint64_t nrows = hi - lo;
    const uint64_t nchunks = (nrows + CHUNK - 1) / CHUNK;
    int TE = (int)std::min<uint64_t>((uint64_t)T, std::max<uint64_t>(1, (nrows + ROWS_PER_THREAD / 2) / ROWS_PER_THREAD));
    TE = (int)std::min<uint64_t>((uint64_t)TE, nchunks);
    // per-thread "pump seen" byte arrays (K bytes each) unless that exceeds 512 MB: then one shared array
    bool shared_seen = search || (K * (uint64_t)TE) > ((uint64_t)512 << 20);
#ifdef FORCE
    if (FORCE & 8) shared_seen = true;
#endif
    // per-thread state in one anonymous mapping (each thread faults/zeroes its own part):
    //   cnt[GL] sum[GL] dcnt[GL] pk[GL] (uint64)  |  seen[K] (bytes, if per-thread)
    const uint64_t acc_bytes = GL * 8 * 4;
    const uint64_t seen_bytes = shared_seen ? 0 : (K + 63) & ~(uint64_t)63;
    const uint64_t stride = (acc_bytes + seen_bytes + (CHUNK + 64) * 4 + 4095) & ~(uint64_t)4095;  // + selection vector
    uint8_t* region = (uint8_t*)mmap(nullptr, stride * TE + (shared_seen ? K : 0), PROT_READ | PROT_WRITE,
                                     MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (region == MAP_FAILED) fail("out of memory");
    uint8_t* shared_buf = shared_seen ? region + stride * TE : nullptr;
    auto cnt_of = [&](int t) { return (uint64_t*)(region + stride * t); };
    auto seen_of = [&](int t) { return shared_seen ? shared_buf : region + stride * t + acc_bytes; };

    std::atomic<uint64_t> next{0};
    std::atomic<int> arrived{0};
    std::atomic<bool> fk_bad{false};
    const int64_t day_stored_since = since - r_day.base;
    const uint32_t* gk = grp_k.data();
    const int64_t* sk = skeys.data();
    // pack count (high 32 bits) and stored pressure (low 32 bits) into one accumulator per chunk when the
    // pressure is stored in <= 16 bits (chunk sum <= CHUNK * 65535 < 2^32) and the flush per chunk is cheap
    bool pack_ok = GL <= 1024;
#ifdef FORCE
    if (FORCE & 32) pack_ok = false;
#endif

#ifdef TIMING
    std::vector<double> t_tstart(TE), t_tscan(TE), t_tend(TE);
#endif

    // Participation: a thread joins (gets participant id tid) only while work remains; the first participant
    // that runs out of chunks closes the set, so the barrier below never waits for late-starting threads.
    std::atomic<int> merged{0};
    auto worker = [&](int) {
        while (!g_ready.load(std::memory_order_acquire)) {
#if defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }
        int tid;
        {
            uint64_t s = g_state.load(std::memory_order_acquire);
            for (;;) {
                if (s & CLOSED) return;
                if (g_state.compare_exchange_weak(s, s + 1, std::memory_order_acq_rel)) { tid = (int)(s & PMASK); break; }
            }
        }
#ifdef TIMING
        t_tstart[tid] = now_us();
#endif
        uint64_t* cnt = cnt_of(tid);
        uint64_t* sum = cnt + GL;
        uint64_t* dc = sum + GL;
        uint64_t* pk = dc + GL;
        uint8_t* seen = seen_of(tid);
        uint32_t* const sel = (uint32_t*)(region + stride * tid + acc_bytes + seen_bytes);

        // aggregate rows: ALL -> rows b..b+n-1, else rows b+selp[j]
        auto agg = [&](auto pp, auto pr, const uint32_t* selp, uint32_t n, uint64_t b, auto ALL, auto PACK) {
            // local copies: the byte stores into seen[] may alias anything reachable by reference
            const int64_t koff_ = koff;
            const uint32_t* const gk_ = gk;
            const int ls_ = ls;
            const uint64_t lm_ = lm, GL_ = GL;
            uint64_t* const pk_ = pk;
            uint64_t* const cnt_ = cnt;
            uint64_t* const sum_ = sum;
            uint8_t* const seen_ = seen;
            const bool shared_ = shared_seen;
            for (uint32_t j = 0; j < n; j++) {
                const uint64_t i = ALL ? b + j : b + selp[j];
                const uint64_t k = (uint64_t)((int64_t)pp[i] - koff_);
                const uint64_t idx = ((uint64_t)gk_[k] << ls_) | (j & lm_);
                if constexpr (PACK) pk_[idx] += ((uint64_t)1 << 32) | (uint64_t)pr[i];
                else { cnt_[idx]++; sum_[idx] += (uint64_t)pr[i]; }
                if (shared_) {
                    if (!__atomic_load_n(&seen_[k], __ATOMIC_RELAXED)) __atomic_store_n(&seen_[k], 1, __ATOMIC_RELAXED);
                } else seen_[k] = 1;
            }
            if constexpr (PACK) {
                for (uint64_t x = 0; x < GL_; x++) { cnt_[x] += pk_[x] >> 32; sum_[x] += pk_[x] & 0xFFFFFFFFu; pk_[x] = 0; }
            }
        };
        auto agg_search = [&](auto pp, auto pr, const uint32_t* selp, uint32_t n, uint64_t b) {
            for (uint32_t j = 0; j < n; j++) {
                const uint64_t i = b + selp[j];
                const int64_t key = r_pump.base + (int64_t)pp[i];
                uint64_t k = (uint64_t)(std::lower_bound(sk, sk + K, key) - sk);
                if (k >= K || sk[k] != key) { fk_bad.store(true, std::memory_order_relaxed); continue; }
                const uint64_t idx = ((uint64_t)gk[k] << ls) | (j & lm);
                cnt[idx]++;
                sum[idx] += (uint64_t)pr[i];
                if (!__atomic_load_n(&seen[k], __ATOMIC_RELAXED)) __atomic_store_n(&seen[k], 1, __ATOMIC_RELAXED);
            }
        };
        auto dispatch = [&](const uint32_t* selp, uint32_t n, uint64_t b, auto ALL) {
            r_pump.visit([&](auto pp) {
                r_pres.visit([&](auto pr) {
                    using PT = std::decay_t<decltype(pr)>;
                    constexpr bool narrow = std::is_same_v<PT, const uint8_t*> || std::is_same_v<PT, const uint16_t*>;
                    if (search) agg_search(pp, pr, selp, n, b);  // (never with ALL)
                    else if constexpr (narrow) {
                        if (pack_ok) agg(pp, pr, selp, n, b, ALL, std::true_type{});
                        else agg(pp, pr, selp, n, b, ALL, std::false_type{});
                    } else agg(pp, pr, selp, n, b, ALL, std::false_type{});
                });
            });
        };

        uint64_t c;
        while ((c = next.fetch_add(1, std::memory_order_relaxed)) < nchunks) {
            const uint64_t b = lo + c * CHUNK, e = std::min(hi, b + CHUNK);
            const bool need_day = !day_sorted && !day_all;
            if (need_day && r_day.zmap) {  // zone-map skip for the unsorted day path
                bool any = false;
                for (uint64_t blk = b / R.block_rows; blk <= (e - 1) / R.block_rows; blk++)
                    if (r_day.zmax(blk) >= since) { any = true; break; }
                if (!any) continue;
            }
            if (note_all && !need_day && !search) {  // hot path: every row of [b,e) qualifies
                dispatch(nullptr, (uint32_t)(e - b), b, std::true_type{});
                continue;
            }
            // 1) note filter -> selection vector (offsets from b)
            uint32_t n = 0;
            if (note_all) {
                for (uint64_t i = b; i < e; i++) sel[n++] = (uint32_t)(i - b);
            } else if (note_dict) {
                const uint8_t* ok = note_ok.data();
                r_note.visit_codes([&](auto codes) {
                    uint64_t i = b;
#if defined(__AVX512VBMI__) && defined(__AVX512BW__)
                    if constexpr (std::is_same_v<std::decay_t<decltype(codes)>, const uint8_t*>) {
                        // 64 codes per step: byte LUT via two 128-entry vpermi2b + blend on bit 7, then compress
                        const __m512i t0 = _mm512_load_si512(note_lut), t1 = _mm512_load_si512(note_lut + 64);
                        const __m512i t2 = _mm512_load_si512(note_lut + 128), t3 = _mm512_load_si512(note_lut + 192);
                        const __m512i iota = _mm512_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15);
                        for (; i + 64 <= e; i += 64) {
                            const __m512i cv = _mm512_loadu_si512((const void*)(codes + i));
                            const __m512i lo = _mm512_permutex2var_epi8(t0, cv, t1);
                            const __m512i hi = _mm512_permutex2var_epi8(t2, cv, t3);
                            const __m512i v = _mm512_mask_blend_epi8(_mm512_movepi8_mask(cv), lo, hi);
                            uint64_t m = _mm512_movepi8_mask(v);
                            if (!m) continue;
                            const uint32_t o = (uint32_t)(i - b);
                            for (int q = 0; q < 4; q++) {
                                const __mmask16 mq = (__mmask16)(m >> (16 * q));
                                if (!mq) continue;
                                const __m512i idx = _mm512_add_epi32(_mm512_set1_epi32((int)(o + 16 * q)), iota);
                                _mm512_storeu_si512((void*)(sel + n), _mm512_maskz_compress_epi32(mq, idx));
                                n += (uint32_t)__builtin_popcount((unsigned)mq);
                            }
                        }
                    }
#endif
                    for (; i < e; i++) { sel[n] = (uint32_t)(i - b); n += ok[codes[i]]; }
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
            if (need_day && n) {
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
            if (n) dispatch(sel, n, b, std::false_type{});
        }
#ifdef TIMING
        t_tscan[tid] = now_us();
#endif
        g_state.fetch_or(CLOSED, std::memory_order_acq_rel);
        if (shared_seen) { merged.fetch_add(1, std::memory_order_acq_rel); return; }
        const int NP = (int)(g_state.load(std::memory_order_acquire) & PMASK);  // final once closed
        // barrier, then OR the seen arrays over this thread's slice of k and count distinct pumps per group
        arrived.fetch_add(1, std::memory_order_acq_rel);
        while (arrived.load(std::memory_order_acquire) < NP) {
#if defined(__x86_64__)
            __builtin_ia32_pause();
#endif
        }
        const uint64_t k0 = K * (uint64_t)tid / NP, k1 = K * (uint64_t)(tid + 1) / NP;
        constexpr uint64_t SL = 4096;
        alignas(64) uint8_t acc[SL];
        for (uint64_t a = k0; a < k1; a += SL) {
            const uint64_t z = std::min(k1, a + SL), len = z - a;
            memcpy(acc, seen_of(0) + a, len);
            for (int t = 1; t < NP; t++) {
                const uint8_t* s = seen_of(t) + a;
                for (uint64_t x = 0; x < len; x++) acc[x] |= s[x];
            }
            for (uint64_t x = 0; x < len; x++)
                if (acc[x]) dc[((uint64_t)gk[a + x] << ls) | (x & lm)]++;
        }
#ifdef TIMING
        t_tend[tid] = now_us();
#endif
        merged.fetch_add(1, std::memory_order_acq_rel);
    };

    // Tree spawn: thread t starts threads 2t+1 and 2t+2 (detached), then works. Workers are never joined:
    // after their part of the merge they count themselves done and park; main prints and _exit()s, which
    // tears all threads down at once (joining each thread costs a stack release + TLB shootdown per thread).
    std::function<void(int)> wfun = worker;
    g_worker = &wfun;
    g_TE = TE;
    TMARK(t_spawn);
    g_stacks = (uint8_t*)mmap(nullptr, (size_t)TE * STACK, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (g_stacks == MAP_FAILED) fail("out of memory (stacks)");
    spawn_children(0);
    fill_groups();  // overlaps with the thread start-up
    TMARK(t_fill);
    g_ready.store(true, std::memory_order_release);
    worker(0);
    while (!(g_state.load(std::memory_order_acquire) & CLOSED)) {
#if defined(__x86_64__)
        __builtin_ia32_pause();
#endif
    }
    const int NP = (int)(g_state.load(std::memory_order_acquire) & PMASK);
    while (merged.load(std::memory_order_acquire) < NP) {
#if defined(__x86_64__)
        __builtin_ia32_pause();
#endif
    }
    TMARK(t_scan);

    // ---------------- merge & output ----------------
    std::vector<uint64_t> cnt(G1, 0), sum(G1, 0), dcnt(G1, 0);
    for (int t = 0; t < NP; t++) {
        const uint64_t* c = cnt_of(t);
        for (uint64_t x = 0; x < GL; x++) { cnt[x >> ls] += c[x]; sum[x >> ls] += c[GL + x]; dcnt[x >> ls] += c[2 * GL + x]; }
    }
    if (shared_seen)
        for (uint64_t k = 0; k < K; k++)
            if (shared_buf[k]) dcnt[grp_k[k]]++;
    if (fk_bad.load() || cnt[G] != 0) violated("r_pump value without a pump row (foreign key)");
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
    fflush(stdout);
#ifdef TIMING
    TMARK(t_end);
    double ts_max = 0, ts_min = 1e18, sc_max = 0, sc_min = 1e18, te_max = 0;
    for (int t = 0; t < NP; t++) te_max = std::max(te_max, t_tend[t] - t_spawn);
    fprintf(stderr, "merge_end_max=%.0f\n", te_max);
    for (int t = 0; t < NP; t++) {
        ts_max = std::max(ts_max, t_tstart[t] - t_spawn); ts_min = std::min(ts_min, t_tstart[t] - t_spawn);
        sc_max = std::max(sc_max, t_tscan[t] - t_spawn); sc_min = std::min(sc_min, t_tscan[t] - t_spawn);
    }
    fprintf(stderr, "T open=%.0f range=%.0f dict=%.0f fill=%.0f | TE=%d NP=%d start[%.0f..%.0f] scanend[%.0f..%.0f] join=%.0f | out=%.0f total=%.0f us\n",
            t_open - t0, t_range - t_open, t_dict - t_range, t_fill - t_spawn, TE, NP, ts_min, ts_max, sc_min, sc_max, t_scan - t_spawn,
            t_end - t_scan, t_end - t0);
#endif
    _exit(0);
}
