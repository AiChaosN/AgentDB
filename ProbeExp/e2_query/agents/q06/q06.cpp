// q06.cpp -- TPC-H Q6 on an AgentDB store (see REPORT.md).
//   SELECT sum(l_extendedprice * l_discount) AS revenue FROM lineitem
//   WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01'
//     AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24;
// Usage: ./q06 <store_dir> <num_threads>
//
// Uses store.h's adb::Column (decode/get/zone accessors) but opens only the lineitem files it needs
// (minimal catalog.txt parser below, same grammar and file layout as store.h's adb::Store, which would
// mmap all ~150 files of the store).
#include "/path/to/AgentDB/ProbeExp/e1_ingest/published/store.h"

#include <algorithm>
#include <atomic>
#include <climits>
#include <cmath>
#include <memory>
#include <vector>

#include <pthread.h>
#if defined(__AVX512F__) && defined(__AVX512BW__) && defined(__AVX512VL__)
#include <immintrin.h>
#define Q6_AVX512 1
#endif

namespace {

constexpr int32_t D_LO = adb::date("1994-01-01");
constexpr int32_t D_HI = adb::date("1995-01-01");   // exclusive
constexpr int64_t DISC_LO = 5, DISC_HI = 7;          // hundredths, inclusive (BETWEEN 0.05 AND 0.07)
constexpr int64_t QTY_HI = 2400;                     // hundredths, exclusive (< 24)

// Thread-count model (measured on the target box): a worker costs ~6 us to create/retire, a qualifying
// 16384-row block ~2.7 us of single-thread work (mostly page-table population of the mmap'd pages).
// T = sqrt(work / per_thread_cost), capped by <num_threads>.
constexpr double US_PER_BLOCK = 2.7, US_PER_THREAD = 6.0;
constexpr int MAX_THREADS = 256;
constexpr size_t STACK_BYTES = 128 * 1024;

[[noreturn]] void violated(const char* what) {
    std::fprintf(stderr, "ASSUMPTION VIOLATED: %s\n", what);
    std::exit(3);
}

// ---------------------------------------------------------------------------------------------------
// Minimal store opener: parse catalog.txt, mmap only the requested lineitem columns.
// ---------------------------------------------------------------------------------------------------
int LDIR = -1;   // fd of <store>/lineitem (openat: one path component per file instead of the full path)
const void* map_file(const std::string& path, size_t expect) {
    int fd = ::openat(LDIR, path.c_str(), O_RDONLY);
    if (fd < 0) { std::fprintf(stderr, "cannot open %s\n", path.c_str()); std::exit(2); }
    struct stat sb;
    if (fstat(fd, &sb) != 0 || (size_t)sb.st_size != expect) {   // a short file would SIGBUS later
        std::fprintf(stderr, "%s has size %zu, expected %zu\n", path.c_str(), (size_t)sb.st_size, expect); std::exit(2);
    }
    if (expect == 0) { ::close(fd); static const uint64_t z[2] = {0, 0}; return z; }
    void* p = mmap(nullptr, expect, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (p == MAP_FAILED) { std::fprintf(stderr, "mmap %s failed\n", path.c_str()); std::exit(2); }
    return p;   // never unmapped: the process exits right after the query
}

struct Spec { const char* name; bool zone; };

// Returns lineitem rows and block_rows; fills cols[k] (enc must be int) for specs[k].
void open_lineitem(const std::string& dir, const Spec* specs, adb::Column* cols, int k, int64_t& rows, int64_t& block_rows) {
    std::string cat;
    {
        std::string path = dir + "/catalog.txt";
        int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) { std::fprintf(stderr, "cannot open %s\n", path.c_str()); std::exit(2); }
        struct stat sb;
        size_t cap = fstat(fd, &sb) == 0 && sb.st_size > 0 ? (size_t)sb.st_size + 1 : 4096;
        cat.resize(cap);
        size_t len = 0; ssize_t r;
        for (;;) {   // read to EOF (the file may differ in size from what fstat said)
            if (len == cat.size()) cat.resize(cat.size() * 2);
            r = ::read(fd, &cat[len], cat.size() - len);
            if (r <= 0) break;
            len += (size_t)r;
        }
        cat.resize(len);
        ::close(fd);
    }
    rows = -1; block_rows = 0;
    std::vector<bool> found(k, false);
    const std::string_view T_LINE = "table lineitem ", C_LINE = "col lineitem ";
    size_t pos = 0;
    while (pos < cat.size()) {
        size_t e = cat.find('\n', pos); if (e == std::string::npos) e = cat.size();
        std::string_view line(cat.data() + pos, e - pos);
        pos = e + 1;
        // store.h splits on spaces/tabs; the loader writes single spaces. Only lineitem lines matter here.
        bool is_t = line.compare(0, T_LINE.size(), T_LINE) == 0, is_c = line.compare(0, C_LINE.size(), C_LINE) == 0;
        if (!is_t && !is_c) continue;
        std::string_view w[64]; int nw = 0;
        for (size_t i = 0; i < line.size() && nw < 64;) {
            while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) i++;
            size_t j = i; while (j < line.size() && line[j] != ' ' && line[j] != '\t') j++;
            if (j > i) w[nw++] = line.substr(i, j - i);
            i = j;
        }
        if (is_t) {
            for (int x = 2; x < nw; x++) {
                auto eq = w[x].find('='); if (eq == std::string_view::npos) continue;
                auto key = w[x].substr(0, eq); std::string v(w[x].substr(eq + 1));
                if (key == "rows") rows = std::strtoll(v.c_str(), nullptr, 10);
                else if (key == "block") block_rows = std::strtoll(v.c_str(), nullptr, 10);
            }
            continue;
        }
        if (nw < 3) continue;
        int which = -1;
        for (int c = 0; c < k; c++) if (w[2] == specs[c].name) which = c;
        if (which < 0) continue;
        if (rows < 0) violated("catalog: lineitem col line before its table line");
        adb::Column& c = cols[which];
        c.table = "lineitem"; c.name = std::string(w[2]); c.kind = "col";
        auto P = [&](std::string_view key) -> std::string_view {   // value of key=..., "" if absent
            for (int x = 3; x < nw; x++)
                if (w[x].size() > key.size() && w[x][key.size()] == '=' && w[x].compare(0, key.size(), key) == 0)
                    return w[x].substr(key.size() + 1);
            return {};
        };
        auto I = [&](std::string_view key, int64_t dflt) -> int64_t {
            auto v = P(key); if (v.empty()) return dflt;
            std::string t(v); return std::strtoll(t.c_str(), nullptr, 10);
        };
        if (P("enc") != "int") violated("a Q6 lineitem column is not enc=int");
        // value units: DATE = days since 1970-01-01, DECIMAL = hundredths (scale=2)
        if (P("sql") == "DECIMAL" && P("scale") != "2") violated("DECIMAL column without scale=2");
        if (P("sql") != (which == 0 ? "DATE" : "DECIMAL")) violated("unexpected sql type of a Q6 column");
        c.enc = adb::Enc::Int;
        c.width = (int)I("width", 0); c.n = I("n", rows);
        c.min = I("min", 0); c.max = I("max", 0); c.ndv = I("ndv", -1);
        c.sorted = I("sorted", 0) == 1; c.strict = I("strict", 0) == 1;
        if (!(c.width == 1 || c.width == 2 || c.width == 4 || c.width == 8)) violated("int column width not in {1,2,4,8}");
        if (c.n != rows) violated("column length != lineitem rows");
        if (P("min").empty() || P("max").empty()) {   // not recorded: fall back to the range implied by width
            c.min = c.width == 8 ? INT64_MIN : -((int64_t)1 << (8 * c.width - 1));
            c.max = c.width == 8 ? INT64_MAX : ((int64_t)1 << (8 * c.width - 1)) - 1;
        }
        if (LDIR < 0) {
            std::string ld = dir + "/lineitem";
            LDIR = ::open(ld.c_str(), O_RDONLY | O_DIRECTORY);
            if (LDIR < 0) { std::fprintf(stderr, "cannot open %s\n", ld.c_str()); std::exit(2); }
        }
        const std::string& base = c.name;
        c.values = map_file(base + ".v", (size_t)c.n * (size_t)c.width);
        if (specs[which].zone && I("zone", 0) == 1 && block_rows > 0) {
            c.block_rows = block_rows;
            c.nblocks = c.n == 0 ? 0 : (c.n + block_rows - 1) / block_rows;
            c.zone = (const int64_t*)map_file(base + ".z", (size_t)c.nblocks * 16);
        }
        found[which] = true;
    }
    if (rows < 0) violated("catalog has no lineitem table");
    for (int c = 0; c < k; c++) if (!found[c]) { std::fprintf(stderr, "no column lineitem.%s\n", specs[c].name); std::exit(2); }
}

// ---------------------------------------------------------------------------------------------------
// Query state
// ---------------------------------------------------------------------------------------------------
adb::Column COLS[4];
const adb::Column& SD = COLS[0];
const adb::Column& DI = COLS[1];
const adb::Column& QT = COLS[2];
const adb::Column& EP = COLS[3];
int64_t NROWS, BR;
enum class Path { Generic, Narrow64, Narrow32 } PATH;   // see main()
std::vector<int32_t> WORK;   // qualifying block ids in row order; ~b (negative) = block entirely inside the date range

// Threads. Thread creation (~6-8 us each, serialised in the kernel) overlaps with main's catalog parsing:
// main first starts a "spawner" (worker 1), which creates workers 2.. while main opens the store and builds
// the block list. Until main publishes TARGET (the thread count it wants) the spawner stops at PROVISIONAL.
// Work distribution: worker t owns the contiguous slice t of WORK (contiguous so that threads populate page
// tables of different file regions); when done it steals from the other slices. Workers with id >= TARGET
// (spawned before the target was known) exit without work.
struct alignas(64) Slice { std::atomic<int64_t> next; int64_t hi; };
Slice SLICES[MAX_THREADS];
struct alignas(64) Result { __int128 sum; };
Result RES[MAX_THREADS];
alignas(64) std::atomic<int> TARGET{-1};          // -1 = not yet known; set once (release) after WORK/SLICES
alignas(64) std::atomic<int64_t> DONE_BLOCKS{0};  // blocks whose partial sum is published in RES
int NT_MAX = 1;                                    // <num_threads> capped by MAX_THREADS
constexpr int PROVISIONAL = 6;
// Scalar kernel (also the AVX tail). Exact in int64 under the block bound checked in main().
template <bool NEED_DATE>
inline int64_t kernel_scalar(const int16_t* __restrict sd, const int8_t* __restrict di, const int16_t* __restrict qt,
                             const int32_t* __restrict ep, int64_t i, int64_t n) {
    int64_t s = 0;
    for (; i < n; i++) {
        bool m = (di[i] >= DISC_LO) & (di[i] <= DISC_HI) & (qt[i] < QTY_HI);
        if (NEED_DATE) m = m & (sd[i] >= D_LO) & (sd[i] < D_HI);
        s += m ? (int64_t)ep[i] * (int64_t)di[i] : 0;
    }
    return s;
}

// Narrow layout (TPC-H SF1..SF10+): l_shipdate int16, l_discount int8, l_quantity int16, l_extendedprice int32.
// MUL32: 7*max|ep| < 2^31 so ep*disc fits int32 (vpmulld); otherwise 64-bit products (vpmuldq).
template <bool NEED_DATE, bool MUL32>
int64_t kernel_narrow(const int16_t* __restrict sd, const int8_t* __restrict di, const int16_t* __restrict qt,
                      const int32_t* __restrict ep, int64_t n) {
    int64_t i = 0, s = 0;
#ifdef Q6_AVX512
    __m512i acc = _mm512_setzero_si512();
    const __m512i LO = _mm512_set1_epi16((short)D_LO), HI = _mm512_set1_epi16((short)D_HI), Q = _mm512_set1_epi16((short)QTY_HI);
    const __m256i FIVE = _mm256_set1_epi8((char)DISC_LO), SPAN = _mm256_set1_epi8((char)(DISC_HI - DISC_LO));
    for (; i + 32 <= n; i += 32) {
        __m256i d8 = _mm256_loadu_si256((const __m256i*)(di + i));
        __mmask32 m = _mm256_cmple_epu8_mask(_mm256_sub_epi8(d8, FIVE), SPAN);            // 5 <= d <= 7
        m = _mm512_mask_cmplt_epi16_mask(m, _mm512_loadu_si512((const void*)(qt + i)), Q);  // q < 2400
        if (NEED_DATE) {
            __m512i v = _mm512_loadu_si512((const void*)(sd + i));
            m = _mm512_mask_cmpge_epi16_mask(m, v, LO);
            m = _mm512_mask_cmplt_epi16_mask(m, v, HI);
        }
        if (MUL32) {
            for (int k = 0; k < 2; k++) {
                __m512i e = _mm512_loadu_si512((const void*)(ep + i + 16 * k));
                __m512i d = _mm512_cvtepi8_epi32(_mm_loadu_si128((const __m128i*)(di + i + 16 * k)));
                __m512i p = _mm512_maskz_mullo_epi32((__mmask16)(m >> (16 * k)), e, d);
                acc = _mm512_add_epi64(acc, _mm512_cvtepi32_epi64(_mm512_castsi512_si256(p)));
                acc = _mm512_add_epi64(acc, _mm512_cvtepi32_epi64(_mm512_extracti64x4_epi64(p, 1)));
            }
        } else {
            for (int k = 0; k < 4; k++) {
                __m512i e = _mm512_cvtepi32_epi64(_mm256_loadu_si256((const __m256i*)(ep + i + 8 * k)));
                __m512i d = _mm512_cvtepi8_epi64(_mm_loadl_epi64((const __m128i*)(di + i + 8 * k)));
                acc = _mm512_mask_add_epi64(acc, (__mmask8)(m >> (8 * k)), acc, _mm512_mul_epi32(e, d));
            }
        }
    }
    s = _mm512_reduce_add_epi64(acc);
#endif
    return s + kernel_scalar<NEED_DATE>(sd, di, qt, ep, i, n);
}

// Generic kernel: any Int widths, widened to int64 per block; exact __int128 accumulation per row.
struct Generic {
    std::vector<int64_t> sd, di, qt, ep;
    explicit Generic(int64_t br) : sd(br), di(br), qt(br), ep(br) {}
    __int128 run(int64_t b0, int64_t n) {
        SD.decode(b0, n, sd.data()); DI.decode(b0, n, di.data());
        QT.decode(b0, n, qt.data()); EP.decode(b0, n, ep.data());
        __int128 s = 0;
        for (int64_t i = 0; i < n; i++)
            if (sd[i] >= D_LO && sd[i] < D_HI && di[i] >= DISC_LO && di[i] <= DISC_HI && qt[i] < QTY_HI)
                s += (__int128)ep[i] * di[i];
        return s;
    }
};

inline __int128 do_block(int32_t code, std::unique_ptr<Generic>& gen) {
    const bool inside = code < 0;
    const int64_t b = inside ? ~(int64_t)code : code;
    const int64_t b0 = b * BR, n = std::min(NROWS - b0, BR);
    if (PATH == Path::Generic) {
        if (!gen) gen.reset(new Generic(BR));
        return gen->run(b0, n);
    }
    const int16_t* sd = SD.data<int16_t>() + b0; const int8_t* di = DI.data<int8_t>() + b0;
    const int16_t* qt = QT.data<int16_t>() + b0; const int32_t* ep = EP.data<int32_t>() + b0;
    if (PATH == Path::Narrow32)
        return inside ? kernel_narrow<false, true>(sd, di, qt, ep, n) : kernel_narrow<true, true>(sd, di, qt, ep, n);
    return inside ? kernel_narrow<false, false>(sd, di, qt, ep, n) : kernel_narrow<true, false>(sd, di, qt, ep, n);
}

inline void cpu_relax() {
#ifdef Q6_AVX512
    _mm_pause();
#endif
}

void run_worker(int t) {
    int nt;
    while ((nt = TARGET.load(std::memory_order_acquire)) < 0) cpu_relax();
    if (t >= nt) return;
    __int128 total = 0;
    int64_t done = 0;
    std::unique_ptr<Generic> gen;
    for (int k = 0; k < nt; k++) {                    // own slice first, then steal round-robin
        Slice& s = SLICES[(t + k) % nt];
        for (;;) {
            int64_t j = s.next.fetch_add(1, std::memory_order_relaxed);
            if (j >= s.hi) break;
            total += do_block(WORK[j], gen);
            done++;
        }
    }
    RES[t].sum = total;
    if (done) DONE_BLOCKS.fetch_add(done, std::memory_order_release);
}

void* worker(void* arg) { run_worker((int)(intptr_t)arg); return nullptr; }

alignas(4096) char STACKS[MAX_THREADS][STACK_BYTES];   // .bss: only touched pages cost anything

bool start_thread(int id) {
    pthread_attr_t attr;
    pthread_t tid;
    if (pthread_attr_init(&attr) != 0) return false;
    bool ok = pthread_attr_setstack(&attr, STACKS[id], STACK_BYTES) == 0 &&
              pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) == 0 &&
              pthread_create(&tid, &attr, worker, (void*)(intptr_t)id) == 0;
    pthread_attr_destroy(&attr);
    return ok;   // a worker that did not start leaves its slice to be stolen
}

void* spawner(void*) {
    for (int id = 2; id < NT_MAX; id++) {
        int tg;
        while ((tg = TARGET.load(std::memory_order_acquire)) < 0 && id >= std::min(PROVISIONAL, NT_MAX)) cpu_relax();
        if (tg >= 0 && id >= tg) break;
        start_thread(id);
    }
    run_worker(1);
    return nullptr;
}

void print_scaled4(__int128 v) {   // v in units of 1/10000 -> plain decimal with 4 fractional digits
    bool neg = v < 0;
    unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
    unsigned frac = (unsigned)(u % 10000);
    unsigned __int128 ip = u / 10000;
    char dig[48]; int k = 0;
    do { dig[k++] = char('0' + (int)(ip % 10)); ip /= 10; } while (ip);
    char out[64]; int o = 0;
    if (neg) out[o++] = '-';
    while (k) out[o++] = dig[--k];
    out[o++] = '.';
    out[o++] = char('0' + frac / 1000); out[o++] = char('0' + frac / 100 % 10);
    out[o++] = char('0' + frac / 10 % 10); out[o++] = char('0' + frac % 10);
    out[o++] = '\n';
    std::fwrite(out, 1, (size_t)o, stdout);
}

// Exact "does any row qualify" test, used only when the sum is 0 (SUM over no rows is NULL).
bool any_row_qualifies() {
    for (int32_t code : WORK) {
        int64_t b = code < 0 ? ~(int64_t)code : code;
        int64_t b0 = b * BR, e = std::min(NROWS, b0 + BR);
        for (int64_t i = b0; i < e; i++) {
            int64_t sd = SD.get(i), di = DI.get(i), q = QT.get(i);
            if (sd >= D_LO && sd < D_HI && di >= DISC_LO && di <= DISC_HI && q < QTY_HI) return true;
        }
    }
    return false;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: %s <store_dir> <num_threads>\n", argv[0]); return 2; }
    int nt = std::atoi(argv[2]); if (nt < 1) nt = 1;
    NT_MAX = std::min(nt, MAX_THREADS);
    if (NT_MAX >= 2) {   // start the spawner (= worker 1) first, see "Threads" above
        pthread_attr_t attr;
        pthread_t tid;
        if (pthread_attr_init(&attr) == 0) {
            if (pthread_attr_setstack(&attr, STACKS[1], STACK_BYTES) != 0 ||
                pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) != 0 ||
                pthread_create(&tid, &attr, spawner, nullptr) != 0)
                NT_MAX = 1;   // no helper threads at all: main does everything
            pthread_attr_destroy(&attr);
        } else NT_MAX = 1;
    }

    // Zone maps: only l_shipdate's (lineitem is clustered by order date on TPC-H-like data, so it is tight);
    // l_discount / l_quantity zones never prune on TPC-H-like data and would cost 2 extra files.
    static const Spec specs[4] = {{"l_shipdate", true}, {"l_discount", false}, {"l_quantity", false}, {"l_extendedprice", false}};
    open_lineitem(argv[1], specs, COLS, 4, NROWS, BR);
    if (BR <= 0) BR = 16384;   // only the work-unit size; zone maps are used only if their geometry matches
    if (BR > ((int64_t)1 << 30)) violated("block_rows > 2^30");
    const int64_t nblk = (NROWS + BR - 1) / BR;
    if (nblk >= ((int64_t)1 << 31)) violated("too many blocks");

    // Kernel choice from the per-store widths and min/max facts.
    //   Narrow*: per-block int64 sum is exact iff block_rows * 7 * max|ep| < 2^63.
    //   Narrow32 additionally needs 7 * max|ep| < 2^31 (int32 products).
    const __int128 emin = EP.min, emax = EP.max;
    const unsigned __int128 mabs = (unsigned __int128)std::max(emin < 0 ? -emin : emin, emax < 0 ? -emax : emax);
    const bool narrow = SD.width == 2 && DI.width == 1 && QT.width == 2 && EP.width == 4 &&
                        mabs * (unsigned __int128)DISC_HI * (unsigned __int128)BR < ((unsigned __int128)1 << 63);
    PATH = !narrow ? Path::Generic : (mabs * DISC_HI < ((unsigned __int128)1 << 31) ? Path::Narrow32 : Path::Narrow64);

    // Whole-column min/max (facts) can prove that no row qualifies.
    const bool impossible = NROWS == 0 || SD.max < D_LO || SD.min >= D_HI || DI.max < DISC_LO || DI.min > DISC_HI || QT.min >= QTY_HI;
    const bool zs = SD.zone && SD.block_rows == BR && SD.nblocks == nblk;
    if (!impossible) {
        WORK.reserve((size_t)nblk);
        for (int64_t b = 0; b < nblk; b++) {
            bool inside = false;
            if (zs) {
                int64_t mn = SD.zone_min(b), mx = SD.zone_max(b);
                if (mx < D_LO || mn >= D_HI) continue;
                inside = mn >= D_LO && mx < D_HI;
            }
            WORK.push_back(inside ? ~(int32_t)b : (int32_t)b);
        }
    }

    const int64_t W = (int64_t)WORK.size();
    int64_t want = (int64_t)std::lround(std::sqrt((double)W * US_PER_BLOCK / US_PER_THREAD));
    const int T = (int)std::max<int64_t>(1, std::min<int64_t>({(int64_t)NT_MAX, want, W}));
    for (int t = 0; t < T; t++) {
        SLICES[t].next.store(W * t / T, std::memory_order_relaxed);
        SLICES[t].hi = W * (t + 1) / T;
    }
    TARGET.store(T, std::memory_order_release);
    run_worker(0);
    // all blocks are claimed once main's loop ends; wait until every claimed block's sum is published
    while (DONE_BLOCKS.load(std::memory_order_acquire) < W) cpu_relax();

    __int128 sum = 0;
    for (int t = 0; t < T; t++) sum += RES[t].sum;   // workers that did not start / got no block left 0
    if (sum == 0 && !any_row_qualifies()) std::fputs("NULL\n", stdout);
    else print_scaled4(sum);
    std::fflush(stdout);
    _exit(0);   // detached workers may still be in their exit path
}
