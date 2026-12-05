// h1: SELECT sum(AdvEngineID), count(*), avg(ResolutionWidth), count(DISTINCT UserID)
//     FROM hits WHERE EventDate >= $1 AND EventDate <= $2
// Usage: ./h1 <store_dir> <num_threads> <first_date> <last_date>
#include "/path/to/AgentDB/ProbeExp/b4_hits/published/store.h"

#include <atomic>
#include <cinttypes>
#include <immintrin.h>
#include <sched.h>

namespace {

constexpr uint64_t CHUNK = 16384;  // max rows per task
constexpr uint64_t SUB = 4096;     // rows per mask block in filtered tasks
#ifndef ROWS_PER_THREAD
#define ROWS_PER_THREAD 250000
#endif

enum Kind : uint8_t { FULL = 0, FILT = 1, SEARCH = 2 };
// FULL: every row of [s,e) matches. FILT: test each row. SEARCH: EventDate is non-decreasing inside [s,e);
// the matching rows are one sub-range found by binary search (done by the worker, in parallel).
struct Task { uint64_t s, e; Kind kind; };

void print_i128(__int128 v, std::string& out) {
  if (v == 0) { out += '0'; return; }
  bool neg = v < 0;
  unsigned __int128 u = neg ? (unsigned __int128)(-(v + 1)) + 1 : (unsigned __int128)v;
  char b[48]; int i = 48;
  while (u) { b[--i] = (char)('0' + (int)(u % 10)); u /= 10; }
  if (neg) b[--i] = '-';
  out.append(b + i, 48 - i);
}

void emit(bool any, __int128 adv, uint64_t cnt, __int128 rwsum, uint64_t users) {
  std::string out;
  if (!any || cnt == 0) { out = "NULL\t0\tNULL\t0\n"; }
  else {
    print_i128(adv, out); out += '\t';
    char b[64];
    snprintf(b, sizeof b, "%" PRIu64 "\t%.17g\t%" PRIu64 "\n", cnt, (double)rwsum / (double)cnt, users);
    out += b;
  }
  fwrite(out.data(), 1, out.size(), stdout);
}

// Sum over rows [s,e) (optionally masked by m[r-s] != 0). FOR: sum of codes; DICT: sum of values.
template <class T>
inline int64_t sum_range(const T* c, const int64_t* dict, uint64_t s, uint64_t e, const uint8_t* m) {
  if (!dict) {
    uint64_t acc = 0;
    if (!m) { for (uint64_t r = s; r < e; r++) acc += c[r]; }
    else { for (uint64_t r = s; r < e; r++) acc += m[r - s] ? (uint64_t)c[r] : 0; }
    return (int64_t)acc;
  }
  int64_t acc = 0;
  if (!m) { for (uint64_t r = s; r < e; r++) acc += dict[c[r]]; }
  else { for (uint64_t r = s; r < e; r++) if (m[r - s]) acc += dict[c[r]]; }
  return acc;
}

struct SpinBarrier {
  std::atomic<int> n{0};
  void wait(int total) {
    n.fetch_add(1, std::memory_order_acq_rel);
    int spins = 0;
    while (n.load(std::memory_order_acquire) < total) {
      if (++spins < 4096) _mm_pause(); else sched_yield();
    }
  }
};

}  // namespace

int main(int argc, char** argv) {
  if (argc != 5) { fprintf(stderr, "usage: %s <store_dir> <num_threads> <first_date> <last_date>\n", argv[0]); return 2; }
  try {
    int nthreads = atoi(argv[2]);
    if (nthreads < 1) nthreads = 1;
    const int64_t a = adb::parse_date(argv[3]), b = adb::parse_date(argv[4]);

    adb::Store st = adb::Store::open(argv[1]);
    const uint64_t n = st.nrows();
    adb::Column dt = st.column("EventDate");
    if (a > b || n == 0) { emit(false, 0, 0, 0, 0); return 0; }
    const uint64_t dlo = dt.lower_code(a), dhi = dt.upper_code(b);  // row matches iff dlo <= code < dhi
    if (dlo >= dhi) { emit(false, 0, 0, 0, 0); return 0; }

    adb::Column adv = st.column("AdvEngineID"), rw = st.column("ResolutionWidth"), uid = st.column("UserID");
    if (adv.is_string() || rw.is_string() || uid.is_string() || dt.is_string())
      throw std::runtime_error("unexpected column type");

    // Exact count from the EventDate histogram when present.
    uint64_t known = UINT64_MAX;
#ifndef TEST_NO_HIST
    if (dt.has_hist()) {
      const uint32_t* h = dt.hist();
      uint64_t c = 0;
      for (uint64_t k = dlo; k < dhi && k < dt.ncodes; k++) c += h[k];
      known = c;
      if (c == 0) { emit(false, 0, 0, 0, 0); return 0; }
    }
#endif
    // Every row matches: answer from the per-store facts (exact SUM, ndistinct), no scan.
    if ((dlo == 0 && dhi >= dt.ncodes) || known == n) {
      emit(true, adv.fact_i128("sum"), n, rw.fact_i128("sum"), uid.ndistinct());
      return 0;
    }

    // ---------------- build row tasks ----------------
    std::vector<Task> tasks;
    uint64_t matched_est = 0;
    bool exact_ranges = true;  // all tasks FULL -> matched_est is the exact count
    auto add_range = [&](uint64_t s, uint64_t e, Kind kind) {
      matched_est += e - s; exact_ranges &= kind == FULL;
      for (uint64_t x = s; x < e; x += CHUNK) tasks.push_back({x, std::min(e, x + CHUNK), kind});
    };
    auto date_lb = [&](uint64_t s, uint64_t e, uint64_t key) -> uint64_t {  // first row in [s,e) with code >= key
      return dt.visit_codes([&](auto* c) -> uint64_t {
        using T = std::remove_const_t<std::remove_pointer_t<decltype(c)>>;
        return (uint64_t)(std::lower_bound(c + s, c + e, key, [](T x, uint64_t v) { return (uint64_t)x < v; }) - c);
      });
    };

    bool done = false, allow_sorted = true;
#ifdef TEST_GENERAL
    allow_sorted = false;
#endif
    if (allow_sorted && dt.sorted()) {  // fact: EventDate codes non-decreasing over the table -> one contiguous range
      uint64_t r0 = date_lb(0, n, dlo), r1 = date_lb(r0, n, dhi);
      if (r1 > r0) add_range(r0, r1, FULL);
      done = true;
    }
    if (allow_sorted && !done && st.has_fact("sort_key")) {
      // fact: rows sorted by (CounterID, EventDate, ...) -> inside each CounterID run EventDate is non-decreasing.
      const std::string& sk = st.fact("sort_key");
      bool prefix_ok = sk.rfind("CounterID,EventDate", 0) == 0 &&
                       (sk.size() == 19 || sk[19] == ',');
      adb::Column cid = st.column("CounterID");
      if (prefix_ok && cid.sorted() && cid.ndistinct() <= std::max<uint64_t>(1, n / 256)) {
        std::vector<std::pair<uint64_t, uint64_t>> runs;
#ifdef TEST_NO_CID_HIST
        if (false) {
#else
        if (cid.has_hist()) {
#endif
          const uint32_t* h = cid.hist();
          uint64_t pos = 0;
          for (uint64_t k = 0; k < cid.ncodes; k++) if (h[k]) { runs.push_back({pos, pos + h[k]}); pos += h[k]; }
          if (pos != n) throw std::runtime_error("ASSUMPTION VIOLATED: CounterID histogram does not sum to nrows");
        } else {
          cid.visit_codes([&](auto* c) {
            uint64_t pos = 0;
            while (pos < n) { uint64_t e = (uint64_t)(std::upper_bound(c + pos, c + n, c[pos]) - c); runs.push_back({pos, e}); pos = e; }
          });
        }
        for (auto& r : runs) add_range(r.first, r.second, SEARCH);  // pieces never cross a run boundary
        done = true;
      }
    }
    if (!done) {  // general path: zone maps on EventDate codes, per-row filter in partial zones
      for (uint64_t z = 0; z < dt.nzones; z++) {
        uint64_t zmin = dt.zone_min(z), zmax = dt.zone_max(z);
        if (zmax < dlo || zmin >= dhi) continue;
        uint64_t s = z * dt.zone_rows, e = std::min(n, s + dt.zone_rows);
        add_range(s, e, (zmin >= dlo && zmax < dhi) ? FULL : FILT);
      }
    }
    if (known != UINT64_MAX && exact_ranges && matched_est != known)
      throw std::runtime_error("ASSUMPTION VIOLATED: row ranges disagree with EventDate histogram");
    if (tasks.empty()) { emit(false, 0, 0, 0, 0); return 0; }

    // ---------------- parallel scan ----------------
    uint64_t want = known != UINT64_MAX ? known : matched_est;
    int T = (int)std::min<uint64_t>((uint64_t)nthreads, std::max<uint64_t>(1, (want + ROWS_PER_THREAD / 2) / ROWS_PER_THREAD));
    T = (int)std::min<uint64_t>((uint64_t)T, tasks.size());
    if (T < 1) T = 1;

    const uint64_t W = (uid.ncodes + 63) / 64;
#ifdef TEST_VEC
    const bool bitmap_mode = false;
#else
    const bool bitmap_mode = uid.ncodes > 0 && uid.ncodes <= (1ull << 40) &&
                             (double)W * 8.0 * T <= 2.0e9;
#endif
    const int64_t* adv_dict = adv.enc == adb::Enc::DICT ? adv.int_dict() : nullptr;
    const int64_t* rw_dict = rw.enc == adb::Enc::DICT ? rw.int_dict() : nullptr;

    std::vector<uint64_t*> bms(T, nullptr);
    // One anonymous zero-filled mapping for all per-thread bitmaps (no zeroing, no per-thread malloc arenas);
    // each thread faults in only its own slice.
    const uint64_t Wpad = (W + 511) & ~(uint64_t)511;  // 4 KB multiple per thread
    uint64_t* bm_base = nullptr;
    if (bitmap_mode) {
      void* p = mmap(nullptr, (size_t)Wpad * 8 * T, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
      if (p == MAP_FAILED) throw std::runtime_error("mmap of bitmaps failed");
      bm_base = (uint64_t*)p;
    }
    std::vector<std::vector<std::vector<uint64_t>>> buckets(T);  // vector mode: [thread][dest]
    std::vector<int64_t> r_adv(T), r_rw(T);
    std::vector<uint64_t> r_cnt(T), r_users(T);
    std::atomic<uint64_t> next{0};
    SpinBarrier bar;

    auto worker = [&](int t) {
      uint64_t* bm = nullptr;
      if (bitmap_mode) { bm = bm_base + (size_t)t * Wpad; bms[t] = bm; }
      else buckets[t].assign(T, {});
      auto& bk = buckets[t];
      int64_t sadv = 0, srw = 0; uint64_t cnt = 0;
      alignas(64) uint8_t mask[SUB];
      auto process = [&](uint64_t s, uint64_t e, const uint8_t* m) {
        sadv += adv.visit_codes([&](auto* c) { return sum_range(c, adv_dict, s, e, m); });
        srw += rw.visit_codes([&](auto* c) { return sum_range(c, rw_dict, s, e, m); });
        uid.visit_codes([&](auto* c) {
          if (bitmap_mode) {
            if (!m) {
              uint64_t r = s;
              for (; r + 4 <= e; r += 4) {  // 4 independent read-modify-writes per iteration (~20% faster)
                uint64_t x0 = c[r], x1 = c[r + 1], x2 = c[r + 2], x3 = c[r + 3];
                bm[x0 >> 6] |= 1ull << (x0 & 63); bm[x1 >> 6] |= 1ull << (x1 & 63);
                bm[x2 >> 6] |= 1ull << (x2 & 63); bm[x3 >> 6] |= 1ull << (x3 & 63);
              }
              for (; r < e; r++) { uint64_t x = c[r]; bm[x >> 6] |= 1ull << (x & 63); }
            }
            else for (uint64_t r = s; r < e; r++) if (m[r - s]) { uint64_t x = c[r]; bm[x >> 6] |= 1ull << (x & 63); }
          } else {
            for (uint64_t r = s; r < e; r++) if (!m || m[r - s]) {
              uint64_t x = c[r];
              bk[(size_t)((((x * 0x9E3779B97F4A7C15ull) >> 32) * (uint64_t)T) >> 32)].push_back(x);
            }
          }
        });
      };
      for (;;) {
        uint64_t i = next.fetch_add(1, std::memory_order_relaxed);
        if (i >= tasks.size()) break;
        const Task& tk = tasks[i];
        if (tk.kind == FULL) { process(tk.s, tk.e, nullptr); cnt += tk.e - tk.s; continue; }
        if (tk.kind == SEARCH) {
          uint64_t r0 = date_lb(tk.s, tk.e, dlo), r1 = date_lb(r0, tk.e, dhi);
          if (r1 > r0) { process(r0, r1, nullptr); cnt += r1 - r0; }
          continue;
        }
        for (uint64_t s = tk.s; s < tk.e; s += SUB) {
          uint64_t e = std::min(tk.e, s + SUB);
          uint64_t span = dhi - dlo, k = 0;
          dt.visit_codes([&](auto* c) {
            for (uint64_t r = s; r < e; r++) { uint8_t v = ((uint64_t)c[r] - dlo) < span; mask[r - s] = v; k += v; }
          });
          if (k) { cnt += k; process(s, e, mask); }
        }
      }
      r_adv[t] = sadv; r_rw[t] = srw; r_cnt[t] = cnt;
      if (T > 1) bar.wait(T);
      // phase 2: count distinct users over this thread's share
      uint64_t users = 0;
      if (bitmap_mode) {
        uint64_t w0 = W * t / T, w1 = W * (t + 1) / T;
        for (uint64_t w = w0; w < w1; w++) {
          uint64_t x = 0;
          for (int j = 0; j < T; j++) x |= bms[j][w];
          users += (uint64_t)__builtin_popcountll(x);
        }
      } else {
        std::vector<uint64_t> v;
        size_t tot = 0;
        for (int j = 0; j < T; j++) tot += buckets[j][t].size();
        v.reserve(tot);
        for (int j = 0; j < T; j++) v.insert(v.end(), buckets[j][t].begin(), buckets[j][t].end());
        std::sort(v.begin(), v.end());
        users = (uint64_t)(std::unique(v.begin(), v.end()) - v.begin());
      }
      r_users[t] = users;
    };

    std::vector<std::thread> th;
    th.reserve(T);
    for (int t = 1; t < T; t++) th.emplace_back(worker, t);
    worker(0);
    for (auto& x : th) x.join();

    __int128 sadv = 0, srw = 0; uint64_t cnt = 0, users = 0;
    for (int t = 0; t < T; t++) { sadv += r_adv[t]; srw += r_rw[t]; cnt += r_cnt[t]; users += r_users[t]; }
    if (known != UINT64_MAX && cnt != known)
      throw std::runtime_error("ASSUMPTION VIOLATED: scanned row count disagrees with EventDate histogram");
    if (!adv_dict) sadv += (__int128)adv.base * cnt;
    if (!rw_dict) srw += (__int128)rw.base * cnt;
    emit(cnt > 0, sadv, cnt, srw, users);
    // bitmaps are freed at process exit
    return 0;
  } catch (const std::exception& e) {
    const char* w = e.what();
    fprintf(stderr, "%s\n", w);
    return strncmp(w, "ASSUMPTION VIOLATED", 19) == 0 ? 3 : 1;
  }
}
