// dump.cpp -- prints table "hits" of an AgentDB store in the raw TSV spelling of DATA_HITS.md.
// usage: dump <store_dir> hits [num_threads]
#include "store.h"

#include <atomic>
#include <mutex>
#include <unordered_map>

using namespace adb;

static char* put_i64(char* o, int64_t v) {
  char tmp[24]; int n = 0;
  uint64_t u = v < 0 ? 0 - (uint64_t)v : (uint64_t)v;
  do { tmp[n++] = (char)('0' + u % 10); u /= 10; } while (u);
  if (v < 0) *o++ = '-';
  while (n) *o++ = tmp[--n];
  return o;
}

struct Col {
  Column c;
  // pre-rendered text per code (escaped); used for strings and for small integer code spaces
  std::vector<uint64_t> off; std::vector<char> txt; bool pre = false;
};

int main(int argc, char** argv) {
  if (argc < 3 || std::string(argv[2]) != "hits") { fprintf(stderr, "usage: dump <store_dir> hits [threads]\n"); return 1; }
  int T = argc > 3 ? atoi(argv[3]) : (int)std::thread::hardware_concurrency();
  if (T < 1) T = 1; if (T > 64) T = 64;
  try {
    Store st = Store::open(argv[1]);
    auto names = st.column_names();
    const uint64_t N = st.nrows();
    std::vector<Col> cols(names.size());
    for (size_t i = 0; i < names.size(); i++) {
      Col& C = cols[i]; C.c = st.column(names[i]);
      auto render = [&](uint64_t n, auto&& textof) {
        C.off.assign(n + 1, 0); std::string tmp;
        for (uint64_t k = 0; k < n; k++) { textof(k, tmp); C.txt.insert(C.txt.end(), tmp.begin(), tmp.end()); C.off[k + 1] = C.txt.size(); }
        C.pre = true;
      };
      if (C.c.is_string()) {
        StrDict::Plain P = C.c.str_dict().materialize(T);
        render(C.c.ncodes, [&](uint64_t k, std::string& o) {
          o.clear(); auto s = P.get(k);
          for (char ch : s) { if (ch == '\\') o += "\\\\"; else if (ch == '\t') o += "\\t"; else if (ch == '\n') o += "\\n"; else o += ch; }
        });
      } else if (C.c.ncodes <= 65536) {
        render(C.c.ncodes, [&](uint64_t k, std::string& o) {
          int64_t v = C.c.value_of(k); char b[32]; char* e;
          if (C.c.type == Type::DATE) { format_date(v, b); e = b + 10; }
          else if (C.c.type == Type::TIMESTAMP) { format_timestamp(v, b); e = b + 19; }
          else e = put_i64(b, v);
          o.assign(b, e);
        });
      }
    }
    // non-canonical integer spellings (rare)
    std::unordered_map<uint64_t, std::string> exc;
    for (auto& x : st.spelling_exceptions()) exc[x.row * 128 + (uint64_t)x.col] = x.text;
    const uint64_t BLK = 32768;
    const uint64_t nb = (N + BLK - 1) / BLK;
    std::atomic<uint64_t> next{0};
    std::mutex outm;
    auto worker = [&]() {
      std::vector<char> buf;
      for (;;) {
        uint64_t b = next.fetch_add(1);
        if (b >= nb) break;
        uint64_t r0 = b * BLK, r1 = std::min(N, r0 + BLK);
        buf.clear();
        for (uint64_t r = r0; r < r1; r++) {
          for (size_t i = 0; i < cols.size(); i++) {
            const Col& C = cols[i];
            if (buf.capacity() - buf.size() < 64) buf.reserve(buf.capacity() * 2 + 4096);
            if (!exc.empty()) {
              auto it = exc.find(r * 128 + i);
              if (it != exc.end()) { buf.insert(buf.end(), it->second.begin(), it->second.end()); buf.push_back(i + 1 == cols.size() ? '\n' : '\t'); continue; }
            }
            uint64_t code = C.c.code(r);
            if (C.pre) {
              buf.insert(buf.end(), C.txt.data() + C.off[code], C.txt.data() + C.off[code + 1]);
            } else {
              int64_t v = C.c.value_of(code); char tmp[32]; char* e;
              if (C.c.type == Type::DATE) { format_date(v, tmp); e = tmp + 10; }
              else if (C.c.type == Type::TIMESTAMP) { format_timestamp(v, tmp); e = tmp + 19; }
              else e = put_i64(tmp, v);
              buf.insert(buf.end(), tmp, e);
            }
            buf.push_back(i + 1 == cols.size() ? '\n' : '\t');
          }
        }
        std::lock_guard<std::mutex> l(outm);
        size_t done = 0;
        while (done < buf.size()) {
          ssize_t w = write(1, buf.data() + done, buf.size() - done);
          if (w <= 0) { perror("dump: write"); exit(3); }
          done += (size_t)w;
        }
      }
    };
    std::vector<std::thread> th;
    for (int t = 1; t < T; t++) th.emplace_back(worker);
    worker();
    for (auto& x : th) x.join();
  } catch (std::exception& e) {
    fprintf(stderr, "dump: %s\n", e.what());
    return 2;
  }
  return 0;
}
