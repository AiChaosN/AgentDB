// pathlog.h -- instrumentation helper for the path-logging copies of the query programs (ProbeExp/pathlog).
//
// The instrumented copies write one line per decision to stderr:
//     PATH <label>=<fast|general|refuse>
// and never touch stdout. A label is printed once per process (decisions that are re-evaluated per thread or
// per block are deduplicated; if the same label were ever decided with two different values, both lines appear,
// which run_pathlog.py reports as a conflict).
//
//   fast     the fact / store metadata was read from the opened store, holds, and the fact-dependent code is used
//   general  the fact is absent or false (or a sanity check failed) and the fallback code is used
//   refuse   the program is about to exit with code 3 "ASSUMPTION VIOLATED"
//
// Thread-safe, no allocation, no stdio buffering (plain write(2)).
#pragma once
#include <atomic>
#include <cstdio>
#include <cstring>
#include <unistd.h>

namespace pathlog {

struct Registry {
    std::atomic_flag lock = ATOMIC_FLAG_INIT;
    int n = 0;
    char seen[128][96];   // "<label>=<value>"
};
inline Registry& registry() { static Registry r; return r; }

inline void emit(const char* label, const char* value) {
    char key[96];
    std::snprintf(key, sizeof key, "%s=%s", label, value);
    Registry& r = registry();
    while (r.lock.test_and_set(std::memory_order_acquire)) { }
    bool dup = false;
    for (int i = 0; i < r.n; i++) if (std::strcmp(r.seen[i], key) == 0) { dup = true; break; }
    if (!dup) {
        if (r.n < 128) { std::memcpy(r.seen[r.n], key, sizeof key); r.n++; }
        char line[112];
        int k = std::snprintf(line, sizeof line, "PATH %s\n", key);
        if (k > 0) { ssize_t w = ::write(2, line, (size_t)k); (void)w; }
    }
    r.lock.clear(std::memory_order_release);
}
// fact-gated choice between a fact-dependent path and its fallback
inline bool decide(const char* label, bool holds) { emit(label, holds ? "fast" : "general"); return holds; }
// fact that the program requires: holds -> it is relied on; otherwise the caller exits with code 3
inline bool require(const char* label, bool holds) { emit(label, holds ? "fast" : "refuse"); return holds; }
// format / layout sanity check whose failure selects the fallback: logged only when it fails
inline bool check(const char* label, bool holds) { if (!holds) emit(label, "general"); return holds; }

}  // namespace pathlog

#define PL_FAST(label) pathlog::emit(label, "fast")
#define PL_GENERAL(label) pathlog::emit(label, "general")
#define PL_REFUSE(label) pathlog::emit(label, "refuse")
#define PL_DECIDE(label, cond) pathlog::decide(label, (cond))
#define PL_REQUIRE(label, cond) pathlog::require(label, (cond))
#define PL_CHECK(label, cond) pathlog::check(label, (cond))
