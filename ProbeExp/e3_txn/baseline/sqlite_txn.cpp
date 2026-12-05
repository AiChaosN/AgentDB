// SQLite baseline for E3 (semantics: ../TXN_SPEC.md, oracle: ../harness/ref.py).
//   sqlite_txn load <csv_dir> <db_file>
//   sqlite_txn run  <db_file> <stream> [--off|--normal|--fsync]
//   sqlite_txn dump <db_file>
// C API, prepared statements, WAL, exclusive locking, large cache. Durability:
//   --off (default): synchronous=OFF. In WAL mode every commit is written to the WAL with write(), so a committed
//                    transaction survives a crash of the process (the same guarantee the E3 agent must give).
//   --normal:        synchronous=NORMAL, SQLite's usual WAL setting; additionally fsyncs at every checkpoint.
//   --fsync:         synchronous=FULL, fsync at every commit (survives power loss).
// Money is stored as integer cents (as in the reference), so results are exact.
#include <sqlite3.h>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>
#include <fstream>
#include <chrono>

static sqlite3* db;
static void die(const char* what) { fprintf(stderr, "%s: %s\n", what, sqlite3_errmsg(db)); exit(1); }
static void exec(const char* sql) { char* e = nullptr; if (sqlite3_exec(db, sql, nullptr, nullptr, &e) != SQLITE_OK) { fprintf(stderr, "%s: %s\n", sql, e); exit(1); } }
static sqlite3_stmt* prep(const char* sql) { sqlite3_stmt* s; if (sqlite3_prepare_v3(db, sql, -1, SQLITE_PREPARE_PERSISTENT, &s, nullptr) != SQLITE_OK) die(sql); return s; }

static long long cents(const char* s, size_t n) {
    bool neg = n && s[0] == '-'; size_t i = neg; long long a = 0;
    while (i < n && s[i] != '.') a = a * 10 + (s[i++] - '0');
    long long f = 0; int d = 0;
    if (i < n && s[i] == '.') { i++; while (i < n && d < 2) { f = f * 10 + (s[i++] - '0'); d++; } }
    while (d < 2) { f *= 10; d++; }
    long long v = a * 100 + f; return neg ? -v : v;
}
static void money(std::string& o, long long c) {
    if (c < 0) { o += '-'; c = -c; }
    o += std::to_string(c / 100); o += '.'; o += char('0' + (c % 100) / 10); o += char('0' + c % 10);
}
static std::vector<std::pair<const char*, size_t>> split(const char* s, size_t n, char sep) {
    std::vector<std::pair<const char*, size_t>> v; size_t st = 0;
    for (size_t i = 0; i <= n; i++) if (i == n || s[i] == sep) { v.push_back({s + st, i - st}); st = i + 1; }
    return v;
}
static long long num(std::pair<const char*, size_t> f) { return strtoll(std::string(f.first, f.second).c_str(), nullptr, 10); }
static void bt(sqlite3_stmt* s, int i, std::pair<const char*, size_t> f) { sqlite3_bind_text(s, i, f.first, (int)f.second, SQLITE_TRANSIENT); }
static void step_done(sqlite3_stmt* s) { if (sqlite3_step(s) != SQLITE_DONE) die("step"); sqlite3_reset(s); }

static void pragmas(const char* sync) {
    exec("PRAGMA journal_mode=WAL");
    exec((std::string("PRAGMA synchronous=") + sync).c_str());
    exec("PRAGMA locking_mode=EXCLUSIVE");
    exec("PRAGMA cache_size=-4000000");
    exec("PRAGMA mmap_size=8000000000");
    exec("PRAGMA temp_store=MEMORY");
    // optional extra settings for experiments, e.g. SQLITE_EXTRA_PRAGMA="PRAGMA wal_autocheckpoint=0"
    if (const char* extra = getenv("SQLITE_EXTRA_PRAGMA")) exec(extra);
}

static void load(const char* csv, const char* file) {
    if (sqlite3_open(file, &db) != SQLITE_OK) die("open");
    pragmas("OFF");
    exec("CREATE TABLE customer(c_custkey INTEGER PRIMARY KEY, c_name TEXT, c_address TEXT, c_nationkey INTEGER, c_phone TEXT,"
         " c_acctbal INTEGER, c_mktsegment TEXT, c_comment TEXT);"
         "CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY, o_custkey INTEGER, o_orderstatus TEXT, o_totalprice INTEGER,"
         " o_orderdate TEXT, o_orderpriority TEXT, o_clerk TEXT, o_shippriority INTEGER, o_comment TEXT);"
         "CREATE TABLE lineitem(l_orderkey INTEGER, l_partkey INTEGER, l_suppkey INTEGER, l_linenumber INTEGER, l_quantity INTEGER,"
         " l_extendedprice INTEGER, l_discount INTEGER, l_tax INTEGER, l_returnflag TEXT, l_linestatus TEXT, l_shipdate TEXT,"
         " l_commitdate TEXT, l_receiptdate TEXT, l_shipinstruct TEXT, l_shipmode TEXT, l_comment TEXT,"
         " PRIMARY KEY(l_orderkey, l_linenumber)) WITHOUT ROWID;"
         "CREATE TABLE seq(next_orderkey INTEGER);");
    exec("BEGIN");
    struct T { const char* name; int ncol; std::vector<int> money, ints; };
    T ts[] = {{"customer", 8, {5}, {0, 3}}, {"orders", 9, {3}, {0, 1, 7}}, {"lineitem", 16, {4, 5, 6, 7}, {0, 1, 2, 3}}};
    for (auto& t : ts) {
        std::string sql = std::string("INSERT INTO ") + t.name + " VALUES (?";
        for (int i = 1; i < t.ncol; i++) sql += ",?";
        sql += ")";
        sqlite3_stmt* s = prep(sql.c_str());
        std::vector<char> kind(t.ncol, 's');
        for (int i : t.money) kind[i] = 'm';
        for (int i : t.ints) kind[i] = 'i';
        FILE* f = fopen((std::string(csv) + "/" + t.name + ".tbl").c_str(), "r");
        if (!f) { perror(t.name); exit(1); }
        char* line = nullptr; size_t cap = 0; ssize_t n;
        while ((n = getline(&line, &cap, f)) > 0) {
            if (line[n - 1] == '\n') n--;
            auto v = split(line, n, '|');
            for (int i = 0; i < t.ncol; i++) {
                if (kind[i] == 'm') sqlite3_bind_int64(s, i + 1, cents(v[i].first, v[i].second));
                else if (kind[i] == 'i') sqlite3_bind_int64(s, i + 1, num(v[i]));
                else bt(s, i + 1, v[i]);
            }
            step_done(s);
        }
        free(line); fclose(f); sqlite3_finalize(s);
    }
    exec("INSERT INTO seq SELECT max(o_orderkey) + 1 FROM orders");
    exec("CREATE INDEX o_cust ON orders(o_custkey, o_orderdate, o_orderkey)");
    exec("COMMIT");
    exec("PRAGMA wal_checkpoint(TRUNCATE)");
    sqlite3_close(db);
}

static void run(const char* file, const char* stream, const char* sync) {
    if (sqlite3_open(file, &db) != SQLITE_OK) die("open");
    pragmas(sync);
    sqlite3_stmt *begin = prep("BEGIN IMMEDIATE"), *commit = prep("COMMIT");
    sqlite3_stmt *cust_exists = prep("SELECT 1 FROM customer WHERE c_custkey=?");
    sqlite3_stmt *seq_get = prep("SELECT next_orderkey FROM seq"), *seq_inc = prep("UPDATE seq SET next_orderkey=next_orderkey+1");
    sqlite3_stmt *ins_li = prep("INSERT INTO lineitem VALUES (?,?,?,?,?,?,?,?,'N','O',?,?,?,'NONE',?,'new line')");
    sqlite3_stmt *ins_o = prep("INSERT INTO orders VALUES (?,?,'O',?,?,?,?,0,'new order')");
    sqlite3_stmt *bal_add = prep("UPDATE customer SET c_acctbal=c_acctbal+? WHERE c_custkey=?");
    sqlite3_stmt *bal_get = prep("SELECT c_acctbal FROM customer WHERE c_custkey=?");
    sqlite3_stmt *o_get = prep("SELECT o_custkey,o_orderstatus,o_totalprice,o_orderdate FROM orders WHERE o_orderkey=?");
    sqlite3_stmt *li_agg = prep("SELECT count(*), coalesce(sum(l_quantity),0), max(l_shipdate) FROM lineitem WHERE l_orderkey=?");
    sqlite3_stmt *o_exists = prep("SELECT 1 FROM orders WHERE o_orderkey=?");
    sqlite3_stmt *li_ship = prep("UPDATE lineitem SET l_linestatus='F', l_shipdate=? WHERE l_orderkey=? AND l_linestatus='O'");
    sqlite3_stmt *o_ship = prep("UPDATE orders SET o_orderstatus='F' WHERE o_orderkey=?");
    sqlite3_stmt *o_ct = prep("SELECT o_custkey, o_totalprice FROM orders WHERE o_orderkey=?");
    sqlite3_stmt *li_del = prep("DELETE FROM lineitem WHERE l_orderkey=?");
    sqlite3_stmt *o_del = prep("DELETE FROM orders WHERE o_orderkey=?");
    sqlite3_stmt *co = prep("SELECT o_orderkey FROM orders WHERE o_custkey=? ORDER BY o_orderdate DESC, o_orderkey DESC LIMIT ?");

    std::ifstream in(stream);
    std::string ln, out; out.reserve(1 << 20);
    auto row = [](sqlite3_stmt* s) { return sqlite3_step(s) == SQLITE_ROW; };
    while (std::getline(in, ln)) {
        auto p = split(ln.data(), ln.size(), '|');
        std::string t(p[0].first, p[0].second);
        step_done(begin);
        if (t == "NO") {
            long long ck = num(p[1]);
            sqlite3_bind_int64(cust_exists, 1, ck);
            bool ok = row(cust_exists); sqlite3_reset(cust_exists);
            if (!ok) out += "NOCUST";
            else {
                row(seq_get); long long key = sqlite3_column_int64(seq_get, 0); sqlite3_reset(seq_get);
                step_done(seq_inc);
                long long total = 0; int lnno = 0;
                for (auto& it : split(p[5].first, p[5].second, ';')) {
                    auto f = split(it.first, it.second, ',');
                    long long price = cents(f[3].first, f[3].second); total += price;
                    sqlite3_bind_int64(ins_li, 1, key); sqlite3_bind_int64(ins_li, 2, num(f[0])); sqlite3_bind_int64(ins_li, 3, num(f[1]));
                    sqlite3_bind_int64(ins_li, 4, ++lnno); sqlite3_bind_int64(ins_li, 5, cents(f[2].first, f[2].second));
                    sqlite3_bind_int64(ins_li, 6, price); sqlite3_bind_int64(ins_li, 7, cents(f[4].first, f[4].second));
                    sqlite3_bind_int64(ins_li, 8, cents(f[5].first, f[5].second));
                    bt(ins_li, 9, f[6]); bt(ins_li, 10, f[6]); bt(ins_li, 11, f[6]); bt(ins_li, 12, f[7]);
                    step_done(ins_li);
                }
                sqlite3_bind_int64(ins_o, 1, key); sqlite3_bind_int64(ins_o, 2, ck); sqlite3_bind_int64(ins_o, 3, total);
                bt(ins_o, 4, p[2]); bt(ins_o, 5, p[3]); bt(ins_o, 6, p[4]);
                step_done(ins_o);
                sqlite3_bind_int64(bal_add, 1, -total); sqlite3_bind_int64(bal_add, 2, ck); step_done(bal_add);
                out += "NO|"; out += std::to_string(key); out += '|'; money(out, total);
            }
        } else if (t == "PAY") {
            long long ck = num(p[1]);
            sqlite3_bind_int64(bal_add, 1, cents(p[2].first, p[2].second)); sqlite3_bind_int64(bal_add, 2, ck); step_done(bal_add);
            if (sqlite3_changes(db) == 0) out += "NOCUST";
            else {
                sqlite3_bind_int64(bal_get, 1, ck); row(bal_get);
                out += "PAY|"; money(out, sqlite3_column_int64(bal_get, 0)); sqlite3_reset(bal_get);
            }
        } else if (t == "OS") {
            long long ok = num(p[1]);
            sqlite3_bind_int64(o_get, 1, ok);
            if (!row(o_get)) out += "NOTFOUND";
            else {
                out += "OS|"; out += std::to_string(sqlite3_column_int64(o_get, 0)); out += '|';
                out += (const char*)sqlite3_column_text(o_get, 1); out += '|'; money(out, sqlite3_column_int64(o_get, 2)); out += '|';
                out += (const char*)sqlite3_column_text(o_get, 3);
                sqlite3_bind_int64(li_agg, 1, ok); row(li_agg);
                out += '|'; out += std::to_string(sqlite3_column_int64(li_agg, 0)); out += '|'; money(out, sqlite3_column_int64(li_agg, 1)); out += '|';
                if (sqlite3_column_type(li_agg, 2) != SQLITE_NULL) out += (const char*)sqlite3_column_text(li_agg, 2);
                sqlite3_reset(li_agg);
            }
            sqlite3_reset(o_get);
        } else if (t == "SHIP") {
            long long ok = num(p[1]);
            sqlite3_bind_int64(o_exists, 1, ok);
            bool ex = row(o_exists); sqlite3_reset(o_exists);
            if (!ex) out += "NOTFOUND";
            else {
                bt(li_ship, 1, p[2]); sqlite3_bind_int64(li_ship, 2, ok); step_done(li_ship);
                int n = sqlite3_changes(db);
                sqlite3_bind_int64(o_ship, 1, ok); step_done(o_ship);
                out += "SHIP|"; out += std::to_string(n);
            }
        } else if (t == "DEL") {
            long long ok = num(p[1]);
            sqlite3_bind_int64(o_ct, 1, ok);
            if (!row(o_ct)) { sqlite3_reset(o_ct); out += "NOTFOUND"; }
            else {
                long long ck = sqlite3_column_int64(o_ct, 0), tp = sqlite3_column_int64(o_ct, 1); sqlite3_reset(o_ct);
                sqlite3_bind_int64(li_del, 1, ok); step_done(li_del); int n = sqlite3_changes(db);
                sqlite3_bind_int64(o_del, 1, ok); step_done(o_del);
                sqlite3_bind_int64(bal_add, 1, tp); sqlite3_bind_int64(bal_add, 2, ck); step_done(bal_add);
                out += "DEL|"; out += std::to_string(n);
            }
        } else if (t == "CO") {
            sqlite3_bind_int64(co, 1, num(p[1])); sqlite3_bind_int64(co, 2, num(p[2]));
            std::string ks; int n = 0;
            while (row(co)) { if (n++) ks += ','; ks += std::to_string(sqlite3_column_int64(co, 0)); }
            sqlite3_reset(co);
            out += "CO|"; out += std::to_string(n); out += '|'; out += ks;
        } else { fprintf(stderr, "bad line: %s\n", ln.c_str()); exit(1); }
        step_done(commit);
        out += '\n';
        if (out.size() > (1 << 20) - 4096) { fwrite(out.data(), 1, out.size(), stdout); out.clear(); }
    }
    fwrite(out.data(), 1, out.size(), stdout);
    fflush(stdout);
    sqlite3_close(db);
}

// canonical dump (same format as harness/ref.py dump and the agent's `txn dump`), for fast state comparison
static void dump(const char* file) {
    if (sqlite3_open_v2(file, &db, SQLITE_OPEN_READONLY, nullptr) != SQLITE_OK) die("open");
    struct T { const char* name; const char* order; std::vector<int> money; };
    T ts[] = {{"customer", "c_custkey", {5}}, {"orders", "o_orderkey", {3}}, {"lineitem", "l_orderkey, l_linenumber", {4, 5, 6, 7}}};
    std::string out; out.reserve(1 << 22);
    for (auto& t : ts) {
        out += "# "; out += t.name; out += '\n';
        sqlite3_stmt* s = prep((std::string("SELECT * FROM ") + t.name + " ORDER BY " + t.order).c_str());
        int nc = sqlite3_column_count(s); std::vector<char> ism(nc, 0); for (int i : t.money) ism[i] = 1;
        while (sqlite3_step(s) == SQLITE_ROW) {
            for (int i = 0; i < nc; i++) {
                if (i) out += '|';
                if (ism[i]) money(out, sqlite3_column_int64(s, i));
                else if (sqlite3_column_type(s, i) == SQLITE_INTEGER) out += std::to_string(sqlite3_column_int64(s, i));
                else out.append((const char*)sqlite3_column_text(s, i), sqlite3_column_bytes(s, i));
            }
            out += '\n';
            if (out.size() > (1 << 22) - 8192) { fwrite(out.data(), 1, out.size(), stdout); out.clear(); }
        }
        sqlite3_finalize(s);
    }
    fwrite(out.data(), 1, out.size(), stdout); fflush(stdout); sqlite3_close(db);
}

int main(int argc, char** argv) {
    if (argc >= 3 && !strcmp(argv[1], "dump")) { dump(argv[2]); return 0; }
    if (argc >= 4 && !strcmp(argv[1], "load")) load(argv[2], argv[3]);
    else if (argc >= 4 && !strcmp(argv[1], "run")) {
        const char* sync = "OFF";
        if (argc > 4 && !strcmp(argv[4], "--normal")) sync = "NORMAL";
        else if (argc > 4 && !strcmp(argv[4], "--fsync")) sync = "FULL";
        run(argv[2], argv[3], sync);
    }
    else { fprintf(stderr, "usage: sqlite_txn load <csv_dir> <db> | run <db> <stream> [--off|--normal|--fsync]\n"); return 2; }
    return 0;
}
