#!/usr/bin/env python3
"""Create the path-logging copies of the ten parameterized query programs.

   instrument.py [--no-build]

For every program <set>/agents/<q>/ (set = param, param_m2; q = q01 q06 q03 q09 q18) the sources (<q>.cpp, the local
store header if any, build.sh) are copied to ProbeExp/pathlog/<set>/<q>/ and <q>.cpp is patched: every patch only ADDS
calls of pathlog.h (PL_DECIDE / PL_REQUIRE / PL_CHECK / PL_FAST / PL_GENERAL / PL_REFUSE), which write
"PATH <label>=<fast|general|refuse>" lines to stderr. No original statement is removed or reordered; conditions that
are wrapped in PL_DECIDE(...) / PL_REQUIRE(...) / PL_CHECK(...) keep their value and their short-circuit order.
Every patch must match its anchor exactly the stated number of times, otherwise the script stops.
The originals are never written to. The copy is built with its unchanged build.sh (original compiler flags).
"""
import os, shutil, subprocess, sys

HERE = os.path.dirname(os.path.abspath(__file__))
X = os.path.abspath(os.path.join(HERE, ".."))
INC = '#include "../../pathlog.h"   // [pathlog] instrumentation: PATH lines on stderr\n'


class Patch:
    def __init__(self, path):
        self.path = path
        self.s = open(path).read()
        self.n = 0

    def sub(self, old, new, count=1):
        k = self.s.count(old)
        if k != count:
            sys.exit(f"{self.path}: anchor occurs {k}x, expected {count}x:\n---\n{old}\n---")
        self.s = self.s.replace(old, new)
        self.n += count

    def after(self, anchor, add, count=1): self.sub(anchor, anchor + add, count)
    def before(self, anchor, add, count=1): self.sub(anchor, add + anchor, count)

    def refuse(self, msg, label, count=1):
        """violated("msg"...) -> PL_REFUSE("label"), violated("msg"...)   (one expression statement, same control flow)"""
        self.sub(f'violated("{msg}"', f'PL_REFUSE("{label}"), violated("{msg}"', count)

    def write(self, out):
        open(out, "w").write(self.s)


# ----------------------------------------------------------------------------------------------------------------
def param_q01(p):
    p.after('#include "store.h"   // local copy of published/store.h with a lazy-mapping constructor\n', INC)
    p.refuse("internal: group coverage mismatch", "internal.group_coverage")
    p.refuse("decimal arithmetic overflow beyond 128 bits", "overflow.int128", 2)
    p.after('    if (lite_open(argv[1], lite, &rows, &block) && !std::getenv("Q01_NO_LITE")) {\n',
            '        PL_FAST("reader.lite_catalog");\n')
    p.after('    } else {   // general reader (e.g. dictionary-encoded flag columns)\n',
            '        PL_GENERAL("reader.lite_catalog");\n')
    p.refuse("block_rows <= 0", "format.block_rows")
    p.refuse("numeric/date lineitem column not enc=int with n=rows", "format.numeric_enc_int")
    p.refuse("l_returnflag/l_linestatus not char1/dict", "enc.flags_char1")
    p.refuse("zone map geometry", "format.zone_geometry")
    p.after('                C.rf->enc == adb::Enc::Char1 && C.ls->enc == adb::Enc::Char1;\n',
            '    const bool pl_w = C.ship->width == 2 && C.q->width == 2 && C.ep->width == 4 && C.d->width == 1 && C.t->width == 1;\n'
            '    PL_DECIDE("col_widths", pl_w);\n'
            '    PL_DECIDE("enc.flags_char1", C.rf->enc == adb::Enc::Char1 && C.ls->enc == adb::Enc::Char1);\n'
            '    const bool pl_pre = fast;   // widths and encodings fit the SIMD kernel\n')
    p.after('    if (C.B > (int64_t)1 << 20) fast = false;\n',
            '    if (pl_pre) PL_DECIDE("minmax.arith_bound", fast);\n')
    p.after('    if (C.rows > 0) {\n',
            '        PL_DECIDE("zone.l_shipdate", C.ship->zone != nullptr);\n')
    p.after('        if (fast) {\n',
            '            if (!blocks.empty()) { PL_DECIDE("zone.l_returnflag", C.rf->zone != nullptr); PL_DECIDE("zone.l_linestatus", C.ls->zone != nullptr); }\n')


def param_q06(p):
    p.after('typedef __int128 i128;\n', INC)
    p.before('die(3, "ASSUMPTION VIOLATED: %s", "store format is not adb1");', 'PL_REFUSE("format.store_adb1"), ')
    p.before('die(3, "ASSUMPTION VIOLATED: %s", "lineitem table line missing");', 'PL_REFUSE("format.table_line"), ')
    p.before('die(3, "ASSUMPTION VIOLATED: lineitem.%s missing from catalog", c.name);', 'PL_REFUSE("format.column_missing"), ')
    p.before('die(3, "ASSUMPTION VIOLATED: lineitem.%s is not an Int-encoded column", c.name);', 'PL_REFUSE("format.numeric_enc_int"), ')
    p.before('die(3, "ASSUMPTION VIOLATED: lineitem.%s has n != rows", c.name);', 'PL_REFUSE("format.column_rows"), ')
    p.before('die(3, "ASSUMPTION VIOLATED: lineitem.%s has min > max", c.name);', 'PL_REFUSE("format.minmax_order"), ')
    p.after('    Col &SD = L.cols[0], &DC = L.cols[1], &QT = L.cols[2], &EP = L.cols[3];\n',
            '    PL_DECIDE("minmax.l_shipdate", SD.has_min && SD.has_max);\n'
            '    PL_DECIDE("minmax.l_discount", DC.has_min && DC.has_max);\n'
            '    PL_DECIDE("minmax.l_quantity", QT.has_min && QT.has_max);\n')
    p.sub('    if (empty) finish(0, 0);\n',
          '    if (empty) { PL_FAST("plan.empty_result_shortcut"); finish(0, 0); }\n')
    p.before('    // Candidate blocks from the zone maps (exact per-block min/max). A zone map is consulted only if its\n',
             '    { const bool pl_w = SD.width == 2 && DC.width == 1 && QT.width == 2 && EP.width == 4;\n'
             '      PL_DECIDE("col_widths", pl_w);\n'
             '      if (pl_w) { PL_DECIDE("minmax.arith_bound", fits64); if (fast) PL_DECIDE("minmax.product_fits_int32", mul32); } }\n')
    p.after('    const bool zqt = (B.qhi < QT.max) && L.map_zone(QT);\n',
            '    PL_DECIDE("zone.l_shipdate", zsd);\n'
            '    if (B.clo > DC.min || B.chi < DC.max) PL_DECIDE("zone.l_discount", zdc);\n'
            '    if (B.qhi < QT.max) PL_DECIDE("zone.l_quantity", zqt);\n')
    p.sub('    if (nc == 0) finish(0, 0);\n',
          '    if (nc == 0) { PL_FAST("plan.empty_result_shortcut"); finish(0, 0); }\n')


def param_q03(p):
    p.after('#include "store_lazy.h"   // published store.h + column filter (see header)\n', INC)
    p.sub('if (!O.fact_true("pk_unique")) violated(', 'if (!PL_REQUIRE("pk_unique.orders", O.fact_true("pk_unique"))) violated(')
    p.sub('if (O.fact("fk_rowid.o_custkey") != "o_custkey_row" || !O.has("o_custkey_row")) violated(',
          'if (!PL_REQUIRE("fk_rowid.o_custkey", !(O.fact("fk_rowid.o_custkey") != "o_custkey_row" || !O.has("o_custkey_row")))) violated(')
    p.refuse("o_custkey_row not int32", "format.rowid_int32")
    p.refuse("expected integer encoding for a numeric/date column", "format.numeric_enc_int")
    p.before('    if (mseg.enc == adb::Enc::Dict) {\n', '    PL_DECIDE("enc.c_mktsegment", mseg.enc == adb::Enc::Dict);\n')
    p.before('        if (have_csr) {\n            const adb::Column& lo_c = O.col("li_offsets");\n',
             '        if (PL_DECIDE("li_offsets", O.fact_true("li_offsets") && O.has("li_offsets"))) PL_DECIDE("fk_valid.l_orderkey", L.fact_true("fk_valid.l_orderkey"));\n')
    p.refuse("li_offsets layout", "format.li_offsets_layout")
    p.refuse("li_offsets[n] != lineitem rows", "format.li_offsets_cover")
    p.before('            std::atomic<int64_t> next{r_lo};\n',
             '            PL_DECIDE("sorted.o_orderdate", sorted);\n'
             '            PL_DECIDE("spread.l_shipdate-o_orderdate", have_spread);\n'
             '            { const bool pl_w = lship.width == 2 && lep.width == 4 && ldisc.width == 1;\n'
             '              PL_DECIDE("col_widths", pl_w);\n'
             '              if (pl_w) PL_DECIDE("minmax.arith_bound", small);\n'
             '              if (fastw && sorted) PL_DECIDE("minmax.positive_terms", pos); }\n')
    p.after('            // General path without CSR offsets: scan lineitem, join through l_orderkey_row (-1 = unresolved).\n',
            '            PL_GENERAL("plan.general_path");\n')
    p.refuse("lineitem.l_orderkey_row missing", "format.l_orderkey_row_missing")
    p.refuse("l_orderkey_row not int32", "format.rowid_int32")
    p.before('    emit_and_exit(res, oprio);   // no customer has segment $1: empty result\n',
             '    PL_FAST("plan.empty_result_shortcut");\n')


def param_q09(p):
    p.after('#include "store_q09.h"\n', INC)
    p.sub('if (!t->fact_true("pk_unique")) violated(',
          'if (!PL_REQUIRE(("pk_unique." + t->name).c_str(), t->fact_true("pk_unique"))) violated(')
    p.refuse("rowid column width != 4", "format.rowid_int32", 3)
    p.after('    q.pname = &P.col("p_name");\n',
            '    if (!q.needle.empty()) PL_DECIDE("enc.p_name", q.pname->enc == adb::Enc::Str || q.pname->enc == adb::Enc::Dict);\n')
    p.after('    if (q.fused) q.pso = P.col("ps_offsets").data<int32_t>();\n',
            '    if (PL_DECIDE("ps_offsets", q.fused)) PL_DECIDE("fk_valid.ps_suppkey", q.ps_supp_valid);\n')
    p.before('        if (range <= (int64_t)1 << 20) {\n',
             '        PL_DECIDE("minmax.o_orderdate", range <= (int64_t)1 << 20);\n')
    p.sub('if (ngroups > ((int64_t)1 << 22)) violated(',
          'if (!PL_REQUIRE("minmax.group_domain", !(ngroups > ((int64_t)1 << 22)))) violated(')
    p.after('                L.sc->enc == adb::Enc::Int && L.sc->width == 4 && od.enc == adb::Enc::Int && od.width == 2;\n',
            '    PL_DECIDE("fk_valid.l_partkey,l_suppkey", L.psr_valid);\n'
            '    PL_DECIDE("minmax.arith_bound", acc64);\n'
            '    PL_DECIDE("col_widths", L.ep->enc == adb::Enc::Int && L.ep->width == 4 && L.disc->enc == adb::Enc::Int && L.disc->width == 1 &&\n'
            '              L.qty->enc == adb::Enc::Int && L.qty->width == 2 && L.sc->enc == adb::Enc::Int && L.sc->width == 4 &&\n'
            '              od.enc == adb::Enc::Int && od.width == 2);\n'
            '    if (fast) PL_DECIDE("fk_valid.l_suppkey", q.l_supp != nullptr);\n')
    p.after('    if (LT.block_rows != 16384 && L.od_sorted) L.od_sorted = false;   // zone blocks must match our morsels\n',
            '    if (PL_DECIDE("sorted.o_orderdate", od.sorted)) PL_DECIDE("zone.l_orderkey_row", L.od_sorted && lor.zone != nullptr);\n')
    p.after('        bool lsup = q.l_supp && (double)q.ps_matched.load() > q.lsup_frac * (double)q.nps;\n',
            '        if (fast) pathlog::emit(lsup ? "plan.supplier_via_l_suppkey_row" : "plan.supplier_via_partsupp", "fast");\n')


def param_q18(p):
    p.after('#include "store_lazy.h"   // copy of the published store.h + lazy per-column mapping\n', INC)
    p.sub('if (!O.fact_true("pk_unique")) violated(', 'if (!PL_REQUIRE("pk_unique.orders", O.fact_true("pk_unique"))) violated(')
    p.sub('if (!C.fact_true("pk_unique")) violated(', 'if (!PL_REQUIRE("pk_unique.customer", C.fact_true("pk_unique"))) violated(')
    p.refuse("unexpected column encoding", "format.column_layout")
    p.sub('if (m * (unsigned __int128)std::max<int64_t>(nL, 1) > (unsigned __int128)INT64_MAX) violated(',
          'if (!PL_REQUIRE("minmax.arith_bound", !(m * (unsigned __int128)std::max<int64_t>(nL, 1) > (unsigned __int128)INT64_MAX))) violated(')
    p.before('    // Threads: at most num_threads, tree-spawned only while unclaimed chunks remain (see parallel()).\n',
             '    PL_DECIDE("li_offsets", csr);\n')
    p.after('        const int32_t nmin = (int32_t)std::max<int64_t>(1, nmin64);\n',
            '        PL_DECIDE("minmax.l_quantity", qty.max > 0);\n'
            '        PL_DECIDE("col_widths", qty.width == 2 && price.width == 4);\n')
    p.after('        // General path: per-order sums by scatter-add over l_orderkey_row (-1 = lineitem without order: skipped).\n',
            '        PL_GENERAL("plan.general_path");\n')
    p.refuse("l_orderkey_row layout", "format.l_orderkey_row_layout")
    p.after('        const bool dense = C.fact_true("pk_dense") && C.has_fact("pk_base") && C.fact("pk") == "c_custkey";\n',
            '        PL_DECIDE("pk_dense.customer", dense);\n')


def m2_q01(p):
    p.after('typedef unsigned __int128 u128;\n', INC)
    p.refuse("catalog.txt: store format is not adb1", "format.store_adb1")
    p.refuse("catalog.txt: no table lineitem", "format.table_line")
    p.refuse("catalog.txt: lineitem rows < 0", "format.table_line")
    p.refuse("catalog.txt: a required lineitem column is missing", "format.column_missing")
    p.refuse("a lineitem column is not row-aligned (n != rows)", "format.column_rows")
    p.refuse("l_returnflag/l_linestatus is not enc=char1 width=1", "enc.flags_char1")
    p.refuse("a numeric/date column is not enc=int with width 1/2/4/8", "format.numeric_enc_int")
    p.refuse("l_shipdate is not sql=DATE", "format.sql_type")
    p.refuse("a decimal column is not sql=DECIMAL scale=2", "format.sql_type")
    p.refuse("catalog.txt: lineitem block size <= 0", "format.block_rows")
    p.refuse("an aggregate exceeds the DECIMAL(38) / 128-bit range", "overflow.int128")
    p.after('    load_catalog(argv[1], c);\n', '    PL_FAST("enc.flags_char1");\n')
    # data-dependent fallback inside the SIMD path: more than MAXG (12) distinct groups in one <=16384-row range
    p.after('            if (G == MAXG) {   // too many groups for the vector kernel: finish this range row by row\n',
            '                PL_GENERAL("plan.groups_scalar_fallback");\n')
    p.sub('        if (cutoff < tmin) _exit(0);', '        if (cutoff < tmin) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }')
    p.sub('        if (c.sd.has_min && cutoff < c.sd.min) _exit(0);',
          '        PL_DECIDE("minmax.l_shipdate", c.sd.has_min && c.sd.has_max);\n'
          '        if (c.sd.has_min && cutoff < c.sd.min) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }')
    p.before('    c.gp.q = (const int16_t*)c.qty.v; c.gp.e = (const int32_t*)c.ep.v;',
             '{ const bool pl_w = HAVE_FAST && c.qty.width == 2 && c.ep.width == 4 && c.disc.width == 1 && c.tax.width == 1 && (c.sd.width == 2 || c.sd.width == 4);\n'
             '      PL_DECIDE("col_widths", pl_w);\n'
             '      if (pl_w) PL_DECIDE("minmax.arith_bound", c.fast); }\n')
    p.before('    c.work.reserve((size_t)c.nblocks);\n',
             '    if (!all_full) PL_DECIDE("zone.l_shipdate", c.sd.z != nullptr);\n')
    p.sub('    if (nw == 0) _exit(0);\n',
          '    if (nw == 0) { PL_FAST("plan.empty_result_shortcut"); _exit(0); }\n'
          '    if (c.fast) { PL_DECIDE("zone.l_returnflag", c.rf.z != nullptr); PL_DECIDE("zone.l_linestatus", c.ls.z != nullptr); }\n')


def m2_q06(p):
    p.after('typedef unsigned __int128 u128;\n', INC)
    p.refuse("value file size differs from n*width: ", "format.value_file_size")
    p.refuse("catalog.txt: store format is not adb1", "format.store_adb1")
    p.refuse("catalog.txt: table lineitem / rows not found", "format.table_line")
    p.refuse("catalog.txt: block size of lineitem not found", "format.block_rows")
    p.refuse("catalog.txt: column not found: lineitem.", "format.column_missing")
    p.refuse("unexpected SQL type of lineitem.", "format.sql_type")
    p.refuse("column is not enc=int: lineitem.", "format.numeric_enc_int")
    p.refuse("unsupported width of lineitem.", "format.numeric_enc_int")
    p.refuse("column length differs from table rows: lineitem.", "format.column_rows")
    p.refuse("DECIMAL column without scale=2: lineitem.", "format.sql_type")
    p.refuse("more than 2^31 blocks in lineitem", "format.too_many_blocks")
    p.refuse("zone map size differs from nblocks*16: ", "format.zone_size")
    p.before('    if (A >= B || dlo > dhi) emit_null();\n',
             '    PL_DECIDE("minmax.l_shipdate", ship.has_min && ship.has_max);\n'
             '    PL_DECIDE("minmax.l_discount", disc.has_min && disc.has_max);\n'
             '    PL_DECIDE("minmax.l_quantity", qty.has_min && qty.has_max);\n')
    for cond in ('A >= B || dlo > dhi', 'A > smax || B <= smin', 'dlo > dmax || dhi < dmin', 'Q <= qmin', 'ntasks == 0'):
        p.sub(f'    if ({cond}) emit_null();\n', f'    if ({cond}) {{ PL_FAST("plan.empty_result_shortcut"); emit_null(); }}\n')
    p.after('    } else if (ship.zone) {\n', '        PL_FAST("zone.l_shipdate");\n')
    p.before('        any_date = true;\n        for (int64_t b = 0; b < nblocks; b++) tasks[ntasks++] = ((uint64_t)b << 1) | 1;\n',
             '        PL_GENERAL("zone.l_shipdate");\n')
    p.after('    G.fast = disc.width == 1 && ep.width == 4 && (!G.use_qty || qty.width == 2) && (!any_date || ship.width == 2);\n',
            '    PL_DECIDE("col_widths", G.fast);\n')


def m2_q03(p):
    p.after('typedef __int128 i128;\n', INC)
    # ---- fast_path_ok: every component is logged in the original evaluation order, up to the first one that fails
    p.sub('    if (NC < 0 || NO < 0 || NL < 0 || NC >= INT32_MAX || NO >= INT32_MAX || NL >= INT32_MAX) return false;\n',
          '    if (NC < 0 || NO < 0 || NL < 0 || NC >= INT32_MAX || NO >= INT32_MAX || NL >= INT32_MAX) { PL_GENERAL("format.table_rows"); return false; }\n')
    p.sub('    if (!cat.fact_true(T_ORDERS, "li_offsets") || !cat.fact_true(T_LINEITEM, "clustered_by_order")) return false;\n',
          '    if (!PL_DECIDE("li_offsets", cat.fact_true(T_ORDERS, "li_offsets")) || !PL_DECIDE("clustered_by_order", cat.fact_true(T_LINEITEM, "clustered_by_order"))) return false;\n')
    p.sub('    if (!cat.fact_true(T_LINEITEM, "fk_valid.l_orderkey")) return false;\n',
          '    if (!PL_DECIDE("fk_valid.l_orderkey", cat.fact_true(T_LINEITEM, "fk_valid.l_orderkey"))) return false;\n')
    p.sub('    if (!cat.fact_true(T_ORDERS, "fk_valid.o_custkey") || cat.fact(T_ORDERS, "fk_rowid.o_custkey") != "o_custkey_row") return false;\n',
          '    if (!PL_DECIDE("fk_valid.o_custkey", cat.fact_true(T_ORDERS, "fk_valid.o_custkey")) || !PL_DECIDE("fk_rowid.o_custkey", !(cat.fact(T_ORDERS, "fk_rowid.o_custkey") != "o_custkey_row"))) return false;\n')
    p.sub('    if (!cat.fact_true(T_ORDERS, "pk_unique") || cat.fact(T_ORDERS, "pk") != "o_orderkey") return false;\n',
          '    if (!PL_DECIDE("pk_unique.orders", !(!cat.fact_true(T_ORDERS, "pk_unique") || cat.fact(T_ORDERS, "pk") != "o_orderkey"))) return false;\n')
    p.sub('    if (!cat.fact_true(T_CUSTOMER, "pk_unique") || cat.fact(T_CUSTOMER, "pk") != "c_custkey") return false;\n',
          '    if (!PL_DECIDE("pk_unique.customer", !(!cat.fact_true(T_CUSTOMER, "pk_unique") || cat.fact(T_CUSTOMER, "pk") != "c_custkey"))) return false;\n')
    p.sub('if (!c[i].present) return false;\n', 'if (!c[i].present) { PL_GENERAL("format.columns"); return false; }\n')
    p.sub('        if (c[i].enc != E_INT || (c[i].width != 1 && c[i].width != 2 && c[i].width != 4 && c[i].width != 8)) return false;\n',
          '        if (c[i].enc != E_INT || (c[i].width != 1 && c[i].width != 2 && c[i].width != 4 && c[i].width != 8)) { PL_GENERAL("format.columns"); return false; }\n')
    p.sub('    if (c[C_MKT].n != NC) return false;\n', '    if (c[C_MKT].n != NC) { PL_GENERAL("format.columns"); return false; }\n')
    p.sub('if (c[i].n != NO) return false;\n', 'if (c[i].n != NO) { PL_GENERAL("format.columns"); return false; }\n')
    p.sub('if (c[i].n != NL) return false;\n', 'if (c[i].n != NL) { PL_GENERAL("format.columns"); return false; }\n')
    p.sub('    if (!c[O_ORDERDATE].sorted) return false;', '    if (!PL_DECIDE("sorted.o_orderdate", c[O_ORDERDATE].sorted)) return false;')
    p.sub('    if (c[O_CUSTROW].width != 4) return false;\n'
          '    if (c[O_CUSTROW].has_min && c[O_CUSTROW].min < 0) return false;\n'
          '    if (c[O_CUSTROW].has_max && c[O_CUSTROW].max >= NC) return false;\n'
          '    if (c[O_LIOFF].width != 4 || c[O_LIOFF].n != NO + 1 || !c[O_LIOFF].sorted) return false;\n'
          '    if (c[O_LIOFF].has_min && c[O_LIOFF].min < 0) return false;\n'
          '    if (c[O_LIOFF].has_max && c[O_LIOFF].max > NL) return false;\n',
          '    if (c[O_CUSTROW].width != 4) { PL_GENERAL("format.rowid_int32"); return false; }\n'
          '    if (c[O_CUSTROW].has_min && c[O_CUSTROW].min < 0) { PL_GENERAL("minmax.o_custkey_row"); return false; }\n'
          '    if (c[O_CUSTROW].has_max && c[O_CUSTROW].max >= NC) { PL_GENERAL("minmax.o_custkey_row"); return false; }\n'
          '    PL_FAST("minmax.o_custkey_row");\n'
          '    if (c[O_LIOFF].width != 4 || c[O_LIOFF].n != NO + 1 || !c[O_LIOFF].sorted) { PL_GENERAL("format.li_offsets_layout"); return false; }\n'
          '    if (c[O_LIOFF].has_min && c[O_LIOFF].min < 0) { PL_GENERAL("minmax.li_offsets"); return false; }\n'
          '    if (c[O_LIOFF].has_max && c[O_LIOFF].max > NL) { PL_GENERAL("minmax.li_offsets"); return false; }\n'
          '    PL_FAST("minmax.li_offsets");\n')
    # ---- run_fast
    p.after('    const Col& od = c[O_ORDERDATE];\n',
            '    PL_DECIDE("minmax.l_shipdate", ship.has_min && ship.has_max);\n'
            '    PL_DECIDE("minmax.o_orderdate", od.has_min && od.has_max);\n')
    p.before('    // an order can contribute only if d3 - shi < o_orderdate < d2\n',
             '    PL_DECIDE("spread.l_shipdate-o_orderdate", have_spread);\n')
    p.sub('    if (none) { emit(all); return; }\n', '    if (none) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }\n')
    p.after('    const Col& c = cat.cols[C_MKT];\n', '    PL_DECIDE("enc.c_mktsegment", c.enc == E_DICT);\n')
    p.sub('    if (!segment_bytes(cat, segment, S.seg, S.code, own)) { emit(all); return; }\n',
          '    if (!segment_bytes(cat, segment, S.seg, S.code, own)) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }\n')
    p.sub('    if (loRow >= hiRow) { emit(all); return; }\n', '    if (loRow >= hiRow) { PL_FAST("plan.empty_result_shortcut"); emit(all); return; }\n')
    p.before('fprintf(stderr, "ASSUMPTION VIOLATED: orders.li_offsets does not cover lineitem\\n");', 'PL_REFUSE("format.li_offsets_cover"); ')
    p.before('    S.loRow = loRow; S.midRow = midRow; S.hiRow = hiRow; S.d3 = d3;\n',
             '    { const bool pl_w = HAVE_AVX512 && c[L_SHIP].width == 2 && c[L_EP].width == 4 && c[L_DISC].width == 1;\n'
             '      PL_DECIDE("col_widths", pl_w);\n'
             '      if (pl_w) PL_DECIDE("minmax.arith_bound", S.typed); }\n')
    p.after('static void run_general(Catalog& cat, std::string_view segment, int64_t d2, int64_t d3) {\n',
            '    PL_GENERAL("plan.general_path");\n')


def m2_q09(p):
    p.after('#include "store.h"   // unmodified copy of published/store.h: adb::Column (get/str/dict_match), date helpers\n', INC)
    p.after('        g.pname = &pname;\n',
            '        if (g.m) PL_DECIDE("enc.p_name", pname.enc == adb::Enc::Str || pname.enc == adb::Enc::Dict);\n')
    p.sub('        bool fast = L.fact_true("fk_valid.l_partkey,l_suppkey") && L.fact_true("fk_valid.l_partkey") &&\n'
          '                    L.fact_true("fk_valid.l_suppkey") && L.fact_true("fk_valid.l_orderkey") &&\n'
          '                    PS.fact_true("fk_valid.ps_partkey") && PS.fact_true("fk_valid.ps_suppkey") &&\n'
          '                    S.fact_true("fk_valid.s_nationkey") && O.fact_true("li_offsets") && L.fact_true("clustered_by_order") &&\n'
          '                    odc.sorted && cat.have[C_O_LIOFF] &&\n'
          '                    g.nNat >= 1 && g.nNat <= 256 && nO > 0 && nS > 0 && g.nPS > 0 &&\n'
          '                    g.nPS < ((i64)1 << 31) && g.nP < ((i64)1 << 31) && nS < ((i64)1 << 31);\n',
          '        bool fast = PL_DECIDE("fk_valid.l_partkey,l_suppkey", L.fact_true("fk_valid.l_partkey,l_suppkey")) && PL_DECIDE("fk_valid.l_partkey", L.fact_true("fk_valid.l_partkey")) &&\n'
          '                    PL_DECIDE("fk_valid.l_suppkey", L.fact_true("fk_valid.l_suppkey")) && PL_DECIDE("fk_valid.l_orderkey", L.fact_true("fk_valid.l_orderkey")) &&\n'
          '                    PL_DECIDE("fk_valid.ps_partkey", PS.fact_true("fk_valid.ps_partkey")) && PL_DECIDE("fk_valid.ps_suppkey", PS.fact_true("fk_valid.ps_suppkey")) &&\n'
          '                    PL_DECIDE("fk_valid.s_nationkey", S.fact_true("fk_valid.s_nationkey")) && PL_DECIDE("li_offsets", O.fact_true("li_offsets")) && PL_DECIDE("clustered_by_order", L.fact_true("clustered_by_order")) &&\n'
          '                    PL_DECIDE("sorted.o_orderdate", odc.sorted) && PL_CHECK("format.li_offsets_present", cat.have[C_O_LIOFF]) &&\n'
          '                    PL_DECIDE("rows.domain_limits", g.nNat >= 1 && g.nNat <= 256 && nO > 0 && nS > 0 && g.nPS > 0 &&\n'
          '                    g.nPS < ((i64)1 << 31) && g.nP < ((i64)1 << 31) && nS < ((i64)1 << 31));\n')
    p.after('            else { u128 B = a * f1 + b * c; if (B >= lim || B * (u128)g.nL >= lim) fast = false; }\n',
            '            PL_DECIDE("minmax.arith_bound", fast);\n')
    p.after('            auto in_range = [](const adb::Column& c, i64 rows) { return c.min >= 0 && c.max < rows; };   // recorded exact min/max\n',
            '            if (PL_CHECK("format.rowid_int32", rowid32(lpsr) && rowid32(lpr) && rowid32(lsr) && rowid32(pssr) && rowid32(snr) && rowid32(lio) && lio.n == nO + 1))\n'
            '                PL_DECIDE("minmax.rowid_range", in_range(lpsr, g.nPS) && in_range(lpr, g.nP) && in_range(lsr, nS) && in_range(pssr, nS) && in_range(snr, g.nNat));\n')
    p.sub('                if (off[0] != 0 || off[nO] != g.nL) fast = false;\n',
          '                if (!PL_CHECK("format.li_offsets_cover", !(off[0] != 0 || off[nO] != g.nL))) fast = false;\n')
    p.after("                    // year segments: orders are sorted by date, lineitem follows orders' order\n",
            '                    PL_DECIDE("zone.o_orderdate", odc.zone != nullptr && odc.nblocks > 0 && odc.block_rows > 0);\n')
    p.refuse("o_orderdate is not sorted as recorded", "verify.sorted.o_orderdate")
    p.refuse("li_offsets is not a non-decreasing CSR array", "verify.li_offsets")
    p.after('                    } else g.gen = true;\n', '                    PL_DECIDE("col_widths", !g.gen);\n')
    p.sub('                    if (P.fact_true("ps_offsets") && cat.have[C_P_PSOFF]) {\n',
          '                    if (PL_DECIDE("ps_offsets", P.fact_true("ps_offsets") && cat.have[C_P_PSOFF])) {\n')
    p.before('    const i64 nNat = g.nNat;\n',
             '    PL_DECIDE("uniform_fanout.partsupp", U);\n'
             '    pathlog::emit(PSR ? "plan.supplier_via_partsupp" : "plan.supplier_via_l_suppkey_row", "fast");\n')
    p.refuse("rowid out of range", "verify.rowid_range", 2)
    p.refuse("nation row out of range", "verify.rowid_range")
    p.after('        if (!fast) {\n            g.candU = false;\n', '            PL_GENERAL("plan.general_path");\n')


def m2_q18(p):
    p.after('#include "q18store.h"\n', INC)
    p.refuse("catalog lacks orders/lineitem/customer", "format.catalog_tables")
    p.refuse("orders column missing in catalog", "format.column_missing")
    p.refuse("lineitem column missing in catalog", "format.column_missing")
    p.refuse("customer column missing in catalog", "format.column_missing")
    p.sub('if (!(O.fact_true("pk_unique") && O.fact("pk") == "o_orderkey")) violated(',
          'if (!PL_REQUIRE("pk_unique.orders", (O.fact_true("pk_unique") && O.fact("pk") == "o_orderkey"))) violated(')
    p.sub('if (!(C.fact_true("pk_unique") && C.fact("pk") == "c_custkey")) violated(',
          'if (!PL_REQUIRE("pk_unique.customer", (C.fact_true("pk_unique") && C.fact("pk") == "c_custkey"))) violated(')
    p.refuse("a numeric column is not stored with enc=int", "format.numeric_enc_int")
    p.refuse("column length differs from table rows", "format.column_rows")
    p.before('    // orders -> lineitem CSR\n',
             '    if (PL_DECIDE("fk_valid.o_custkey", FORCE_PATH != 2 && O.fact_true("fk_valid.o_custkey"))) PL_DECIDE("fk_rowid.o_custkey", c_crow != nullptr);\n')
    p.before('    // int64 sums are exact iff |q| * rows cannot overflow (column min/max are recorded facts)\n',
             '    if ((FORCE_PATH == 0 || FORCE_PATH >= 3) && c_crow && PL_DECIDE("li_offsets", O.fact_true("li_offsets")) &&\n'
             '        PL_DECIDE("clustered_by_order", L.fact_true("clustered_by_order")) && PL_CHECK("format.li_offsets_present", O.has("li_offsets")))\n'
             '        PL_CHECK("format.li_offsets_layout", c_off != nullptr);\n')
    p.before('    std::vector<Ent> res;\n', '    PL_DECIDE("minmax.arith_bound", q_small);\n')
    p.before('        if (klo <= khi && klo <= INT32_MAX) {\n',
             '        PL_FAST("minmax.l_quantity");\n'
             '        if (!(klo <= khi && klo <= INT32_MAX)) PL_FAST("plan.empty_result_shortcut");\n')
    p.after('            f.row_order = (O.fact("order") == "o_orderdate,o_orderkey") && c_odate.sorted;\n',
            '            PL_DECIDE("order.orders", f.row_order);\n')
    p.after('            f.qty = c_qty.values; f.qw = c_qty.width;\n',
            '            PL_DECIDE("col_widths", f.qw == 2 && f.pw == 4);\n')
    p.after('                // ---- route P ----\n', '                PL_FAST("plan.route_P");\n')
    p.after('                // ---- route G ----\n', '                PL_FAST("plan.route_G");\n')
    p.after('        // ---------------- general path (no CSR / wide sums): single-threaded, exact 128-bit sums ----------------\n',
            '        PL_GENERAL("plan.general_path");\n')
    p.before('        if (l_row) {\n', '        PL_DECIDE("fk_valid.l_orderkey", l_row != nullptr);\n')
    p.refuse("l_orderkey_row out of range although fk_valid.l_orderkey=1", "verify.rowid_range")
    p.refuse("l_orderkey is not stored with enc=int", "format.numeric_enc_int")
    p.refuse("duplicate o_orderkey", "verify.pk_unique.orders")
    p.refuse("o_custkey is not stored with enc=int", "format.numeric_enc_int")
    p.refuse("duplicate c_custkey", "verify.pk_unique.customer")
    p.after('        oj.nw = (c_name.enc == adb::Enc::FixStr && c_name.width > 0) ? (size_t)c_name.width : 0;\n',
            '        PL_DECIDE("pk_dense.customer", oj.dense);\n'
            '        PL_DECIDE("enc.c_name", oj.nw != 0);\n')
    p.refuse("o_custkey_row out of range although fk_valid.o_custkey=1", "verify.rowid_range")
    p.refuse("orders rows are not in (o_orderdate, o_orderkey) order although the catalog says so", "verify.order.orders")


PROGRAMS = {   # (set, query) -> (patch function, extra source files)
    ("param", "q01"): (param_q01, ["store.h"]),
    ("param", "q06"): (param_q06, []),
    ("param", "q03"): (param_q03, ["store_lazy.h"]),
    ("param", "q09"): (param_q09, ["store_q09.h"]),
    ("param", "q18"): (param_q18, ["store_lazy.h"]),
    ("param_m2", "q01"): (m2_q01, []),
    ("param_m2", "q06"): (m2_q06, []),
    ("param_m2", "q03"): (m2_q03, []),
    ("param_m2", "q09"): (m2_q09, ["store.h"]),
    ("param_m2", "q18"): (m2_q18, ["q18store.h"]),
}


def main():
    build = "--no-build" not in sys.argv
    for (s, q), (fn, extra) in PROGRAMS.items():
        src = f"{X}/{s}/agents/{q}"
        dst = f"{HERE}/{s}/{q}"
        os.makedirs(dst, exist_ok=True)
        for f in extra + ["build.sh"]:
            shutil.copy2(f"{src}/{f}", f"{dst}/{f}")
        p = Patch(f"{src}/{q}.cpp")
        fn(p)
        p.write(f"{dst}/{q}.cpp")
        msg = f"{s}/{q}: {p.n} patch sites"
        if build:
            r = subprocess.run(["sh", f"{dst}/build.sh"], capture_output=True, text=True)
            if r.returncode != 0 or not os.path.exists(f"{dst}/{q}"):
                sys.exit(f"{msg}: BUILD FAILED\n{r.stdout}\n{r.stderr}")
            msg += "; built" + (f" (compiler output: {len(r.stderr.splitlines())} lines)" if r.stderr.strip() else "")
        print(msg, flush=True)


if __name__ == "__main__":
    main()
