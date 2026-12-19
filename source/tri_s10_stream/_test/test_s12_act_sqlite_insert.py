# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Single Run Test [Act Trigger: SQLite]
# Ver: 02.a.20261218    By: IWATA,Y.'s Agent AI
# Mod: test_s12_act_sqlite_alive から改名し、作り直した（PostgreSQL の Act にそろえた a_insert_to_sqlite_trigger / a_calc_stats_to_sqlite_trigger）
########################################
a_insert_to_sqlite_trigger / a_calc_stats_to_sqlite_trigger に、セグメントを渡し、一時フォルダの SQLite を確かめるテスト

    確認すること
      1. upsert_key（複数可）を書けば UPSERT（キー以外の全列を上書き。同じセグメントで同じキーなら後の行）、書かなければ INSERT
      2. 新しく作る表は upsert_key の列を主キーにする。既存の表の列・キー列の一意性が合わなければ、表を変えずに起動時に止まる
      3. hide_col_loc / jsonb_col_loc / utc_to_jst_col_loc / col_custom_value が PostgreSQL の Act と同じ書き方・省略時の値・結果
      4. insert_when_inserted / inserted_at_col（統計の Act でも）
      5. exclude_last_row（省略時 true）で終点行を外す
      6. 死活監視：upsert_key: ["device_key"] + inserted_at_col: "updated_at" で、今までの死活監視の表にそのまま書ける
      7. reset_table・設定の誤り（table_name・upsert_key・inserted_at_col）
      8. 1行でも失敗すると、そのセグメントは書かない（今までどおり。止まるかは ErrorIF の方針による）
      9. 列の選び方・col_custom_value の部品が、PostgreSQL の Act の部品と同じ結果になる

実行: tri_s10_stream/ で  python -m unittest _test.test_s12_act_sqlite_insert -v
"""
import json
import os
import queue
import shutil
import sqlite3
import sys
import tempfile
import threading
import unittest
from   datetime import datetime as dt
from   typing   import Any, Dict, List
from   unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # tri_s10_stream/（src の親）
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import src.tri_s00_supervise_base as base
from   src.tri_s01_error_if import ErrorIF
from   src.tri_s12_act_sqlite import a_insert_to_sqlite_trigger, a_calc_stats_to_sqlite_trigger

HEADER = list(base.SEG_HEADER_COLS)


def col_def(*cols) -> Dict[int, Any]:
    """先頭の固定4列 + (列名, 型) の col_def"""
    d = {i: [n, "int" if n in ("seg_id", "seg_ind", "seg_status") else "time" if n == "seg_ts" else "str", "key", "key", ""]
         for i, n in enumerate(HEADER)}
    for name, typ in cols:
        d[len(d)] = [name, typ, "key", "key", ""]
    return d


def seg(seg_id: int, *rows) -> List[List[Any]]:
    return [[seg_id, i, dt(2026, 12, 18, 9, 0, 0), 0, *r] for i, r in enumerate(rows, start=1)]


NO_CONV = {"jsonb_col_loc": [], "utc_to_jst_col_loc": []}


class TestActSqlite(unittest.TestCase):

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="tri_sqlite_act_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.db = os.path.join(self.tmp, "a.db")
        p = mock.patch.object(base, "output_log")
        p.start()
        self.addCleanup(p.stop)
        ErrorIF.init()
        ErrorIF.drain_events()

    def _run(self, segments, cd, func=a_insert_to_sqlite_trigger, **config) -> threading.Event:
        q, stop = queue.Queue(), threading.Event()
        for s in segments:
            q.put(s)
        q.put(None)
        t = threading.Thread(target=func, args=(q, cd, {"db_path": self.db, **config}, stop), daemon=True)
        t.start()
        t.join(timeout=20)
        self.assertFalse(t.is_alive())
        return stop

    def _sql(self, sql):
        with sqlite3.connect(self.db) as conn:
            cur = conn.execute(sql)
            return [tuple(r) for r in cur.fetchall()]

    def _info(self, table):
        return self._sql(f'PRAGMA table_info("{table}")')

    # ---- 1 ----
    def test_insert_without_upsert_key(self):
        cd = col_def(("k", "str"), ("v", "int"))
        stop = self._run([seg(1, ("a", 1), ("a", 2), ("end", 0)), seg(2, ("a", 3), ("end", 0))], cd, **NO_CONV)
        self.assertFalse(stop.is_set())
        self.assertEqual(self._sql('SELECT seg_id, k, v FROM "segments" ORDER BY v'),
                         [(1, "a", 1), (1, "a", 2), (2, "a", 3)])            # 終点行（end）は外す。重なっても INSERT
        self.assertEqual([r[1] for r in self._info("segments")], ["seg_id", "k", "v"])   # 既定の hide_col_loc
        self.assertEqual([r[1] for r in self._info("segments") if r[5] > 0], [])          # 主キーなし

    def test_upsert_single_and_multiple_keys(self):
        cd = col_def(("line", "str"), ("item", "str"), ("v", "int"))
        self._run([seg(1, ("L1", "A", 1), ("L1", "B", 2), ("L1", "A", 5), ("x", "x", 0)),
                   seg(2, ("L1", "B", 9), ("x", "x", 0))], cd, upsert_key=["line", "item"], **NO_CONV)
        self.assertEqual(self._sql('SELECT seg_id, line, item, v FROM "segments" ORDER BY line, item'),
                         [(1, "L1", "A", 5), (2, "L1", "B", 9)])
        self.assertEqual([r[1] for r in sorted(self._info("segments"), key=lambda r: r[5]) if r[5] > 0], ["line", "item"])

    # ---- 2 ----
    def test_existing_table_checks(self):
        cd = col_def(("k", "str"), ("v", "int"))
        cases = {
            "t_cols"  : 'CREATE TABLE "t_cols" ("seg_id" INTEGER, "k" TEXT)',
            "t_names" : 'CREATE TABLE "t_names" ("seg_id" INTEGER, "k" TEXT, "w" INTEGER)',
            "t_unique": 'CREATE TABLE "t_unique" ("seg_id" INTEGER, "k" TEXT, "v" INTEGER)',
        }
        for table, ddl in cases.items():
            with self.subTest(table=table):
                with sqlite3.connect(self.db) as conn:
                    conn.execute(ddl)
                ErrorIF.init()
                stop = self._run([seg(1, ("a", 1), ("e", 0))], cd, table_name=table, upsert_key=["k"], **NO_CONV)
                self.assertTrue(stop.is_set())
                self.assertEqual(self._sql(f'SELECT COUNT(*) FROM "{table}"'), [(0,)])
        with sqlite3.connect(self.db) as conn:
            conn.execute('CREATE UNIQUE INDEX ux ON "t_unique" ("K")')       # UNIQUE があれば使える（大文字・小文字は区別しない）
        ErrorIF.init()
        stop = self._run([seg(1, ("a", 1), ("e", 0)), seg(2, ("a", 2), ("e", 0))], cd, table_name="t_unique",
                         upsert_key=["k"], **NO_CONV)
        self.assertFalse(stop.is_set())
        self.assertEqual(self._sql('SELECT k, v FROM "t_unique"'), [("a", 2)])

    # ---- 3 ----
    def test_column_selection_defaults_and_conversions(self):
        cd = col_def(("name", "str"), ("utc", "str"), ("js", "str"), ("note", "str"), ("t", "time"))
        rows = [("n1", "2026-12-18T00:00:00Z", {"a": 1}, "x", "t1"), ("n2", None, "____", "y", "t2"), ("e", "", "", "", "")]
        self._run([seg(1, *rows)], cd, col_custom_value={"1": {"src": "const", "value": "C"},
                                                         "2": {"src": "now", "format": "%Y"}})
        # 既定：hide = seg_ind / seg_ts / seg_status。jsonb = [5] は Find の列数（5）を超えるので使わない。utc_to_jst = [4]（t の列）
        self.assertEqual([r[1] for r in self._info("segments")], ["seg_id", "name", "utc", "js", "note", "t"])
        self.assertEqual(self._info("segments")[3][2], "TEXT")
        got = self._sql('SELECT name, utc, js, note, t FROM "segments" ORDER BY name')
        self.assertEqual(got[0][:2], ("n1", "C"))                         # col_custom_value の const（Find の列番号 1 = utc）
        self.assertEqual(got[0][2], str(dt.now().year))                    # now + format（Find の列番号 2 = js）
        self.assertEqual(got[0][4], "t1")                                   # ISO 形式でない値は UTC→JST しない
        cd2 = col_def(("a", "str"), ("b", "str"), ("c", "str"), ("d", "str"), ("utc", "str"), ("js", "str"))
        self._run([seg(1, ("1", "2", "3", "4", "2026-12-18T00:00:00Z", {"a": 1}), ("5", "6", "7", "8", None, "____"),
                       ("e", "e", "e", "e", "e", "e"))], cd2, table_name="t2")
        got = self._sql('SELECT utc, js FROM "t2" ORDER BY a')
        self.assertEqual(got[0], ("2026-12-18 09:00:00", json.dumps({"a": 1})))   # UTC→JST、jsonb は JSON の文字列
        self.assertEqual(got[1], (None, None))                                   # ____ は NULL
        self._run([seg(1, ("1", "2", "3", "4", "u", "j"), ("e",) * 6)], cd2, table_name="t3",
                  hide_col_loc=["seg_ind", "seg_ts", "seg_status", 1], **NO_CONV)
        self.assertEqual([r[1] for r in self._info("t3")], ["seg_id", "a", "c", "d", "utc", "js"])

    # ---- 4 ----
    def test_inserted_at_col(self):
        cd = col_def(("k", "str"))
        self._run([seg(1, ("a",), ("e",))], cd, insert_when_inserted=True, **NO_CONV)
        self.assertEqual([r[1] for r in self._info("segments")][-1], "uploaded_datetime")
        self._run([seg(1, ("a",), ("e",))], cd, table_name="t2", insert_when_inserted=True, inserted_at_col="updated_at", **NO_CONV)
        val = self._sql('SELECT updated_at FROM "t2"')[0][0]
        self.assertEqual(dt.fromisoformat(val).date(), dt.now().date())

    def test_stats_upsert_and_inserted_at(self):
        cd = col_def(("v", "float"))
        stats = {"column_register_map": {"0": [0, "mean"]}, "out_coldef": {"0": ["v_mean", "float", "numeric", "explanatory", ""]}}
        segs = [[[1, i, dt.now(), 0, v] for i, v in enumerate(vals, start=1)] for vals in ([1.0, 3.0, 99.0], [5.0, 7.0, 99.0])]
        stop = self._run(segs, cd, func=a_calc_stats_to_sqlite_trigger, upsert_key=["seg_id"],
                         insert_when_inserted=True, inserted_at_col="written_at", **stats)
        self.assertFalse(stop.is_set())
        rows = self._sql('SELECT seg_id, seg_rows, v_mean, written_at FROM "stats"')
        self.assertEqual([r[:3] for r in rows], [("1", 2, 6.0)])           # 終点行（99）を外し、seg_id=1 は上書き
        self.assertTrue(rows[0][3])
        self.assertEqual([r[1] for r in self._info("stats") if r[5] > 0], ["seg_id"])

    # ---- 5 ----
    def test_exclude_last_row_false(self):
        cd = col_def(("k", "str"))
        self._run([seg(1, ("a",), ("b",))], cd, exclude_last_row=False, **NO_CONV)
        self.assertEqual(self._sql('SELECT k FROM "segments" ORDER BY k'), [("a",), ("b",)])

    # ---- 6 ----
    def test_alive_table_compatible(self):
        alive_cols = [("device_key", "TEXT"), ("device_name", "TEXT"), ("status", "TEXT"), ("checked_at", "TEXT"),
                      ("host", "TEXT"), ("port", "INTEGER"), ("rtt_ms", "REAL"), ("detail", "TEXT"), ("updated_at", "TEXT")]
        with sqlite3.connect(self.db) as conn:   # 今までの死活監視の表（a_upsert_alive_to_sqlite_trigger が作った形）
            conn.execute('CREATE TABLE "triedge_device_alive" (' + ", ".join(f'"{c}" {t}' for c, t in alive_cols)
                         + ', PRIMARY KEY ("device_key"))')
            conn.execute('INSERT INTO "triedge_device_alive" ("device_key", "status") VALUES (?, ?)', ("dev01", "OK"))
        cd = col_def(("device_key", "str"), ("device_name", "str"), ("status", "str"), ("checked_at", "time"),
                     ("host", "str"), ("port", "int"), ("rtt_ms", "float"), ("detail", "str"))
        conf = {"table_name": "triedge_device_alive", "hide_col_loc": ["seg_id", "seg_ind", "seg_ts", "seg_status"],
                "upsert_key": ["device_key"], "insert_when_inserted": True, "inserted_at_col": "updated_at", **NO_CONV}
        row = lambda k, s, rtt: (k, f"name_{k}", s, dt(2026, 12, 18, 9, 0, 0), "127.0.0.1", 502, rtt, "connected")
        stop = self._run([seg(1, row("dev01", "NG", None), row("dev02", "OK", 1.5), ("____",) * 8)], cd, **conf)
        self.assertFalse(stop.is_set())
        got = self._sql('SELECT device_key, status, port, rtt_ms, typeof(port), updated_at IS NOT NULL FROM "triedge_device_alive" ORDER BY 1')
        self.assertEqual(got, [("dev01", "NG", 502, None, "integer", 1), ("dev02", "OK", 502, 1.5, "integer", 1)])

    # ---- 7 ----
    def test_reset_table_and_config_errors(self):
        cd = col_def(("k", "str"))
        self._run([seg(1, ("a",), ("e",))], cd, **NO_CONV)
        self._run([seg(2, ("b",), ("e",))], cd, reset_table=True, **NO_CONV)
        self.assertEqual(self._sql('SELECT k FROM "segments"'), [("b",)])
        for bad in ({"table_name": "bad-name"}, {"upsert_key": "nope"}, {"upsert_key": ["k", "k"]}, {"upsert_key": "seg_ind"},
                    {"insert_when_inserted": True, "inserted_at_col": "k"}, {"insert_when_inserted": True, "inserted_at_col": "a b"},
                    {"hide_col_loc": [99]}):
            with self.subTest(bad=bad):
                ErrorIF.init()
                stop = self._run([], cd, **{**NO_CONV, "table_name": "t_err", **bad})
                self.assertTrue(stop.is_set())

    # ---- 8 ----
    def test_one_bad_row_skips_segment(self):
        cd = col_def(("k", "str"))
        self._run([seg(1, ("a",), ("b",), ("e",)), seg(2, ("c",), ("e",))], cd, upsert_key=["k"], **NO_CONV)
        with sqlite3.connect(self.db) as conn:
            conn.execute('CREATE TRIGGER no_bad BEFORE INSERT ON "segments" WHEN NEW.k = \'bad\' BEGIN SELECT RAISE(ABORT, \'bad\'); END')
        self._run([seg(3, ("d",), ("bad",), ("e",))], cd, upsert_key=["k"], **NO_CONV)   # 止まるかは ErrorIF の方針による
        self.assertEqual(self._sql('SELECT k FROM "segments" ORDER BY k'), [("a",), ("b",), ("c",)])   # seg 3 は d も書かない


    def test_same_as_postgres_helpers(self):
        """列の選び方・col_custom_value の部品が、PostgreSQL の Act の部品と同じ結果になる（pg8000 が無ければ飛ばす）"""
        try:
            import src.it_rdb.tri_s19_rdb_postgres as rdb
        except ImportError:
            self.skipTest("pg8000 not installed")
        import src.tri_s12_act_sqlite as sq
        cd = col_def(("a", "str"), ("b", "str"), ("c", "str"), ("d", "str"), ("e", "str"), ("f", "str"))
        for conf in ({}, NO_CONV, {"hide_col_loc": ["seg_id", 0], "jsonb_col_loc": [1, 2], "utc_to_jst_col_loc": ["seg_ts"]},
                     {"col_custom_value": {"3": {"src": "now"}, "seg_id": {"src": "const", "value": 0}}, "hide_col_loc": []}):
            with self.subTest(conf=conf):
                locs = sq._resolve_col_locs(conf, cd)
                self.assertEqual(locs, tuple(rdb.pg_resolve_col_locs(conf, cd)))
                self.assertEqual(sq._parse_col_custom_value(conf, cd, locs[0]), rdb.pg_parse_col_custom_value(conf, cd, locs[0]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
