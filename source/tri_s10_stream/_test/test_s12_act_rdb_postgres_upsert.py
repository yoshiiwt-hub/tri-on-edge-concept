# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [PostgreSQL Act: upsert_key]
# Ver: 01.a.20261218    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（キー列を指定した UPSERT・1行ごとの SAVEPOINT・inserted_at_col）
########################################
Run from tri_s10_stream: python -m unittest _test.test_s12_act_rdb_postgres_upsert -v

前半（TestUpsertUnit）は PostgreSQL 無しで動く。
後半（TestUpsertReal）は、環境変数 TRIEDGE_TEST_PG に接続先を書いたときだけ動く（無ければスキップ）。
    TRIEDGE_TEST_PG=host,port,dbname,user,password
    テスト用の DB を使うこと（public スキーマに triedge_up_test_* の表を作って消す）。

    確認すること
      1. upsert_key（表の列名のリスト。複数可）を書けば UPSERT（キー以外の全列を上書き）、書かなければ INSERT
      2. 同じセグメントに同じキーの行が複数あれば、後の行が残る
      3. 新しく作る表は、キー列を主キーにする。既存の表のキー列に主キー・UNIQUE が無ければ止まる（表は変えない）
      4. upsert_key の誤り（表に無い列・重複・型）は起動時に止まる
      5. 1行の失敗は、その行だけを飛ばし、同じセグメントのほかの行は書かれる（INSERT・UPSERT とも）
      6. insert_when_inserted / inserted_at_col（列名を変えられる）。統計の Act でも upsert_key・inserted_at_col が使える
"""
import os
import queue
import sys
import threading
import unittest
from datetime import datetime as dt
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import src.tri_s00_supervise_base as base
from   src.tri_s01_error_if import ErrorIF
import src.it_rdb.tri_s19_rdb_postgres as rdb
import src.it_rdb.tri_s12_act_rdb_postgres as act

HEADER = list(base.SEG_HEADER_COLS)


def col_def(*cols):
    """先頭の固定4列 + (列名, 型) の col_def"""
    d = {i: [n, "int" if n in ("seg_id", "seg_ind", "seg_status") else "time" if n == "seg_ts" else "str", "key", "key", ""]
         for i, n in enumerate(HEADER)}
    for name, typ in cols:
        d[len(d)] = [name, typ, "key", "key", ""]
    return d


class TestUpsertUnit(unittest.TestCase):
    def test_upsert_sql(self):
        cd = {0: ["k1", "str"], 1: ["K2", "int"], 2: ["v", "float"]}
        self.assertEqual(rdb.pg_make_upsert_sql("s", "t", cd, ["k1", "K2"]),
                         'INSERT INTO "s"."t" ("k1", "K2", "v") VALUES (%s, %s, %s)'
                         ' ON CONFLICT ("k1", "K2") DO UPDATE SET "v" = EXCLUDED."v"')
        self.assertTrue(rdb.pg_make_upsert_sql("s", "t", {0: ["k", "str"]}, ["k"]).endswith('ON CONFLICT ("k") DO NOTHING'))

    def test_resolve_upsert_key(self):
        cd = {0: ["Device_Key", "str"], 1: ["ts", "time"]}
        self.assertEqual(rdb.pg_resolve_upsert_key({}, cd), [])
        self.assertEqual(rdb.pg_resolve_upsert_key({"upsert_key": []}, cd), [])
        self.assertEqual(rdb.pg_resolve_upsert_key({"upsert_key": "device_key"}, cd), ["Device_Key"])
        self.assertEqual(rdb.pg_resolve_upsert_key({"upsert_key": ["ts", "device_key"]}, cd), ["ts", "Device_Key"])
        for bad in ("nope", ["ts", "ts"], [1], {"a": 1}, [""]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                rdb.pg_resolve_upsert_key({"upsert_key": bad}, cd)

    def test_inserted_at_col(self):
        cd = {0: ["a", "str"]}
        self.assertFalse(act._add_inserted_at_col({}, cd))
        self.assertTrue(act._add_inserted_at_col({"insert_when_inserted": True}, cd))
        self.assertEqual(cd[1][:2], ["uploaded_datetime", "time"])
        cd = {0: ["a", "str"]}
        act._add_inserted_at_col({"insert_when_inserted": True, "inserted_at_col": "updated_at"}, cd)
        self.assertEqual(cd[1][0], "updated_at")
        for bad in ("", "A", 1):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                act._add_inserted_at_col({"insert_when_inserted": True, "inserted_at_col": bad}, {0: ["a", "str"]})

    def test_ensure_table_primary_key_sql(self):
        sqls = []
        cur = mock.Mock()
        cur.execute.side_effect = lambda sql, params=None: sqls.append(sql)
        cur.fetchone.return_value = (0,)
        conn = mock.Mock()
        conn.cursor.return_value = cur
        with mock.patch.object(base, "output_log"):
            rdb.pg_ensure_table(conn, "s", "t", {0: ["k1", "str"], 1: ["k2", "int"]}, "", pk_cols=["k1", "k2"])
        self.assertIn('PRIMARY KEY ("k1", "k2")', sqls[-1])


def _real_config():
    v = os.getenv("TRIEDGE_TEST_PG", "")
    if not v:
        return None
    host, port, db, user, pw = (v.split(",") + [""] * 5)[:5]
    return {"pg_host": host, "pg_port": int(port or 5432), "pg_dbname": db, "pg_user": user, "pg_password": pw,
            "retry_max": 1, "retry_wait_sec": 0.05}


@unittest.skipUnless(_real_config(), "TRIEDGE_TEST_PG が無いのでスキップ（PostgreSQL の実機テスト）")
class TestUpsertReal(unittest.TestCase):
    TABLES = ("triedge_up_test_a", "triedge_up_test_b", "triedge_up_test_c", "triedge_up_test_s")

    def setUp(self):
        self.cfg = _real_config()
        self._sql(*[f'DROP TABLE IF EXISTS "public"."{t}"' for t in self.TABLES])
        p = mock.patch.object(base, "output_log")
        self.logs = p.start()
        self.addCleanup(p.stop)
        ErrorIF.init()
        ErrorIF.drain_events()

    def tearDown(self):
        self._sql(*[f'DROP TABLE IF EXISTS "public"."{t}"' for t in self.TABLES])

    def _sql(self, *sqls, fetch=False):
        conn = rdb.pg_connect(self.cfg)
        try:
            cur = conn.cursor()
            out = None
            for s in sqls:
                cur.execute(s)
                if fetch:
                    out = [list(r) for r in cur.fetchall()]
            conn.commit()
            return out
        finally:
            conn.close()

    def _run(self, func, cd, segments, **config):
        q, stop = queue.Queue(), threading.Event()
        for seg in segments:
            q.put(seg)
        q.put(None)
        t = threading.Thread(target=func, args=(q, cd, {**self.cfg, "exclude_last_row": False, **config}, stop), daemon=True)
        t.start()
        t.join(timeout=30)
        self.assertFalse(t.is_alive())
        return stop

    def _rows(self, table, order):
        return self._sql(f'SELECT * FROM "public"."{table}" ORDER BY {order}', fetch=True)

    @staticmethod
    def _seg(seg_id, *rows):
        return [[seg_id, i, dt.now(), 0, *r] for i, r in enumerate(rows, start=1)]

    def test_upsert_single_key_and_last_row_wins(self):
        cd = col_def(("device_key", "str"), ("status", "str"), ("port", "int"))
        hide = {"hide_col_loc": ["seg_id", "seg_ind", "seg_ts", "seg_status"], "jsonb_col_loc": [], "utc_to_jst_col_loc": []}
        stop = self._run(act.a_insert_to_pg_trigger, cd, [
            self._seg(1, ("d1", "OK", 1), ("d2", "OK", 2), ("d1", "NG", 3)),   # 同じセグメントの d1 は後の行
            self._seg(2, ("d2", "NG", 4)),
        ], pg_table="triedge_up_test_a", upsert_key=["device_key"], insert_when_inserted=True,
            inserted_at_col="updated_at", **hide)
        self.assertFalse(stop.is_set())
        rows = self._rows("triedge_up_test_a", "device_key")
        self.assertEqual([r[:3] for r in rows], [["d1", "NG", 3], ["d2", "NG", 4]])
        self.assertIsInstance(rows[0][3], dt)                                   # updated_at
        pk = self._sql("SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid"
                       " AND a.attnum = ANY(i.indkey) WHERE i.indrelid = 'public.triedge_up_test_a'::regclass"
                       " AND i.indisprimary", fetch=True)
        self.assertEqual(pk, [["device_key"]])

    def test_upsert_multiple_keys(self):
        cd = col_def(("line", "str"), ("item", "str"), ("v", "int"))
        hide = {"hide_col_loc": ["seg_ind", "seg_ts", "seg_status"], "jsonb_col_loc": [], "utc_to_jst_col_loc": []}
        self._run(act.a_insert_to_pg_trigger, cd, [
            self._seg(1, ("L1", "A", 1), ("L1", "B", 2), ("L2", "A", 3)),
            self._seg(2, ("L1", "A", 10)),
        ], pg_table="triedge_up_test_b", upsert_key=["line", "item"], **hide)
        rows = self._rows("triedge_up_test_b", "line, item")
        self.assertEqual(rows, [[2, "L1", "A", 10], [1, "L1", "B", 2], [1, "L2", "A", 3]])   # seg_id も新しい値に

    def test_existing_table_without_unique_stops(self):
        self._sql('CREATE TABLE "public"."triedge_up_test_c" ("device_key" TEXT, "status" TEXT)',
                  """INSERT INTO "public"."triedge_up_test_c" VALUES ('keep', 'OK')""")
        cd = col_def(("device_key", "str"), ("status", "str"))
        stop = self._run(act.a_insert_to_pg_trigger, cd, [self._seg(1, ("d1", "OK"))],
                         pg_table="triedge_up_test_c", upsert_key=["device_key"],
                         hide_col_loc=["seg_id", "seg_ind", "seg_ts", "seg_status"])
        self.assertTrue(stop.is_set())
        self.assertEqual(self._rows("triedge_up_test_c", "device_key"), [["keep", "OK"]])
        self._sql('CREATE UNIQUE INDEX ON "public"."triedge_up_test_c" ("device_key")')   # UNIQUE があれば使える
        ErrorIF.init()
        stop = self._run(act.a_insert_to_pg_trigger, cd, [self._seg(1, ("keep", "NG"))],
                         pg_table="triedge_up_test_c", upsert_key=["device_key"],
                         hide_col_loc=["seg_id", "seg_ind", "seg_ts", "seg_status"])
        self.assertFalse(stop.is_set())
        self.assertEqual(self._rows("triedge_up_test_c", "device_key"), [["keep", "NG"]])

    def test_bad_upsert_key_stops(self):
        cd = col_def(("device_key", "str"))
        for bad in ("nope", ["device_key", "device_key"], "seg_ind"):    # seg_ind は既定で登録しない列
            with self.subTest(bad=bad):
                ErrorIF.init()
                stop = self._run(act.a_insert_to_pg_trigger, cd, [], pg_table="triedge_up_test_a", upsert_key=bad)
                self.assertTrue(stop.is_set())

    def test_row_error_skips_only_that_row(self):
        cd = col_def(("k", "str"), ("n", "int"))
        hide = {"hide_col_loc": ["seg_ind", "seg_ts", "seg_status"], "jsonb_col_loc": [], "utc_to_jst_col_loc": []}
        for table, extra in (("triedge_up_test_a", {}), ("triedge_up_test_b", {"upsert_key": ["k"]})):
            with self.subTest(table=table):
                stop = self._run(act.a_insert_to_pg_trigger, cd, [
                    self._seg(1, ("a", 1), ("b", "not a number"), ("c", 3)),
                ], pg_table=table, **hide, **extra)
                self.assertFalse(stop.is_set())
                self.assertEqual(self._rows(table, "k"), [[1, "a", 1], [1, "c", 3]])   # 前の行（a）も残る
                self.assertTrue([c for c in self.logs.call_args_list if "Error: seg_id=1  row=2" in str(c.args[1])])

    def test_stats_upsert_and_inserted_at(self):
        cd = col_def(("v", "float"))
        stats = {"column_register_map": {"0": [0, "mean"]}, "out_coldef": {"0": ["v_mean", "float", "numeric", "explanatory", ""]}}
        seg = lambda sid, vals: [[sid, i, dt.now(), 0, v] for i, v in enumerate(vals, start=1)]
        stop = self._run(act.a_calc_stats_to_pg_trigger, cd, [seg(1, [1.0, 3.0]), seg(1, [5.0, 7.0]), seg(2, [1.0])],
                         pg_table="triedge_up_test_s", upsert_key=["seg_id"], insert_when_inserted=True,
                         inserted_at_col="written_at", **stats)
        self.assertFalse(stop.is_set())
        rows = self._rows("triedge_up_test_s", "seg_id")
        self.assertEqual([(r[0], r[3], r[4]) for r in rows], [(1, 2, 6.0), (2, 1, 1.0)])   # seg_id=1 は上書き
        self.assertIsInstance(rows[0][5], dt)                                                # written_at


if __name__ == "__main__":
    unittest.main(verbosity=2)
