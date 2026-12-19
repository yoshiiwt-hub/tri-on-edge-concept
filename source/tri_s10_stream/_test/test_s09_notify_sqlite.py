# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [Notify: SQLite]
# Ver: 02.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: SQLite の Act のテストから分けて改名。通知を tri_s09_notify_sqlite に移したのに合わせ、随時の通知（履歴の表）を足した
########################################
tri_s09_notify_sqlite を、一時フォルダの SQLite で確かめるテスト

    確認すること
      1. 表が無ければ作り、端末ごとの1行を UPSERT する。値はそのままの型で入る。2回目は同じ行を更新する
      2. 値の出どころ（device / system / metrics.<モジュール>.<キー>（"." を含むキー）/ status / updated_at / metrics_text）
         値が無い列は書かず（前の値を残す）、初回だけ戻り値で知らせる
      3. 既存の表：キーの列の一意性が無ければ止め（表は変えない）、UNIQUE なら使える。fields に足した列は表に足す
      4. journal_mode を書けばそれを使い、省略時は変えない（delete）
      5. 設定の誤りは ValueError。ロックで書けなければ sqlite3 の例外を出し、次の呼び出しで書ける
      6. Operator の通知（notifiers）から呼んで、起動時（Started）・停止時（Stopped）に表に書ける
      7. 随時の通知：通知の履歴の表を作り（start）、要求ごとに1行足す（time / キー / module / message / metrics の JSON）。stop では書かない

実行: tri_s10_stream/ で  python -m unittest _test.test_s09_notify_sqlite -v
"""
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src import tri_s00_supervise_base as base
from src import tri_s09_notify_sqlite as ns

SNAP = {
    "status": "Running", "updated_at": "2026-12-17T09:00:00+09:00", "uptime_hour": 1.5, "pid": 99,
    "device_info": {"dev_id": "D01", "dev_name": "Edge-1"},
    "system": {"cpu": "12 %"},
    "metrics": {"ACT_S3": {"total_uploaded_files": 7, 'upload_period["A"].successes': 2}},
    "metrics_text": "ACT_S3\n- total_uploaded_files: 7",
}
FIELDS = {"device_name": "device.dev_name", "status": "status", "updated_at": "updated_at", "uptime_hour": "uptime_hour",
          "pid": "pid", "cpu": "system.cpu", "s3_files": "metrics.ACT_S3.total_uploaded_files",
          "s3_period": 'metrics.ACT_S3.upload_period["A"].successes', "detail": "metrics_text",
          "missing": "metrics.ACT_S3.no_such_key"}


def ev(snapshot, kind="periodic", **kw):
    return dict({"kind": kind, "snapshot": snapshot}, **kw)


class TestUpsertSqliteStatus(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = os.path.join(self.tmp.name, "sub", "status.db")
        self.conf = {"db_path": self.db, "fields": dict(FIELDS)}
        p = mock.patch.object(base, "output_log")
        self.logs = p.start()
        self.addCleanup(p.stop)

    def rows(self, sql='SELECT * FROM "triedge_device_status"'):
        con = sqlite3.connect(self.db)
        try:
            cur = con.execute(sql)
            names = [d[0] for d in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]
        finally:
            con.close()

    def test_create_upsert_and_types(self):
        state = {}
        ret = ns.notify_periodic(self.conf, ev(SNAP), state)
        self.assertIn("(table created)", ret)
        self.assertIn("missing(metrics.ACT_S3.no_such_key)", ret)
        row = self.rows()[0]
        self.assertEqual(row, {"device_key": "D01", "device_name": "Edge-1", "status": "Running",
                               "updated_at": "2026-12-17T09:00:00+09:00", "uptime_hour": 1.5, "pid": 99, "cpu": "12 %",
                               "s3_files": 7, "s3_period": 2, "detail": "ACT_S3\n- total_uploaded_files: 7", "missing": None})
        types = self.rows('SELECT typeof(uptime_hour) a, typeof(pid) b, typeof(cpu) c FROM "triedge_device_status"')[0]
        self.assertEqual(types, {"a": "real", "b": "integer", "c": "text"})    # 値をそのままの型で入れる
        # 2回目：同じ行を更新。値が無くなった列は前の値を残す。知らせは初回だけ
        snap2 = dict(SNAP, uptime_hour=2.0, system={})
        ret = ns.notify_periodic(self.conf, ev(snap2), state)
        self.assertNotIn("missing(", ret)
        self.assertIn("cpu(system.cpu)", ret)
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["uptime_hour"], rows[0]["cpu"]), (2.0, "12 %"))
        ret = ns.notify_periodic(self.conf, ev(snap2), state)
        self.assertNotIn("no value", ret)

    def test_custom_key_and_two_devices(self):
        conf = dict(self.conf, key_field="dev", key_value="device.dev_name", table_name="edges")
        ns.notify_periodic(conf, ev(SNAP), {})
        ns.notify_periodic(conf, ev(dict(SNAP, device_info={"dev_name": "Edge-2"})), {})
        self.assertEqual([r["dev"] for r in self.rows('SELECT * FROM "edges" ORDER BY dev')], ["Edge-1", "Edge-2"])

    def test_existing_table_needs_unique_key(self):
        os.makedirs(os.path.dirname(self.db))
        con = sqlite3.connect(self.db)
        con.execute('CREATE TABLE "triedge_device_status" (device_key TEXT, status TEXT)')
        con.commit(); con.close()
        with self.assertRaisesRegex(ValueError, "PRIMARY KEY or UNIQUE"):
            ns.notify_periodic(self.conf, ev(SNAP), {})
        self.assertEqual([r["name"] for r in self.rows('PRAGMA table_info("triedge_device_status")')], ["device_key", "status"])
        con = sqlite3.connect(self.db)
        con.execute('CREATE UNIQUE INDEX ux ON "triedge_device_status" (device_key)')
        con.commit(); con.close()
        ret = ns.notify_periodic(self.conf, ev(SNAP), {})
        self.assertIn("columns added", ret)                                  # fields の列が足される
        self.assertEqual(self.rows()[0]["device_name"], "Edge-1")
        self.assertTrue([c for c in self.logs.call_args_list if "columns added" in str(c.args[1])])

    def test_added_field_adds_column(self):
        ns.notify_periodic(dict(self.conf, fields={"status": "status"}), ev(SNAP), {})
        ret = ns.notify_periodic(dict(self.conf, fields={"status": "status", "pid": "pid"}), ev(SNAP), {})
        self.assertIn("(columns added: pid)", ret)
        self.assertEqual(self.rows()[0]["pid"], 99)

    def test_journal_mode(self):
        ns.notify_periodic(dict(self.conf, fields={"status": "status"}), ev(SNAP), {})
        self.assertEqual(self.rows("PRAGMA journal_mode")[0]["journal_mode"], "delete")   # 省略時は変えない
        ns.notify_periodic(dict(self.conf, fields={"status": "status"}, journal_mode="wal"), ev(SNAP), {})
        self.assertEqual(self.rows("PRAGMA journal_mode")[0]["journal_mode"], "wal")

    def test_config_errors(self):
        bad = [dict(self.conf, fields={}), dict(self.conf, fields="x"), dict(self.conf, table_name="a-b"),
               dict(self.conf, table_name=""), dict(self.conf, key_field="1x"), dict(self.conf, fields={"a b": "status"}),
               dict(self.conf, fields={"device_key": "status"}), dict(self.conf, fields={"a": "unknown"}),
               dict(self.conf, fields={"a": "metrics.X"}), dict(self.conf, key_value="nope"),
               dict(self.conf, journal_mode="fast"), dict(self.conf, journal_mode=1),
               dict(self.conf, timeout_sec=-1), dict(self.conf, timeout_sec=True)]
        for conf in bad:
            with self.subTest(conf=conf), self.assertRaises(ValueError):
                ns.notify_periodic(conf, ev(SNAP), {})
        with self.assertRaises(RuntimeError):                                # キーの値が無い
            ns.notify_periodic(self.conf, ev(dict(SNAP, device_info={})), {})

    def test_locked_db_raises_then_recovers(self):
        conf = dict(self.conf, fields={"status": "status"}, timeout_sec=0.1)
        state = {}
        ns.notify_periodic(conf, ev(SNAP), state)
        locker = sqlite3.connect(self.db)
        locker.execute("BEGIN EXCLUSIVE")
        try:
            with self.assertRaises(sqlite3.OperationalError):
                ns.notify_periodic(conf, ev(SNAP), state)
        finally:
            locker.rollback(); locker.close()
        self.assertIn("upserted", ns.notify_periodic(conf, ev(SNAP), state))

    def test_called_from_operator_notifiers(self):
        from src import tri_s09_operator as op
        conf = {"name": "sqlite", "module": "src.tri_s09_notify_sqlite", "db_path": self.db,
                "periodic": {"interval_sec": 60, "fields": {"status": "status", "uptime_hour": "uptime_hour"}}}
        stop = threading.Event()
        with mock.patch.object(op, "setting", {"notifiers": [conf]}), \
                mock.patch.object(base, "get_mode_is_offline", return_value=False), \
                mock.patch.object(op, "device_info", {"dev_id": "D09"}):
            threads = op.start_notifiers(stop, time.time())
            for _ in range(50):                                         # 書き終わるまで待つ（表がまだ無い間は待つ）
                try:
                    if self.rows():
                        break
                except sqlite3.Error:
                    pass
                time.sleep(0.05)
            row = self.rows()[0]
            self.assertEqual((row["device_key"], row["status"]), ("D09", "Started"))
            stop.set()
            for t in threads:
                t.join(timeout=2)
        self.assertEqual(self.rows()[0]["status"], "Stopped")


class TestNoticeLog(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = os.path.join(self.tmp.name, "notice.db")
        p = mock.patch.object(base, "output_log")
        p.start()
        self.addCleanup(p.stop)

    def rows(self, sql='SELECT * FROM "triedge_notice_log" ORDER BY id'):
        con = sqlite3.connect(self.db)
        try:
            cur = con.execute(sql)
            names = [d[0] for d in cur.description]
            return [dict(zip(names, r)) for r in cur.fetchall()]
        finally:
            con.close()

    def test_start_insert_stop(self):
        state, conf = {}, {"db_path": self.db}
        self.assertIn("table ready", ns.notify_ondemand(conf, ev(SNAP, "start"), state))
        self.assertEqual(self.rows(), [])
        ret = ns.notify_ondemand(conf, ev(SNAP, "ondemand", module="ACT_S3", messages=["m1", "m2"]), state)
        self.assertIn("inserted module=ACT_S3", ret)
        ns.notify_ondemand(conf, ev(SNAP, "ondemand", module="NO_METRICS", messages=[]), state)
        self.assertEqual(ns.notify_ondemand(conf, ev(SNAP, "stop"), state), "stop: nothing to write")
        rows = self.rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual({k: rows[0][k] for k in ("device_key", "time", "module", "message")},
                         {"device_key": "D01", "time": "2026-12-17T09:00:00+09:00", "module": "ACT_S3", "message": "m1\n\nm2"})
        self.assertEqual(json.loads(rows[0]["metrics"]), {"total_uploaded_files": 7, 'upload_period["A"].successes': 2})
        self.assertEqual((rows[1]["message"], rows[1]["metrics"]), ("", "{}"))
        self.assertLess(rows[0]["id"], rows[1]["id"])

    def test_custom_table_key_and_errors(self):
        conf = {"db_path": self.db, "table_name": "notes", "key_field": "dev", "key_value": "device.dev_name"}
        ns.notify_ondemand(conf, ev(SNAP, "ondemand", module="M", messages=["x"]), {})
        self.assertEqual(self.rows('SELECT dev, module FROM "notes"'), [{"dev": "Edge-1", "module": "M"}])
        for bad in (dict(conf, table_name="a b"), dict(conf, key_value="nope"), dict(conf, journal_mode="x")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                ns.notify_ondemand(bad, ev(SNAP, "start"), {})

    def test_existing_table_gets_missing_columns(self):
        con = sqlite3.connect(self.db)
        con.execute('CREATE TABLE "triedge_notice_log" (id INTEGER PRIMARY KEY AUTOINCREMENT, device_key TEXT, module TEXT)')
        con.commit(); con.close()
        ret = ns.notify_ondemand({"db_path": self.db}, ev(SNAP, "start"), {})
        self.assertIn("columns added: time, message, metrics", ret)


if __name__ == "__main__":
    unittest.main(verbosity=2)
