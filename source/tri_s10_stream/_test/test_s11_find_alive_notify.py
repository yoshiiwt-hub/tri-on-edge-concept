# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [Find Alive: 状態の変化の通知]
# Ver: 01.b.20261218    By: IWATA,Y.'s Agent AI
# Mod: notify ブロック（notify_ok_to_ng / notify_ng_to_ok / notify_time_format）のテストを足した
########################################
tri_s11_find_alive の状態の変化の通知とメトリクスを確かめるテスト（機器への接続はモック）

    確認すること
      1. OK と NG が入れ替わった機器だけを通知する。前回の状態が無い機器（初回）は NG のときだけ
      2. 通知の文の形（「名前（キー）：前 → 後（時刻、詳細）」）。状態の変化はログファイルにも残す
      3. notify.notify_ok_to_ng / notify.notify_ng_to_ok で、NG の発生（初回の NG を含む）・OK への復帰ごとに通知するかを選べる
         選ばなかった変化もログ・state_changes には残す。notify.notify_time_format で時刻の書式を変えられる
      6. notify ブロックの省略時の値・型の誤りは起動時に止まる
      4. メトリクス（devices_total / ng_count / ng_devices / last_checked_at / state_changes。モジュール名 FIND_Alive）
      5. トリガーとして動かしても、周期ごとに通知され、データ（1機器1行 + 区切り行）は今までどおり送られる

実行: tri_s10_stream/ で  python -m unittest _test.test_s11_find_alive_notify -v
"""
import os
import queue
import sys
import threading
import time
import unittest
from   datetime import datetime as dt
from   unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import src.tri_s00_supervise_base as base
import src.tri_s11_find_alive as fa


def res(key, status, sec=0, detail="connected"):
    return {"device_key": key, "device_name": f"name_{key}", "status": status,
            "checked_at": dt(2026, 12, 18, 9, 0, sec), "host": "h", "port": 1, "rtt_ms": None, "detail": detail}


class TestFindAliveNotify(unittest.TestCase):
    def setUp(self):
        self.notified = []
        self.logs = []
        for p in (mock.patch.object(base, "metrics_notify", lambda mod, msg="": self.notified.append((mod, msg))),
                  mock.patch.object(base, "output_log", lambda tag, msg, log_file="": self.logs.append((str(msg), log_file)))):
            p.start()
            self.addCleanup(p.stop)
        self.states, self.names = {}, {}

    def run_cycle(self, results, **notify):
        return fa.notify_alive_changes(results, self.states, self.names, fa.parse_notify_config({"notify": notify}))

    def test_changes_only(self):
        self.run_cycle([res("d1", "OK"), res("d2", "NG", detail="timeout")])   # 初回: NG の d2 だけ
        self.run_cycle([res("d1", "NG", 1), res("d2", "NG", 1)])               # d1 が OK → NG
        self.run_cycle([res("d1", "NG", 2), res("d2", "NG", 2)])               # 変化なし
        self.run_cycle([res("d1", "OK", 3), res("d2", "NG", 3)])               # d1 が NG → OK
        self.assertEqual([m for _, m in self.notified], [
            "name_d2（d2）：- → NG（2026-12-18 09:00:00、timeout）",
            "name_d1（d1）：OK → NG（2026-12-18 09:00:01、connected）",
            "name_d1（d1）：NG → OK（2026-12-18 09:00:03、connected）",
        ])
        self.assertTrue(all(mod == "FIND_Alive" for mod, _ in self.notified))
        changes = [(m, lf) for m, lf in self.logs if m.startswith("状態変化:")]
        self.assertEqual(len(changes), 3)
        self.assertTrue(all(lf for _, lf in changes))

    def test_several_changes_in_one_message(self):
        self.run_cycle([res("d1", "NG"), res("d2", "NG")])
        self.assertEqual(len(self.notified), 1)
        self.assertEqual(self.notified[0][1].count("→ NG"), 2)

    def test_ok_to_ng_only(self):
        conf = {"notify_ok_to_ng": True, "notify_ng_to_ok": False}
        self.run_cycle([res("d1", "OK"), res("d2", "NG")], **conf)                # 初回の NG（d2）は NG の発生
        self.run_cycle([res("d1", "NG", 1), res("d2", "OK", 1)], **conf)          # d1 は NG の発生、d2 は復帰（送らない）
        self.run_cycle([res("d1", "OK", 2), res("d2", "OK", 2)], **conf)          # d1 の復帰だけ → 通知しない
        self.assertEqual([m for _, m in self.notified], [
            "name_d2（d2）：- → NG（2026-12-18 09:00:00、connected）",
            "name_d1（d1）：OK → NG（2026-12-18 09:00:01、connected）",
        ])
        self.assertEqual(len([m for m, _ in self.logs if m.startswith("状態変化:")]), 4)   # ログにはすべて残す

    def test_ng_to_ok_only(self):
        conf = {"notify_ok_to_ng": False, "notify_ng_to_ok": True}
        msgs = self.run_cycle([res("d1", "NG"), res("d2", "NG")], **conf)
        self.assertEqual(len(msgs), 2)
        self.assertEqual(self.notified, [])                                       # NG の発生は送らない
        self.run_cycle([res("d1", "OK", 1), res("d2", "OK", 1)], **conf)
        self.assertEqual(len(self.notified), 1)                                   # 復帰2件を1回にまとめる
        self.assertEqual(self.notified[0][1].count("NG → OK"), 2)

    def test_both_false_and_time_format(self):
        before = base.metrics_get_all().get("FIND_Alive", {}).get("state_changes", 0)
        msgs = self.run_cycle([res("d1", "NG")], notify_ok_to_ng=False, notify_ng_to_ok=False, notify_time_format="%H:%M")
        self.assertEqual(self.notified, [])
        self.assertEqual(msgs, ["name_d1（d1）：- → NG（09:00、connected）"])
        self.assertTrue(any(m.startswith("状態変化:") for m, _ in self.logs))
        self.assertEqual(base.metrics_get_all()["FIND_Alive"]["state_changes"] - before, 1)   # state_changes は数える

    def test_parse_notify_config(self):
        self.assertEqual(fa.parse_notify_config({}), fa.NOTIFY_DEFAULTS)
        self.assertEqual(fa.parse_notify_config({"notify": {}}), fa.NOTIFY_DEFAULTS)
        self.assertEqual(fa.parse_notify_config({"notify": {"notify_ng_to_ok": False}})["notify_ng_to_ok"], False)
        for bad in ("x", [], {"notify_ok_to_ng": "true"}, {"notify_ng_to_ok": 1}, {"notify_time_format": ""},
                    {"notify_time_format": 5}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fa.parse_notify_config({"notify": bad})

    def test_trigger_stops_on_bad_notify_config(self):
        q, stop = queue.Queue(), threading.Event()
        col_def = {i: [n, "str", "key", "key", ""] for i, n in enumerate(fa.ALIVE_COLUMNS)}
        conf = {"targets": [{"key": "d1", "host": "h", "port": 1}], "notify": {"notify_ok_to_ng": "yes"}}
        with mock.patch.object(fa.ErrorIF, "report_exception") as rep_exc:
            fa.f_check_alive_trigger(q, col_def, conf, stop)
        self.assertTrue(stop.is_set())
        self.assertEqual(rep_exc.call_args.kwargs["phase"], "startup")

    def test_metrics(self):
        before = base.metrics_get_all().get("FIND_Alive", {}).get("state_changes", 0)
        self.run_cycle([res("d1", "OK", 5), res("d2", "NG", 7)])
        m = base.metrics_get_all()["FIND_Alive"]
        self.assertEqual((m["devices_total"], m["ng_count"], m["ng_devices"]), (2, 1, "name_d2"))
        self.assertEqual(m["last_checked_at"], "2026-12-18 09:00:07")
        self.assertEqual(m["state_changes"] - before, 1)

    def test_trigger_notifies_and_sends_rows(self):
        statuses = iter(["NG", "NG", "OK"])
        def fake_check(target, method, timeout_sec, retry, refused_is_ok):
            return res(target["key"], next(statuses, "OK"))
        q, stop = queue.Queue(), threading.Event()
        col_def = {i: [n, "str", "key", "key", ""] for i, n in enumerate(fa.ALIVE_COLUMNS)}
        conf = {"targets": [{"key": "d1", "host": "h", "port": 1}], "interval_sec": 0.1}
        with mock.patch.object(fa, "check_alive", side_effect=fake_check):
            t = threading.Thread(target=fa.f_check_alive_trigger, args=(q, col_def, conf, stop), daemon=True)
            t.start()
            time.sleep(0.35)
            stop.set()
            t.join(timeout=3)
        self.assertEqual([m for _, m in self.notified][:2], ["name_d1（d1）：- → NG（2026-12-18 09:00:00、connected）",
                                                             "name_d1（d1）：NG → OK（2026-12-18 09:00:00、connected）"])
        rows = []
        while not q.empty():
            rows.append(q.get()[1])
        self.assertEqual(rows[0][0], "d1")
        self.assertEqual(rows[1], [fa.SEPARATOR] * len(fa.ALIVE_COLUMNS))


if __name__ == "__main__":
    unittest.main(verbosity=2)
