# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [Operator: Notifiers]
# Ver: 02.b.20261220    By: IWATA,Y.'s Agent AI
# Mod: "名前[グループ].項目" / "名前.項目" のキーを1行にまとめる（pair_bracket_lines）テストを追加
# Ver: 02.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 通知を送り先ごとのスレッド（notifiers）にしたのに合わせて作り直した
########################################
Operator の通知（notifiers）を、偽の通知のモジュールで確かめるテスト

    確認すること
      1. "name" のある件だけを使う（"##name" 等は使わない）。設定が無ければスレッドを作らず、何も読み込まない
      2. periodic：起動時（start）・interval_sec ごと（periodic）・停止時（stop）に呼ばれ、config（共通 + ブロック）・event・state が渡る
         status は Started / Running / Stopped
      3. ondemand：要求を1回だけ取り出し、送り先それぞれに配る。min_interval_sec でまとめ、modules で絞る。停止時に保留分を送る
      4. 送り先ごとに別のスレッドで動き、1つが遅れても、ほかは止まらない
      5. 最初の呼び出し（start）が ValueError なら、その送り先のそのチャンネルだけを止める。後の失敗は次で再び呼ぶ
      6. オフラインの間は呼ばない
      7. 読み込めないモジュール・関数、設定の形が不正な件は使わない（ほかの送り先は動く）
      8. 知らないキー（"##" で始まるものは除く）をエラーのログに出す（一番上・notifiers の各件・periodic / ondemand の中）
      9. モードの監視（オフライン・デバッグ）は通知と別に動く
     10. メトリクスの文の並び（make_metrics_text / pair_bracket_lines）
         "名前[グループ].項目" / "名前.項目" のキーは、名前（とグループ）ごとに1行（"項目=値" を並べる）にまとめる

実行: tri_s10_stream/ で  python -m unittest _test.test_s09_operator_notifier -v
"""
import os
import sys
import threading
import time
import types
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src import tri_s00_supervise_base as base
from src import tri_s09_operator as op
from src import tri_s09_notify_common as nc

FAKE_A = "_fake_notifier_a"
FAKE_B = "_fake_notifier_b"


class _Fake:
    """偽の通知のモジュール（呼ばれた event を記録する）"""

    def __init__(self, mod_name: str):
        self.calls = {"periodic": [], "ondemand": []}
        self.behavior = {"periodic": lambda ev, n: "ok", "ondemand": lambda ev, n: "ok"}
        self.module = types.ModuleType(mod_name)
        self.module.CONFIG_KEYS = {"common": {"shared"}, "periodic": {"p_only"}, "ondemand": {"o_only"}}
        for ch in ("periodic", "ondemand"):
            setattr(self.module, f"notify_{ch}", self._make(ch))

    def _make(self, ch):
        def notify(config, event, state):
            state["n"] = state.get("n", 0) + 1
            self.calls[ch].append({"config": dict(config), "event": event, "n": state["n"], "t": time.time()})
            return self.behavior[ch](event, state["n"])
        return notify

    def kinds(self, ch):
        return [c["event"]["kind"] for c in self.calls[ch]]


class TestNotifiers(unittest.TestCase):
    def setUp(self):
        self.a, self.b = _Fake(FAKE_A), _Fake(FAKE_B)
        patcher = mock.patch.dict(sys.modules, {FAKE_A: self.a.module, FAKE_B: self.b.module})
        patcher.start()
        self.addCleanup(patcher.stop)
        p = mock.patch.object(base, "output_log")
        self.logs = p.start()
        self.addCleanup(p.stop)
        p = mock.patch.object(base, "get_mode_is_offline", return_value=False)
        self.offline = p.start()
        self.addCleanup(p.stop)
        base.notify_pop_all()   # 前のテストの要求を捨てる
        self.stop = threading.Event()
        self.addCleanup(self.stop.set)

    def nf(self, name="a", module=FAKE_A, **kw):
        d = {"name": name, "module": module, "shared": "s",
             "periodic": {"interval_sec": 0.2, "p_only": 1}, "ondemand": {"min_interval_sec": 0.0, "o_only": 2}}
        d.update(kw)
        return {k: v for k, v in d.items() if v is not None}

    def start(self, notifiers):
        with mock.patch.object(op, "setting", {"notifiers": notifiers}):
            return op.start_notifiers(self.stop, time.time())

    def finish(self, threads):
        self.stop.set()
        for t in threads:
            t.join(timeout=3)
            self.assertFalse(t.is_alive(), t.name)

    def logged(self, text):
        return [c for c in self.logs.call_args_list if text in str(c.args[1])]

    # ---- 1 ----
    def test_no_settings_start_nothing(self):
        with mock.patch.object(op.importlib, "import_module") as importer:
            for notifiers in (None, [], [{"##name": "a", "module": FAKE_A, "periodic": {}}], [{"module": FAKE_A}]):
                with self.subTest(notifiers=notifiers):
                    self.assertEqual(self.start(notifiers), [])
            importer.assert_not_called()

    # ---- 2 ----
    def test_periodic_start_interval_stop(self):
        threads = self.start([self.nf(ondemand=None)])
        self.assertEqual(len(threads), 1)
        time.sleep(0.55)
        self.finish(threads)
        kinds = self.a.kinds("periodic")
        self.assertEqual(kinds[0], "start")
        self.assertEqual(kinds[-1], "stop")
        self.assertGreaterEqual(kinds.count("periodic"), 2)
        first = self.a.calls["periodic"][0]
        self.assertEqual(first["config"], {"shared": "s", "interval_sec": 0.2, "p_only": 1})   # 共通 + ブロック
        snap = first["event"]["snapshot"]
        for key in ("time", "updated_at", "uptime_sec", "uptime_hour", "pid", "system_root", "status",
                    "device_info", "system", "metrics", "metrics_text"):
            self.assertIn(key, snap)
        status = {c["event"]["kind"]: c["event"]["snapshot"]["status"] for c in self.a.calls["periodic"]}
        self.assertEqual(status, {"start": "Started", "periodic": "Running", "stop": "Stopped"})
        self.assertEqual([c["n"] for c in self.a.calls["periodic"]], list(range(1, len(kinds) + 1)))   # state が残る

    def test_block_overrides_common(self):
        threads = self.start([self.nf(ondemand=None, periodic={"interval_sec": 60, "shared": "p"})])
        time.sleep(0.1)
        self.finish(threads)
        self.assertEqual(self.a.calls["periodic"][0]["config"]["shared"], "p")

    # ---- 3 ----
    def test_ondemand_fanout_and_filter(self):
        threads = self.start([self.nf(periodic=None),
                              self.nf(name="b", module=FAKE_B, periodic=None, ondemand={"modules": ["ACT_S3"]})])
        self.assertEqual(len(threads), 3)   # 送り先2つ + 振り分け
        time.sleep(0.1)
        base.metrics_notify("STREAM", "hello")
        base.metrics_notify("ACT_S3", "judge")
        time.sleep(0.3)
        self.finish(threads)
        got_a = [(c["event"]["module"], c["event"]["messages"]) for c in self.a.calls["ondemand"] if c["event"]["kind"] == "ondemand"]
        got_b = [(c["event"]["module"], c["event"]["messages"]) for c in self.b.calls["ondemand"] if c["event"]["kind"] == "ondemand"]
        self.assertEqual(sorted(got_a), [("ACT_S3", ["judge"]), ("STREAM", ["hello"])])
        self.assertEqual(got_b, [("ACT_S3", ["judge"])])
        self.assertEqual(self.a.kinds("ondemand")[0], "start")
        self.assertEqual(self.a.kinds("ondemand")[-1], "stop")

    def test_ondemand_min_interval_merges(self):
        threads = self.start([self.nf(periodic=None, ondemand={"min_interval_sec": 0.5})])
        time.sleep(0.1)
        base.metrics_notify("M", "1")
        time.sleep(0.15)
        base.metrics_notify("M", "2")
        base.metrics_notify("M", "2")
        base.metrics_notify("M", "3")
        time.sleep(0.7)
        self.finish(threads)
        msgs = [c["event"]["messages"] for c in self.a.calls["ondemand"] if c["event"]["kind"] == "ondemand"]
        self.assertEqual(msgs, [["1"], ["2", "3"]])   # 2回目は間隔を空けてまとめて1回（重複は除く）

    def test_ondemand_pending_sent_on_stop(self):
        threads = self.start([self.nf(periodic=None, ondemand={"min_interval_sec": 60})])
        time.sleep(0.1)
        base.metrics_notify("M", "1")
        time.sleep(0.2)
        base.metrics_notify("M", "last")   # 間隔内なので保留
        time.sleep(0.1)
        self.finish(threads)
        msgs = [c["event"]["messages"] for c in self.a.calls["ondemand"] if c["event"]["kind"] == "ondemand"]
        self.assertEqual(msgs, [["1"], ["last"]])

    # ---- 4 ----
    def test_slow_notifier_does_not_block_others(self):
        self.a.behavior["periodic"] = lambda ev, n: time.sleep(1.0) or "slow"
        t0 = time.time()
        threads = self.start([self.nf(ondemand=None, periodic={"interval_sec": 60}),
                              self.nf(name="b", module=FAKE_B, ondemand=None)])
        self.assertLess(time.time() - t0, 0.2)
        time.sleep(0.5)
        self.assertGreaterEqual(self.b.kinds("periodic").count("periodic"), 1)
        self.finish(threads)

    # ---- 5 ----
    def test_value_error_on_start_disables_only_that_channel(self):
        def bad(ev, n):
            raise ValueError("bad config")
        self.a.behavior["periodic"] = bad
        threads = self.start([self.nf()])
        time.sleep(0.5)
        base.metrics_notify("M", "x")
        time.sleep(0.2)
        self.finish(threads)
        self.assertEqual(self.a.kinds("periodic"), ["start"])   # 止まる（stop も呼ばない）
        self.assertIn("ondemand", self.a.kinds("ondemand"))      # ondemand は動く
        self.assertEqual(len(self.logged("Disabled. Config Error")), 1)

    def test_later_failure_retries(self):
        def behavior(ev, n):
            if n == 2:
                raise RuntimeError("network down")
            if n == 3:
                raise ValueError("later value error is not a config error")
            return "ok"
        self.a.behavior["periodic"] = behavior
        threads = self.start([self.nf(ondemand=None)])
        time.sleep(0.75)
        self.finish(threads)
        self.assertGreaterEqual(self.a.kinds("periodic").count("periodic"), 3)
        self.assertEqual(len(self.logged("Failed")), 2)

    # ---- 6 ----
    def test_offline_skips(self):
        self.offline.return_value = True
        threads = self.start([self.nf()])
        time.sleep(0.1)
        base.metrics_notify("M", "x")
        time.sleep(0.3)
        self.finish(threads)
        self.assertEqual(self.a.calls, {"periodic": [], "ondemand": []})
        self.assertTrue(self.logged("Skipped (OFFLINE)"))

    # ---- 7 ----
    def test_load_errors(self):
        bad = ["x", self.nf(name=""), self.nf(module=""), self.nf(periodic=None, ondemand=None),
               self.nf(periodic="x"), self.nf(periodic={"interval_sec": 0}), self.nf(periodic={"interval_sec": True}),
               self.nf(periodic={"interval_sec": "60"}), self.nf(ondemand={"min_interval_sec": -1}),
               self.nf(ondemand={"modules": "ACT_S3"}), self.nf(module="_no_such_module_")]
        for conf in bad:
            with self.subTest(conf=conf):
                self.logs.reset_mock()
                self.assertEqual(op.load_notifiers([conf]), [])
                self.assertTrue(self.logged("Notifier Disabled"))
        no_func = types.ModuleType("_fake_no_func")
        with mock.patch.dict(sys.modules, {"_fake_no_func": no_func}):
            self.assertEqual(op.load_notifiers([self.nf(module="_fake_no_func")]), [])
        loaded = op.load_notifiers([self.nf(), self.nf()])   # 名前が重なれば後の件は使わない
        self.assertEqual(len(loaded), 1)
        self.assertTrue(self.logged("is duplicated"))
        self.assertEqual(op.load_notifiers("x"), [])

    # ---- 8 ----
    def test_unknown_keys_logged(self):
        conf = self.nf(typo=1, **{"##memo": "ok"})
        conf["periodic"] = {"interval_sec": 1, "p_only": 1, "o_only": 1, "##x": 0}
        conf["ondemand"] = {"o_only": 1, "shared": "x", "bad": 1}
        loaded = op.load_notifiers([conf])
        self.assertEqual(len(loaded), 1)                     # 知らないキーがあっても使う
        self.assertEqual(sorted(loaded[0]["unknown"]), ["ondemand.bad", "periodic.o_only", "typo"])
        self.assertTrue(self.logged("Unknown Setting Keys"))
        self.assertEqual(op.check_setting_keys({"notifiers": [], "##x": 1, "teams_notification": {}, "periodic_notifiers": [],
                                                "metrics_collector": {"interval_sec": 1, "bad": 2},
                                                "log_retention": {"keep_days": 1, "##c": 0}}),
                         ["teams_notification", "periodic_notifiers", "metrics_collector.bad"])
        self.assertEqual(op.check_setting_keys({"notifiers": [], "metrics_collector": {}, "log_retention": {}}), [])

    def test_module_without_config_keys_skips_key_check(self):
        del self.a.module.CONFIG_KEYS
        loaded = op.load_notifiers([self.nf(anything=1)])
        self.assertEqual(loaded[0]["unknown"], [])

    # ---- 9 ----
    def test_mode_monitor(self):
        calls = []
        with mock.patch.object(base, "get_ctrl_state_offline_path", return_value="/no/such/offline"), \
             mock.patch.object(base, "get_ctrl_state_debug_path", return_value="/no/such/debug"), \
             mock.patch.object(base, "_set_mode_is_offline", side_effect=lambda v: calls.append(("offline", v))), \
             mock.patch.object(base, "_set_mode_is_debug", side_effect=lambda v: calls.append(("debug", v))), \
             mock.patch.object(op, "_mode_state", {"offline": None, "debug": None}), \
             mock.patch.object(os.path, "exists", wraps=os.path.exists):
            op.check_mode()
            self.assertEqual(calls, [("offline", False), ("debug", False)])
            op.check_mode()
            self.assertEqual(len(calls), 2)   # 変わらなければ知らせない
            with mock.patch.object(op, "Path") as P:
                P.return_value.exists.return_value = True
                op.check_mode()
            self.assertEqual(calls[2:], [("offline", True), ("debug", True)])
            self.assertTrue(self.logged("Current Mode: OFFLINE"))

    # ---- 10 ----
    def test_metrics_text(self):
        all_metrics = {
            "SYSTEM": {"cpu": "1 %"},
            "B_MOD": {"total": 3, "items[site/list]": 5, "latest_item_date[site/list]": "2026-12-16", "x[only]": 1},
            "A_MOD": {"last": "v"},
        }
        self.assertEqual(nc.make_metrics_text(all_metrics).split("\n"), [
            "A_MOD", "- last: v",
            "B_MOD", "- total: 3", "- items[site/list]: 5　,　2026-12-16", "- x[only]: 1",
        ])

    def test_metrics_text_groups_dotted_keys(self):
        mod = {
            "connect_state": "connectable",
            'upload_period["A"].successes': 5, 'upload_period["A"].failures': 0,
            'upload_period["B.x"].successes': 1,
            "upload_period_total.successes": 6, "upload_period_total.success_rate": 1.0,
            "upload_period_start": "2026-12-20T10:00:00",
            "items[site.a/list]": 5, "latest_item_date[site.a/list]": "2026-12-16",
        }
        self.assertEqual(nc.make_metrics_text({"S3": mod}).split("\n"), [
            "S3", "- connect_state: connectable", "- upload_period_start: 2026-12-20T10:00:00",
            "- items[site.a/list]: 5　,　2026-12-16",
            '- upload_period["A"]: successes=5  failures=0',
            '- upload_period["B.x"]: successes=1',
            "- upload_period_total: successes=6  success_rate=1.0",
        ])
        # 表示文字列（Teams の diff_keys の差など）は、渡された val_str をそのまま使う
        lines = nc.pair_bracket_lines({"a.b": 3, "a.c": 4}, {"a.b": "+1", "a.c": "4"})
        self.assertEqual(lines, [("a", "b=+1  c=4")])


if __name__ == "__main__":
    unittest.main(verbosity=2)
