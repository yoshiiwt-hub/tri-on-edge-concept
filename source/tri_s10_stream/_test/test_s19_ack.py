# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [Util: ack file]
# Ver: 01.a.20261212    By: IWATA,Y.'s Agent AI
# Mod: 新規
########################################
tri_s19_util の get_ack_config / make_ack_file のテスト（一時フォルダに ack ファイルを作って確かめる）

    確認すること
      1. done モード：ack_ext に書いた拡張子（done / .done / ack）で {ファイル}.{拡張子} ができる。空なら作らない
      2. judge モード：正常なら ack_ext_normal、異常なら ack_ext_anomaly の拡張子でできる。片方が空なら、その結果のときは作らない
      3. judge モードでも、判定の無い Act（anomaly を渡さない）は done モードと同じ扱いになる
      4. ack_mode を省略すると done モード
      5. 設定の誤り（ack_mode が done / judge 以外、judge で両方空・同じ値、拡張子が文字列でない）で ValueError

実行: tri_s10_stream/ で  python -m unittest _test.test_s19_ack -v
"""
import os
import shutil
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # tri_s10_stream/（src の親）
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import src.tri_s19_util as utl


class TestAckFile(unittest.TestCase):

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="test_ack_")
        self.csv = os.path.join(self.tmp, "result.csv")
        with open(self.csv, "w") as f:
            f.write("seg_id,anomaly,val\n")
        return None

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)
        return None

    def _acks(self) -> list:
        return sorted(n for n in os.listdir(self.tmp) if n != "result.csv")

    def _make(self, config: dict, anomaly=None):
        return utl.make_ack_file(self.csv, utl.get_ack_config(config), anomaly, wait_sec=0)

    def test_done_mode_ext(self):
        for ext, expected in (("done", "result.csv.done"), (".done", "result.csv.done"), ("ack", "result.csv.ack")):
            with self.subTest(ext=ext):
                path = self._make({"ack_ext": ext})
                self.assertEqual(os.path.basename(path), expected)
                self.assertEqual(self._acks(), [expected])
                os.remove(path)
        self.assertIsNone(self._make({"ack_ext": ""}))
        self.assertIsNone(self._make({}))
        self.assertEqual(self._acks(), [])
        return None

    def test_done_mode_ignores_anomaly(self):
        self._make({"ack_ext": "done"}, anomaly=1)
        self.assertEqual(self._acks(), ["result.csv.done"])
        return None

    def test_default_mode_is_done(self):
        self.assertEqual(utl.get_ack_config({"ack_ext": "done"})["mode"], "done")
        self.assertEqual(utl.get_ack_config({"ack_mode": "", "ack_ext": "done"})["mode"], "done")
        return None

    def test_judge_mode(self):
        cfg = {"ack_mode": "judge", "ack_ext": "done", "ack_ext_normal": "ok", "ack_ext_anomaly": ".ng"}
        self._make(cfg, anomaly=0)
        self.assertEqual(self._acks(), ["result.csv.ok"])
        os.remove(self.csv + ".ok")
        self._make(cfg, anomaly=1)
        self.assertEqual(self._acks(), ["result.csv.ng"])
        return None

    def test_judge_mode_one_side_empty(self):
        cfg = {"ack_mode": "judge", "ack_ext_normal": "", "ack_ext_anomaly": "ng"}
        self.assertIsNone(self._make(cfg, anomaly=0))
        self.assertEqual(self._acks(), [])
        self._make(cfg, anomaly=1)
        self.assertEqual(self._acks(), ["result.csv.ng"])
        return None

    def test_judge_mode_without_anomaly_is_done(self):
        cfg = {"ack_mode": "judge", "ack_ext": "done", "ack_ext_normal": "ok", "ack_ext_anomaly": "ng"}
        self._make(cfg)
        self.assertEqual(self._acks(), ["result.csv.done"])
        return None

    def test_invalid_config(self):
        bad = [
            {"ack_mode": "both"},
            {"ack_mode": "judge"},
            {"ack_mode": "judge", "ack_ext_normal": "", "ack_ext_anomaly": ""},
            {"ack_mode": "judge", "ack_ext_normal": "ok", "ack_ext_anomaly": ".ok"},
            {"ack_ext": 1},
            {"ack_mode": "judge", "ack_ext_normal": ["ok"], "ack_ext_anomaly": "ng"},
        ]
        for cfg in bad:
            with self.subTest(cfg=cfg):
                with self.assertRaises(ValueError):
                    utl.get_ack_config(cfg)
        return None


if __name__ == "__main__":
    unittest.main(verbosity=2)
