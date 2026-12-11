# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Single Run Test [Act Trigger: Decision Tree Diag]
# Ver: 01.b.20261211    By: IWATA,Y.'s Agent AI
# Mod: 設定例・見本のモデルを使うテストを別のファイルに分け、このファイルはテストの中で作るモデルだけで確かめる形にした
########################################
a_dtree_diag_trigger に Sin 波のセグメントを渡し、一時フォルダの判定結果 CSV を確かめるテスト

    確認すること（モデルはテストの中で作る）
      1. CSV の val に、モデル・統計量・予測値・judge・leaf_node・path_no・path が入る
      2. 推論が、木を根から葉へたどった結果（分岐の条件・カテゴリの対応表）と一致する（分類・回帰の小さなモデルで確かめる）
      3. 予測値を元にする judge（in / range、上から順、最小以上・最大未満、既定値。to は str・int など出力列の dtype の値）が動く
      4. anomaly_column の列の値で正常／異常が決まる。省略時は常に正常。値が 0 / 1 以外のセグメントはスキップする
      5. 品番などの値でモデルを切り替えられる（model_val_map / default_model）
      6. 統計量を計算できない・カテゴリの対応表に無い値のセグメントは、判定をスキップして止まらない
      7. 設定・モデルの誤り（予測値の列が無い・2つある、dtype と問題の種類が合わない、特徴量が out_coldef に無い、
         anomaly_column の dtype・to が不正、モデルの形式の版が違う）で、起動時に止まる

実行: tri_s10_stream/ で  python -m unittest _test.test_s12_act_diag_dtree -v
"""
import copy
import csv
import json
import math
import os
import queue
import shutil
import sys
import tempfile
import threading
import unittest
from   datetime import datetime as dt, timedelta
from   typing   import Any, Dict, List, Tuple
from   unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # tri_s10_stream/（src の親）
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import src.tri_s00_supervise_base as base
from   src.tri_s01_error_if import ErrorIF

FIND_COLS = ["Timestamp", "LOT", "Sin", "CL"]
COL_DEF: Dict[int, Any] = {i: [n, "str", "key", "key", ""] for i, n in enumerate(list(base.SEG_HEADER_COLS) + FIND_COLS)}


_WAVE = object()  # fill の既定値（Sin 波を作る）


def _segment(seg_id: int, amp: float, lot: str = "LT0001", n: int = 50, fill: Any = _WAVE) -> List[List[Any]]:
    """Sin 波のセグメント（先頭の固定4列は stream_core が付ける形）。fill を渡すと、Sin 列の全行をその値にする（None も可）"""
    t0 = dt(2026, 12, 11, 10, 0, 0) + timedelta(seconds=seg_id * 10)
    return [[seg_id, i, t0 + timedelta(milliseconds=100 * i), 0, t0 + timedelta(milliseconds=100 * i), lot,
             (amp * math.sin(2 * math.pi * i / n) + 4.7) if fill is _WAVE else fill, 0] for i in range(n)]


def _node_split(i: int, feature: str, thr: float, t: int, f: int) -> Dict[str, Any]:
    return {"node": i, "feature": feature, "threshold": thr, "condition": f"{feature} <= {thr}", "depth": 0,
            "is_leaf": False, "parent": None, "child_if_true": t, "child_if_false": f, "samples": 1, "samples_ratio": 1.0}


def _node_leaf(i: int, pred: Any, rounded: Any = None) -> Dict[str, Any]:
    n = {"node": i, "depth": 1, "is_leaf": True, "parent": 0, "samples": 1, "samples_ratio": 1.0, "prediction": pred}
    if rounded is not None:
        n["prediction_rounded"] = rounded
    return n


def _model(problem_type: str, features: List[str], category_map: Dict[str, List[str]], nodes: List[Dict[str, Any]],
           paths: List[Dict[str, Any]], **info: Any) -> Dict[str, Any]:
    return {"model_info": {"format": "TriOnEdge_DecisionTree", "format_version": 2,
                           "generator": {"module": "test", "version": "test"}, "problem_type": problem_type, "target": "y",
                           "feature_col_names": features, "category_map": category_map, **info},
            "train_result": {},
            "model_detail": {"n_nodes": len(nodes), "n_leaves": sum(n["is_leaf"] for n in nodes), "depth": 2,
                             "nodes": nodes, "paths": paths}}


# 分類（カテゴリの特徴量あり）：Sin_max <= 110 かつ LOT_mode が LT0001 なら "OK"、LT0002 なら "NG"、Sin_max > 110 なら "NG"
CLF_MODEL = _model("clf", ["Sin_max", "LOT_mode"], {"LOT_mode": ["LT0001", "LT0002"]},
                   [_node_split(0, "Sin_max", 110.0, 1, 2), _node_split(1, "LOT_mode", 0.5, 3, 4),
                    _node_leaf(2, "NG"), _node_leaf(3, "OK"), _node_leaf(4, "NG")],
                   [{"path_no": 0, "prediction": "OK", "leaf_depth": 2, "leaf_node": 3, "samples": 1, "samples_ratio": 1.0,
                     "path": [{"depth": 0, "node": 0, "condition": "Sin_max <= 110"}, {"depth": 1, "node": 1, "condition": "LOT_mode in ['LT0001']"}]},
                    {"path_no": 1, "prediction": "NG", "leaf_depth": 2, "leaf_node": 4, "samples": 1, "samples_ratio": 1.0,
                     "path": [{"depth": 0, "node": 0, "condition": "Sin_max <= 110"}, {"depth": 1, "node": 1, "condition": "LOT_mode in ['LT0002']"}]},
                    {"path_no": 2, "prediction": "NG", "leaf_depth": 1, "leaf_node": 2, "samples": 1, "samples_ratio": 1.0,
                     "path": [{"depth": 0, "node": 0, "condition": "Sin_max > 110"}]}],
                   classes=["NG", "OK"])
CLF_COLS = ({"0": [2, "max"], "1": [1, "mode"], "10": [-1, "predict"], "11": [10, "judge", [{"in": ["NG"], "to": 1}], 0]},
            {"0": ["Sin_max", "float", "numeric", "explanatory", ""], "1": ["LOT_mode", "str", "categorical", "explanatory", ""],
             "10": ["y_pred", "str", "categorical", "explanatory", ""], "11": ["y_ng", "int", "categorical", "explanatory", ""]})

# 回帰：Sin_max <= 80 なら 10.0、<= 120 なら 20.0、それより大きければ 40.0
RGR_MODEL = _model("rgr", ["Sin_max"], {},
                   [_node_split(0, "Sin_max", 120.0, 1, 2), _node_leaf(2, 40.0, 40.0), _node_split(1, "Sin_max", 80.0, 3, 4),
                    _node_leaf(3, 10.0, 10.0), _node_leaf(4, 20.123456, 20.123)],
                   [{"path_no": 0, "prediction_rounded": 10.0, "leaf_depth": 2, "leaf_node": 3, "samples": 1, "samples_ratio": 1.0, "path": []},
                    {"path_no": 1, "prediction_rounded": 20.123, "leaf_depth": 2, "leaf_node": 4, "samples": 1, "samples_ratio": 1.0, "path": []},
                    {"path_no": 2, "prediction_rounded": 40.0, "leaf_depth": 1, "leaf_node": 2, "samples": 1, "samples_ratio": 1.0, "path": []}])
# 修正：ノード番号と並び順を合わせる（_load_dtree_model は node == 位置 を求める）
RGR_MODEL["model_detail"]["nodes"] = sorted(RGR_MODEL["model_detail"]["nodes"], key=lambda n: n["node"])
RGR_COLS = ({"0": [2, "max"], "10": [-1, "predict"],
             "11": [10, "judge", [{"range": [None, 15], "to": "LOW"}, {"range": [30, None], "to": "HIGH"}], "MID"],
             "12": [10, "judge", [{"range": [None, 15], "to": 1}, {"range": [30, None], "to": 1}], 0]},
            {"0": ["Sin_max", "float", "numeric", "explanatory", ""], "10": ["y_pred", "float", "numeric", "explanatory", ""],
             "11": ["y_level", "str", "categorical", "explanatory", ""], "12": ["y_ng", "int", "categorical", "explanatory", ""]})


class DiagDtreeTestBase(unittest.TestCase):
    """共通の準備と補助（テストは持たない。設定例を使うテストからも使う）"""

    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="tri_diag_dtree_")
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.out = os.path.join(self.tmp, "out")
        self.logs: List[str] = []
        p = mock.patch.object(base, "output_log", lambda tag, msg, log_file="": self.logs.append(str(msg)))
        p.start()
        self.addCleanup(p.stop)
        ErrorIF.init()
        ErrorIF.drain_events()

    # ---- helper ----
    def _write_model(self, model: Dict[str, Any], name: str) -> str:
        path = os.path.join(self.tmp, name)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(model, f)
        return path

    def _config(self, cols: Tuple[Dict, Dict], model_path: str, **extra: Any) -> Dict[str, Any]:
        return {"column_register_map": copy.deepcopy(cols[0]), "out_coldef": copy.deepcopy(cols[1]),
                "anomaly_column": "11" if "11" in cols[1] and cols[1]["11"][1] == "int" else "12",
                "model_select_col_idx": 1, "model_val_map": {"m0": []}, "default_model": "m0",
                "models": {"m0": {"model_json": model_path}}, "save_dir": self.out,
                "normal_file_pfx": "OK", "anomaly_file_pfx": "NG", **extra}

    def _run(self, segments: List[List[List[Any]]], config: Dict[str, Any]) -> threading.Event:
        from src.diag.tri_s12_act_diag_dtree import a_dtree_diag_trigger
        q, stop = queue.Queue(), threading.Event()
        for seg in segments:
            q.put(seg)
        q.put(None)
        t = threading.Thread(target=a_dtree_diag_trigger, args=(q, COL_DEF, config, stop), daemon=True)
        t.start()
        t.join(timeout=20)
        self.assertFalse(t.is_alive())
        return stop

    def _results(self) -> List[Tuple[str, Dict[str, Any]]]:
        """(ファイル名の先頭, {seg_id, anomaly, val}) を seg_id の順に返す"""
        out = []
        for fn in sorted(os.listdir(self.out)) if os.path.isdir(self.out) else []:
            with open(os.path.join(self.out, fn), encoding="utf-8") as f:
                rows = list(csv.reader(f))
            self.assertEqual(rows[0], ["seg_id", "anomaly", "val"])
            out.append((fn.split("0")[0].rstrip("_"), {"seg_id": int(rows[1][0]), "anomaly": int(rows[1][1]), "val": json.loads(rows[1][2])}))
        return sorted(out, key=lambda x: x[1]["seg_id"])

    def _startup_error(self) -> str:
        ev = [e for e in ErrorIF.drain_events() if e.get("phase") == "startup"]
        return str(ev[0]) if ev else ""


class TestActDiagDtree(DiagDtreeTestBase):

    # ---- 2・3・4. 分類（カテゴリあり）：推論のたどり方、judge（in）、anomaly ----
    def test_clf_with_category(self):
        cfg = self._config(CLF_COLS, self._write_model(CLF_MODEL, "clf.json"))
        self._run([_segment(1, 100.0, "LT0001"), _segment(2, 100.0, "LT0002"), _segment(3, 130.0, "LT0001")], cfg)
        res = self._results()
        self.assertEqual([(r["val"]["y_pred"], r["val"]["leaf_node"], r["val"]["path_no"], r["anomaly"], pfx) for pfx, r in res],
                         [("OK", 3, 0, 0, "OK"), ("NG", 4, 1, 1, "NG"), ("NG", 2, 2, 1, "NG")])
        self.assertEqual(res[1][1]["val"]["path"], ["Sin_max <= 110", "LOT_mode in ['LT0002']"])
        v = res[1][1]["val"]
        self.assertEqual(set(v), {"model", "Sin_max", "LOT_mode", "y_pred", "y_ng", "leaf_node", "path_no", "path"})
        self.assertEqual(v["model"], "m0")

    def test_rgr_judge_range_and_rounded(self):
        cfg = self._config(RGR_COLS, self._write_model(RGR_MODEL, "rgr.json"))
        self._run([_segment(1, 70.0), _segment(2, 100.0), _segment(3, 130.0), _segment(4, 0.0, fill=120.0)], cfg)
        res = self._results()
        got = [(r["val"]["y_pred"], r["val"]["y_level"], r["val"]["y_ng"], r["anomaly"], r["val"].get("prediction_rounded")) for _, r in res]
        self.assertEqual(got[:3], [(10.0, "LOW", 1, 1, 10.0), (20.123456, "MID", 0, 0, 20.123), (40.0, "HIGH", 1, 1, 40.0)])
        self.assertEqual(res[3][1]["val"]["Sin_max"], 120.0)                    # 閾値ちょうどは true 側（<=）
        self.assertEqual(res[3][1]["val"]["y_pred"], 20.123456)

    def test_anomaly_column_omitted_is_always_normal(self):
        cfg = self._config(CLF_COLS, self._write_model(CLF_MODEL, "clf.json"))
        del cfg["anomaly_column"]
        self._run([_segment(1, 130.0)], cfg)
        res = self._results()
        self.assertEqual([(pfx, r["anomaly"], r["val"]["y_pred"], r["val"]["y_ng"]) for pfx, r in res], [("OK", 0, "NG", 1)])
        self.assertTrue(any("anomaly_column が未指定" in m for m in self.logs))

    def test_anomaly_value_not_0_1_is_skipped(self):
        cols = copy.deepcopy(CLF_COLS)
        cols[0]["5"], cols[1]["5"] = [2, "count"], ["Sin_count", "int", "numeric", "explanatory", ""]
        cfg = self._config(cols, self._write_model(CLF_MODEL, "clf.json"), anomaly_column="5")
        stop = self._run([_segment(1, 100.0)], cfg)                            # count = 50（0 / 1 ではない）
        self.assertFalse(stop.is_set())
        self.assertEqual(self._results(), [])
        self.assertTrue(any("0 / 1 ではない" in m for m in self.logs))

    # ---- 5. モデルの切り替え ----
    def test_model_switch(self):
        p_clf = self._write_model(CLF_MODEL, "clf.json")
        p_alt = self._write_model(_model("clf", ["Sin_max"], {}, [_node_leaf(0, "OK")],
                                         [{"path_no": 0, "prediction": "OK", "leaf_depth": 0, "leaf_node": 0, "samples": 1, "samples_ratio": 1.0, "path": []}],
                                         classes=["OK"]), "alt.json")
        cfg = self._config(CLF_COLS, p_clf, model_val_map={"m0": ["LT0001"], "m1": ["LT0009"]},
                           models={"m0": {"model_json": p_clf}, "m1": {"model_json": p_alt}}, default_model=None)
        self._run([_segment(1, 130.0, "LT0001"), _segment(2, 130.0, "LT0009"), _segment(3, 130.0, "LT0005")], cfg)
        res = self._results()
        self.assertEqual([(r["seg_id"], r["val"]["model"], r["val"]["y_pred"]) for _, r in res], [(1, "m0", "NG"), (2, "m1", "OK")])
        self.assertTrue(any("該当モデルが見つかりません" in m for m in self.logs))   # LT0005 はスキップ

    # ---- 6. スキップ ----
    def test_skip_unknown_category_and_missing_stats(self):
        cfg = self._config(CLF_COLS, self._write_model(CLF_MODEL, "clf.json"))
        stop = self._run([_segment(1, 100.0, "LT0007"), _segment(2, 0.0, fill=None), _segment(3, 0.0, fill="x"), _segment(4, 100.0)], cfg)
        self.assertFalse(stop.is_set())
        res = self._results()
        self.assertEqual([r["seg_id"] for _, r in res], [4])
        self.assertTrue(any("カテゴリの対応表にありません" in m for m in self.logs))
        self.assertEqual(sum("の値がありません" in m for m in self.logs), 2)        # Sin が None・数値でない

    # ---- 7. 起動時のエラー ----
    def _assert_startup_error(self, cfg: Dict[str, Any], expect: str) -> None:
        ErrorIF.drain_events()
        stop = self._run([_segment(1, 100.0)], cfg)
        self.assertTrue(stop.is_set(), expect)
        err = self._startup_error()
        self.assertIn(expect, err)

    def test_startup_errors(self):
        p_clf = self._write_model(CLF_MODEL, "clf.json")
        cases = []
        c = self._config(CLF_COLS, p_clf); del c["column_register_map"]["10"]; del c["out_coldef"]["10"]
        del c["column_register_map"]["11"]; del c["out_coldef"]["11"]; c["anomaly_column"] = None
        cases.append((c, "予測値の列"))
        c = self._config(CLF_COLS, p_clf); c["column_register_map"]["12"] = [-1, "predict"]; c["out_coldef"]["12"] = ["p2", "str", "", "", ""]
        cases.append((c, "1つだけ"))
        c = self._config(CLF_COLS, p_clf); c["out_coldef"]["10"][1] = "float"
        cases.append((c, "合いません"))
        c = self._config(CLF_COLS, p_clf); c["out_coldef"]["0"][0] = "Sin_maximum"
        cases.append((c, "out_coldef の統計量の列名に無い"))
        c = self._config(CLF_COLS, p_clf); c["out_coldef"]["11"][1] = "str"
        cases.append((c, "dtype は int"))
        c = self._config(CLF_COLS, p_clf); c["column_register_map"]["11"] = [10, "judge", [{"in": ["NG"], "to": 2}], 0]
        cases.append((c, "0 か 1"))
        bad = copy.deepcopy(CLF_MODEL); bad["model_info"]["format_version"] = 1
        cases.append((self._config(CLF_COLS, self._write_model(bad, "bad.json")), "読めない形式"))
        for cfg, expect in cases:
            with self.subTest(expect=expect):
                self._assert_startup_error(cfg, expect)


if __name__ == "__main__":
    unittest.main(verbosity=2)
