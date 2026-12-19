# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Decision Tree Learning (Classifier / Regressor)
# Ver: 01.c.20261215    By: IWATA,Y.'s Agent AI
# Mod: ファイル名を [dataset_title]_sv_DTree_v{MODEL_FORMAT_VERSION}.json にした（日時を付けない。同名のファイルがあれば飛ばす）。設定の title は使わない。
#      model_info に dataset_info（dataset_title / dataset_module / dataset_comment）を入れる
# Ver: 01.b.20261210    By: IWATA,Y.'s Agent AI
# Mod: 出力を1つの JSON（model_info / train_result / model_detail（nodes / paths））にした。prediction_rounded（prediction_round 桁で四捨五入）を追加。
#      ファイル名を {title}_{MODEL_TYPE}_{MODEL_FORMAT_VERSION}_{日時}.json にした
########################################
学習データから決定木（分類・回帰）を学習し、人が読めて、そのまま Stream の推論にも使えるモデルを JSON で出力する

主要関数:
main                # 学習・評価して、モデルの JSON を保存する（tri_s20_learn_sv_runner から呼ばれる）。
search_max_depth    # max_depth_list の値を、学習用データの交差検証で試し、一番良い値を選ぶ。
export_model_json   # 出力の dict（model_info / train_result / model_detail）を作る。
predict_from_model  # 出力の dict（model_detail.nodes）で、標準ライブラリだけで1行を推論する（Stream の Act を作るときの見本）。

位置づけ: 出力の [dataset_title]_sv_DTree_v{format_version}.json（例: Mpg_sv_DTree_v2.json）は、人が分岐を確かめるのにも、Stream の推論にも使う。教師なし学習（MT 法・ガードバンド）の入口は tri_s20_learn_us_runner。
出力の構成:
    model_info   : format（TriOnEdge_DecisionTree）/ format_version（JSON の構成の版）/ generator（作ったモジュールと、そのコードの Ver）/
                   dataset_info（dataset_title / dataset_module / dataset_comment。runner から渡されたときだけ）/
                   problem_type / target / feature_col_names / category_map（分類は classes も）
    train_result : max_depth / score / max_depth_search / feature_importance / params / n_data / created_at
    model_detail : n_nodes / n_leaves / depth / nodes（ノードの一覧）/ paths（葉までの道筋の一覧。prediction の小さい順。分類はクラスの順）
    推論は nodes の feature / threshold を使う（feature の値（カテゴリは category_map での番号）が threshold 以下なら child_if_true へ、
    そうでなければ child_if_false へ。葉の prediction を返す）。人は condition（丸めた表記）と paths を読む。
    カテゴリの threshold は、値ではなく category_map の番号に対する閾値。
    分岐のノードは prediction を持たず、葉のノードは feature / threshold / condition / child_* を持たない。
設計意図: Stream 側に sklearn を持ち込まないよう、モデルは pickle ではなく JSON で渡す。人が見る内容と推論の内容を1つのファイルにし、ずれが起きないようにする。
            上の階層（model_info / train_result / model_detail）は、決定木以外のモデルでも同じ枠組みにする（model_detail の中身だけをモデルごとに変える）。
            max_depth はテスト用データを使わずに選び（学習用データの交差検証）、最終評価が甘くならないようにする。同点のときは浅い方を選ぶ。
前提・制約: 目的変数は col_def の exp/obj が objective の列（1つだけ）。問題の種類は、目的変数の num/cat から決める（categorical=分類、numeric=回帰）。
            特徴量の列名は、Stream で推論するときの統計量の列名と一致させる（MT 法の mt_target_col_names と同じ制約）。
            カテゴリの特徴量は、値を文字列にして対応表で整数にする。表にない値・欠損は、predict_from_model が None を返す（推論しない）。
"""
MODULE_NAME = "LEARN_DTREE"

"""standard library"""
from   datetime import datetime as dt
from   decimal  import Decimal, ROUND_HALF_UP
import math
import os
import re
import struct
import sys
import traceback
from   pathlib import Path
from   typing   import Any, Dict, List, Optional, Tuple

"""external library（学習専用モジュールのため使用可）"""
import numpy as np
import pandas as pd
from   sklearn.metrics import accuracy_score, f1_score, mean_absolute_error, mean_squared_error, r2_score
from   sklearn.model_selection import KFold, StratifiedKFold, cross_val_score, train_test_split
from   sklearn.tree import DecisionTreeClassifier, DecisionTreeRegressor

"""local module"""
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    sys_dir = Path(sys._MEIPASS)
else:
    sys_dir = Path(__file__).resolve().parent.parent
if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
import tri_s29_util as utl


MODEL_TYPE           = "DecisionTree"            # format の名前に使う
FILE_KIND            = "DTree"                   # 出力ファイル名の種別（[dataset_title]_sv_DTree_v2.json）
MODEL_FORMAT         = f"TriOnEdge_{MODEL_TYPE}"
MODEL_FORMAT_VERSION = 2  # JSON の構成を変えたときだけ上げる（コードの Ver とは別）


########################################
# 列の決定・前処理
########################################
def _resolve_columns(df: pd.DataFrame, col_def: Dict[str, Any], config: Dict[str, Any]) -> Tuple[str, str, List[str], List[str]]:
    """
    目的変数・問題の種類・特徴量・カテゴリの特徴量を決める
    Returns: target, problem_type（"clf" / "rgr"）, feature_cols, cat_cols
    """
    entries = [col_def[k] for k in sorted(col_def.keys(), key=int)]
    role    = {e[0]: e[2] for e in entries}

    objectives = [e[0] for e in entries if e[3] == "objective"]
    if len(objectives) != 1:
        raise ValueError(f"目的変数（exp/obj が objective の列）は1つだけにしてください: {objectives}")
    target = objectives[0]

    problem_type = config.get("problem_type", "auto")
    if problem_type in (None, "", "auto"):
        if   role[target] == "categorical": problem_type = "clf"
        elif role[target] == "numeric":     problem_type = "rgr"
        else: raise ValueError(f"目的変数 {target!r} の num/cat が {role[target]!r} のため、問題の種類を決められません（problem_type で指定してください）")
    if problem_type not in ("clf", "rgr"):
        raise ValueError(f"problem_type は auto / clf / rgr のどれかにしてください: {problem_type!r}")

    feature_cols = config.get("feature_col_names") or [e[0] for e in entries if e[3] == "explanatory" and e[2] in ("numeric", "categorical")]
    if not feature_cols:
        raise ValueError("特徴量がありません（col_def の explanatory の列、または feature_col_names を指定してください）")
    if target in feature_cols:
        raise ValueError(f"feature_col_names に目的変数 {target!r} が入っています")

    missing = [c for c in feature_cols + [target] if c not in df.columns]
    if missing:
        raise ValueError(f"df に無い列があります: {missing}（df列={list(df.columns)}）")

    cat_cols = [c for c in feature_cols if role.get(c) == "categorical" or not pd.api.types.is_numeric_dtype(df[c])]
    return target, problem_type, feature_cols, cat_cols


def _encode_categories(df: pd.DataFrame, cat_cols: List[str]) -> Tuple[pd.DataFrame, Dict[str, List[str]]]:
    """カテゴリの特徴量を、値の文字列の昇順の番号に置き換える。対応表（列名 → 値の一覧。番号＝位置）も返す"""
    df = df.copy()
    category_map: Dict[str, List[str]] = {}
    for c in cat_cols:
        values = sorted(df[c].astype(str).unique().tolist())
        category_map[c] = values
        df[c] = df[c].astype(str).map({v: i for i, v in enumerate(values)}).astype(float)
    return df, category_map


########################################
# max_depth の探索
########################################
def _new_model(problem_type: str, max_depth: Optional[int], config: Dict[str, Any]):
    params = dict(
        max_depth=max_depth,
        min_samples_leaf=int(config.get("min_samples_leaf", 1)),
        min_samples_split=int(config.get("min_samples_split", 2)),
        random_state=config.get("random_state", 0),
    )
    if config.get("criterion"):
        params["criterion"] = config["criterion"]
    return DecisionTreeClassifier(**params) if problem_type == "clf" else DecisionTreeRegressor(**params)


def search_max_depth(
    x_train: np.ndarray, y_train: np.ndarray, problem_type: str, config: Dict[str, Any]
) -> Tuple[Optional[int], List[Dict[str, Any]]]:
    """
    max_depth_list の値を、学習用データの k 分割交差検証で試し、スコアの平均が一番良い値を選ぶ
    （分類は F1（weighted）・層化、回帰は R2。同点なら浅い方。None（深さ無制限）は一番深いものとして扱う）
    Returns: 選んだ max_depth, 探索の結果（値ごとのスコアの平均・標準偏差）
    """
    depth_list = config.get("max_depth_list", [None])
    if not isinstance(depth_list, list) or not depth_list:
        raise ValueError(f"max_depth_list は1つ以上の値のリストにしてください: {depth_list!r}")
    depth_list = [None if d is None else int(d) for d in depth_list]

    if len(depth_list) == 1:
        utl.log(f"max_depth_list の値が1つのため、探索せずに max_depth={depth_list[0]} を使います", MODULE_NAME)
        return depth_list[0], []

    n_folds = int(config.get("cv_folds", 5))
    rs      = config.get("random_state", 0)
    if problem_type == "clf":
        n_folds = min(n_folds, int(pd.Series(y_train).value_counts().min()))
        scoring, cv_ = "f1_weighted", (StratifiedKFold(n_splits=n_folds, shuffle=True, random_state=rs) if n_folds >= 2 else None)
    else:
        n_folds = min(n_folds, len(y_train))
        scoring, cv_ = "r2", (KFold(n_splits=n_folds, shuffle=True, random_state=rs) if n_folds >= 2 else None)

    if cv_ is None:
        utl.log(f"WARNING  交差検証の分割数が2未満になるため（データ・クラスの件数が少ない）、探索せずに先頭の max_depth={depth_list[0]} を使います", MODULE_NAME)
        return depth_list[0], []

    results: List[Dict[str, Any]] = []
    for d in depth_list:
        scores = cross_val_score(_new_model(problem_type, d, config), x_train, y_train, cv=cv_, scoring=scoring)
        results.append({"max_depth": d, "scoring": scoring, "cv_folds": n_folds,
                        "score_mean": float(np.mean(scores)), "score_std": float(np.std(scores))})
        utl.log(f"max_depth={d}  {scoring}={np.mean(scores):.4f} ± {np.std(scores):.4f}  (cv={n_folds})", MODULE_NAME)

    depth_key = lambda d: math.inf if d is None else d
    best = sorted(results, key=lambda r: (-round(r["score_mean"], 12), depth_key(r["max_depth"])))[0]
    utl.log(f"max_depth を選択: {best['max_depth']}  {scoring}={best['score_mean']:.4f}", MODULE_NAME)
    return best["max_depth"], results


########################################
# 評価
########################################
def _evaluate(model, x: np.ndarray, y: np.ndarray, problem_type: str) -> Dict[str, float]:
    if len(y) == 0:
        return {}
    pred = model.predict(x)
    if problem_type == "clf":
        return {"n": int(len(y)), "accuracy": float(accuracy_score(y, pred)),
                "f1_weighted": float(f1_score(y, pred, average="weighted"))}
    return {"n": int(len(y)), "r2": float(r2_score(y, pred)),
            "mae": float(mean_absolute_error(y, pred)), "rmse": float(math.sqrt(mean_squared_error(y, pred)))}


########################################
# 出力（Stream 用・人が見る用）
########################################
def _py(v: Any) -> Any:
    """numpy の値を JSON に書ける Python の値にする"""
    return v.item() if hasattr(v, "item") else v


def _leaf_value(model, node: int, problem_type: str) -> Any:
    """葉の予測値（分類はクラスのラベル、回帰は値）。sklearn の predict と同じ選び方（最大の位置。同点は先頭）"""
    val = model.tree_.value[node][0]
    if problem_type == "clf":
        return _py(model.classes_[int(np.argmax(val))])
    return float(val[0])


def _round_half_up(v: float, ndigits: int) -> float:
    """四捨五入（Python の round() は偶数への丸めのため使わない）"""
    return float(Decimal(repr(float(v))).quantize(Decimal(1).scaleb(-ndigits), rounding=ROUND_HALF_UP))


def _module_version() -> Optional[str]:
    """このモジュールの冒頭の「# Ver:」を読む（generator.version に記録する）"""
    m = re.search(r"# Ver: (\S+)", __doc__ or "")
    return m.group(1) if m else None


def export_model_json(model, problem_type: str, target: str, feature_cols: List[str],
                      category_map: Dict[str, List[str]], train_result: Dict[str, Any],
                      prediction_round: int = 3, dataset_info: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    """
    出力の dict（model_info / train_result / model_detail）を作る
    threshold・prediction は丸めない（推論結果を sklearn と一致させるため）。人が読む condition・prediction_rounded は丸める
    """
    t = model.tree_
    n_total = int(t.n_node_samples[0])

    parent: List[Optional[int]] = [None] * t.node_count
    depth:  List[int]           = [0] * t.node_count
    for i in range(t.node_count):  # sklearn のノード番号は、親が子より小さい
        for c in (t.children_left[i], t.children_right[i]):
            if c != -1:
                parent[c], depth[c] = i, depth[i] + 1

    def _conditions(node: int) -> Tuple[str, str]:
        """分岐の条件（満たすとき＝child_if_true へ、満たさないとき＝child_if_false へ）を文字列にする"""
        f, thr = feature_cols[t.feature[node]], float(t.threshold[node])
        if f in category_map:
            vals = category_map[f]
            return (f"{f} in {[v for i, v in enumerate(vals) if i <= thr]}",
                    f"{f} in {[v for i, v in enumerate(vals) if i > thr]}")
        return f"{f} <= {thr:.6g}", f"{f} > {thr:.6g}"

    def _samples(node: int) -> Dict[str, Any]:
        n = int(t.n_node_samples[node])
        return {"samples": n, "samples_ratio": round(n / n_total, 4)}

    def _prediction(node: int) -> Dict[str, Any]:
        """葉の予測値。回帰は prediction と prediction_rounded、分類は prediction（クラス）だけ"""
        p = _leaf_value(model, node, problem_type)
        return {"prediction": p, "prediction_rounded": _round_half_up(p, prediction_round)} if problem_type == "rgr" else {"prediction": p}

    """nodes（キーの順序：node, feature, threshold, condition, depth, is_leaf, parent, child_if_true, child_if_false, samples, samples_ratio）"""
    nodes: List[Dict[str, Any]] = []
    for i in range(t.node_count):
        if t.children_left[i] == -1:
            node = {"node": i, "depth": depth[i], "is_leaf": True, "parent": parent[i], **_samples(i), **_prediction(i)}
        else:
            node = {"node": i, "feature": feature_cols[t.feature[i]], "threshold": float(t.threshold[i]), "condition": _conditions(i)[0],
                    "depth": depth[i], "is_leaf": False, "parent": parent[i],
                    "child_if_true": int(t.children_left[i]), "child_if_false": int(t.children_right[i]), **_samples(i)}
        if problem_type == "clf":
            ratio = t.value[i][0] / max(float(np.sum(t.value[i][0])), 1e-12)
            node["class_ratio"] = {str(_py(c)): round(float(r), 4) for c, r in zip(model.classes_, ratio)}
        nodes.append(node)

    """paths（各段の condition は、実際に通った側の条件）"""
    paths: List[Tuple[Any, Dict[str, Any]]] = []

    def _walk(node: int, steps: List[Dict[str, Any]]) -> None:
        if t.children_left[node] == -1:
            pred = _prediction(node)
            key  = "prediction_rounded" if problem_type == "rgr" else "prediction"
            paths.append((pred["prediction"], {key: pred[key], "leaf_depth": len(steps), "leaf_node": node,
                                               **_samples(node), "path": steps}))
            return None
        cond_t, cond_f = _conditions(node)
        _walk(int(t.children_left[node]),  steps + [{"depth": depth[node], "node": node, "condition": cond_t}])
        _walk(int(t.children_right[node]), steps + [{"depth": depth[node], "node": node, "condition": cond_f}])
        return None

    _walk(0, [])
    if problem_type == "clf":
        order = {_py(c): k for k, c in enumerate(model.classes_)}
        paths.sort(key=lambda x: (order[x[0]], -x[1]["samples"]))
    else:
        paths.sort(key=lambda x: (x[0], -x[1]["samples"]))

    model_info: Dict[str, Any] = {
        "format": MODEL_FORMAT,
        "format_version": MODEL_FORMAT_VERSION,
        "generator": {"module": Path(__file__).stem, "version": _module_version()},
        **({"dataset_info": dataset_info} if dataset_info else {}),  # どのデータで作ったか（人が見るため。推論では使わない）
        "problem_type": problem_type,
        "target": target,
        "feature_col_names": feature_cols,
        "category_map": category_map,
    }
    if problem_type == "clf":
        model_info["classes"] = [_py(c) for c in model.classes_]

    return {
        "model_info": model_info,
        "train_result": train_result,
        "model_detail": {
            "n_nodes": int(t.node_count),
            "n_leaves": int(model.get_n_leaves()),
            "depth": int(model.get_depth()),
            "nodes": nodes,
            "paths": [{"path_no": k, **p} for k, (_, p) in enumerate(paths)],
        },
    }


########################################
# 推論（標準ライブラリのみ。Stream の Act を作るときの見本）
########################################
def _to_float32(v: float) -> float:
    """sklearn の決定木は入力を float32 にしてから閾値と比べるため、同じ丸めをする"""
    return struct.unpack("f", struct.pack("f", float(v)))[0]


def predict_from_model(model: Dict[str, Any], row: Dict[str, Any]) -> Any:
    """
    出力の dict（export_model_json の戻り値、または保存した JSON）で、1行（列名 → 値）を推論する
    使うのは model_info の feature_col_names / category_map と、model_detail の nodes だけ
    特徴量が欠けている・数値にできない・カテゴリの対応表に無い値のときは None を返す（推論しない）
    """
    info  = model["model_info"]
    nodes = model["model_detail"]["nodes"]
    x: Dict[str, float] = {}
    cat_map = info.get("category_map") or {}
    for c in info["feature_col_names"]:
        v = row.get(c)
        if v is None:
            return None
        if c in cat_map:
            try:
                x[c] = float(cat_map[c].index(str(v)))
            except ValueError:
                return None
        else:
            try:
                v = float(v)
            except (TypeError, ValueError):
                return None
            if v != v:  # NaN
                return None
            x[c] = v

    node = nodes[0]
    while not node["is_leaf"]:
        nxt  = node["child_if_true"] if _to_float32(x[node["feature"]]) <= node["threshold"] else node["child_if_false"]
        node = nodes[nxt]
    return node["prediction"]


########################################
# Entry Point（runnerから呼び出される）
########################################
def main(TITLE: str, df: pd.DataFrame, col_def: Dict[str, Any], config: Dict[str, Any]) -> Tuple[Any, Dict[str, Any]]:
    """
    tri_s20_learn_sv_runner.py から呼び出されるエントリポイント（引数は tri_s21_learn_us_mt.main と同じ構成）
    Returns: 学習したモデル（sklearn）, 出力の dict（保存した JSON と同じ内容）。同名のファイルがあれば学習せずに (None, None)
    """
    utl.log("学習開始", MODULE_NAME)

    try:
        outdir   = config.get("outdir", "./output/")
        out_path = os.path.join(outdir, utl.out_name(TITLE, "sv", FILE_KIND, f"v{MODEL_FORMAT_VERSION}", ".json"))
        if utl.skip_if_exists(out_path, MODULE_NAME):
            return None, None

        target, problem_type, feature_cols, cat_cols = _resolve_columns(df, col_def, config)
        utl.log(f"target={target}  problem_type={problem_type}  features({len(feature_cols)})={feature_cols}  category={cat_cols}", MODULE_NAME)

        n_raw = len(df)
        df_ = df[feature_cols + [target]].dropna().reset_index(drop=True)
        if n_raw - len(df_):
            utl.log(f"使う列に欠損がある {n_raw - len(df_)} 行を除外（{n_raw} → {len(df_)} 行）", MODULE_NAME)
        if len(df_) < 2:
            raise ValueError(f"学習データが不足しています（有効件数={len(df_)}）。少なくとも2件以上必要です。")

        df_enc, category_map = _encode_categories(df_, cat_cols)
        x = df_enc[feature_cols].to_numpy(dtype=float)
        y = df_enc[target].to_numpy()
        if problem_type == "rgr":
            y = y.astype(float)

        """学習用・テスト用に分ける（分類は、各クラス2件以上あれば層化）"""
        test_size = float(config.get("test_size", 0.2))
        rs        = config.get("random_state", 0)
        if test_size > 0:
            stratify = y if (problem_type == "clf" and pd.Series(y).value_counts().min() >= 2) else None
            try:
                x_train, x_test, y_train, y_test = train_test_split(x, y, test_size=test_size, random_state=rs, stratify=stratify)
            except ValueError as e:
                utl.log(f"WARNING  層化して分けられないため、層化せずに分けます: {e}", MODULE_NAME)
                x_train, x_test, y_train, y_test = train_test_split(x, y, test_size=test_size, random_state=rs)
        else:
            x_train, y_train, x_test, y_test = x, y, x[:0], y[:0]
            utl.log("test_size=0 のため、全件を学習に使います（テスト用データでの評価はしません）", MODULE_NAME)
        utl.log(f"学習用={len(y_train)}件  テスト用={len(y_test)}件", MODULE_NAME)

        """max_depth を選び、学習用データ全体で学習する"""
        best_depth, search_results = search_max_depth(x_train, y_train, problem_type, config)
        model = _new_model(problem_type, best_depth, config).fit(x_train, y_train)

        score = {"train": _evaluate(model, x_train, y_train, problem_type), "test": _evaluate(model, x_test, y_test, problem_type)}
        utl.log(f"評価  train={score['train']}  test={score['test']}", MODULE_NAME)

        ts = dt.now().strftime('%Y%m%d%H%M%S')
        prediction_round = int(config.get("prediction_round", 3))
        importance = sorted(zip(feature_cols, model.feature_importances_.tolist()), key=lambda x: x[1], reverse=True)
        train_result = {
            "max_depth": best_depth,
            "score": score,
            "max_depth_search": search_results,
            "feature_importance": {k: round(v, 6) for k, v in importance},
            "params": {k: config.get(k) for k in ["max_depth_list", "min_samples_leaf", "min_samples_split",
                                                  "criterion", "test_size", "cv_folds", "random_state"]}
                      | {"prediction_round": prediction_round},
            "n_data": int(len(df_)),
            "created_at": ts,
        }
        out = export_model_json(model, problem_type, target, feature_cols, category_map, train_result, prediction_round,
                                config.get("dataset_info"))

        os.makedirs(outdir, exist_ok=True)
        utl.save_json(out, out_path, enc_="utf-8")
        utl.log(f"モデルを保存: {out_path}  ノード数={model.tree_.node_count}  葉の数={model.get_n_leaves()}  深さ={model.get_depth()}", MODULE_NAME)

    except Exception as e:
        utl.log(f"ERROR  {e}\n{traceback.format_exc()}", MODULE_NAME)
        raise

    utl.log("学習完了", MODULE_NAME)
    return model, out


########################################
# 単体テスト（load_pp のデータで学習し、predict_from_model が sklearn の predict と一致するか確かめる）
########################################
if __name__ == "__main__":
    import json
    import tempfile
    from load_pp import wine, diamonds

    NODE_KEYS_SPLIT = ["node", "feature", "threshold", "condition", "depth", "is_leaf", "parent", "child_if_true", "child_if_false", "samples", "samples_ratio"]
    NODE_KEYS_LEAF  = ["node", "depth", "is_leaf", "parent", "samples", "samples_ratio", "prediction"]

    def _check(name: str, df: pd.DataFrame, col_def: Dict[str, Any], config: Dict[str, Any]) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            model, out = main(name, df, col_def, {**config, "outdir": tmp})
            files = sorted(os.listdir(tmp))
            with open(os.path.join(tmp, files[0]), encoding="utf-8") as f:
                saved = json.load(f)  # 保存したファイルから読み直して確かめる
        assert files == [f"{name}_sv_DTree_v2.json"], files
        assert list(saved.keys()) == ["model_info", "train_result", "model_detail"], list(saved.keys())
        info, detail = saved["model_info"], saved["model_detail"]
        problem_type = info["problem_type"]
        assert info["format"] == MODEL_FORMAT and info["format_version"] == MODEL_FORMAT_VERSION
        assert info["generator"] == {"module": "tri_s21_learn_sv_dtree", "version": _module_version()}
        assert ("classes" in info) == (problem_type == "clf")
        assert list(detail.keys()) == ["n_nodes", "n_leaves", "depth", "nodes", "paths"]

        """nodes：キーの順序・省略、親子関係"""
        nodes = detail["nodes"]
        assert nodes[0]["parent"] is None and len(nodes) == detail["n_nodes"]
        for n in nodes:
            keys = [k for k in n.keys() if k not in ("prediction_rounded", "class_ratio")]
            assert keys == (NODE_KEYS_LEAF if n["is_leaf"] else NODE_KEYS_SPLIT), keys
            if not n["is_leaf"]:
                assert nodes[n["child_if_true"]]["parent"] == n["node"] == nodes[n["child_if_false"]]["parent"]
            if n["is_leaf"] and problem_type == "rgr":
                assert n["prediction_rounded"] == _round_half_up(n["prediction"], 3)

        """paths：数、キーの順序、並び順、各段が親子でつながっていること"""
        paths = detail["paths"]
        pkey  = "prediction_rounded" if problem_type == "rgr" else "prediction"
        assert len(paths) == detail["n_leaves"] == sum(n["is_leaf"] for n in nodes)
        for k, p in enumerate(paths):
            assert list(p.keys()) == ["path_no", pkey, "leaf_depth", "leaf_node", "samples", "samples_ratio", "path"], list(p.keys())
            assert p["path_no"] == k and p["leaf_depth"] == len(p["path"]) == nodes[p["leaf_node"]]["depth"]
            chain = [s["node"] for s in p["path"]] + [p["leaf_node"]]
            assert all(nodes[b]["parent"] == a for a, b in zip(chain, chain[1:]))
        leaf_pred = [nodes[p["leaf_node"]]["prediction"] for p in paths]
        if problem_type == "rgr":
            assert leaf_pred == sorted(leaf_pred)
        else:
            order = [info["classes"].index(v) for v in leaf_pred]
            assert order == sorted(order)

        """推論：保存した JSON の nodes だけで推論し、sklearn の predict と全件で比べる"""
        target = info["target"]
        df_ = df[info["feature_col_names"] + [target]].dropna().reset_index(drop=True)
        df_enc, _ = _encode_categories(df_, list(info["category_map"].keys()))
        sk_pred = model.predict(df_enc[info["feature_col_names"]].to_numpy(dtype=float))
        my_pred = [predict_from_model(saved, r) for r in df_[info["feature_col_names"]].to_dict("records")]
        n_diff  = sum(1 for a, b in zip(sk_pred, my_pred) if (a != b if problem_type == "clf" else abs(float(a) - float(b)) > 1e-9))
        tr = saved["train_result"]
        print(f"[TEST] {name}: {problem_type}  max_depth={tr['max_depth']}  "
              f"search={[(r['max_depth'], round(r['score_mean'], 3)) for r in tr['max_depth_search']]}  "
              f"nodes={detail['n_nodes']}  paths={len(paths)}  test={tr['score']['test']}  predict_mismatch={n_diff}/{len(df_)}", flush=True)
        assert n_diff == 0, f"{name}: predict_from_model と sklearn の predict が一致しません"
        return None

    # 四捨五入（Python の round() との違い）
    assert _round_half_up(0.0625, 3) == 0.063 and _round_half_up(2.5, 0) == 3.0 and _round_half_up(12.4347826, 3) == 12.435

    cfg = {"max_depth_list": [2, 3, 5, 8, None], "test_size": 0.2, "cv_folds": 5, "random_state": 0}

    # 分類（数値の特徴量のみ）
    df_w, cd_w = wine.load_data()
    _check("Wine", df_w, cd_w, cfg)

    # 回帰（カテゴリの特徴量あり）
    df_d, cd_d = diamonds.load_data()
    _check("Diamonds", df_d, cd_d, {**cfg, "max_depth_list": [4, 8, 12]})

    # 分類（カテゴリの特徴量あり）：diamonds の cut を目的変数にする
    cd_c = {k: (v[:3] + ["objective" if v[0] == "cut" else ("explanatory" if v[3] == "objective" else v[3])] + v[4:]) for k, v in cd_d.items()}
    _check("Diamonds_cut", df_d, cd_c, {**cfg, "max_depth_list": [3, 6]})

    # 値が1つなら探索しない／prediction_round の指定
    with tempfile.TemporaryDirectory() as tmp:
        _, out_s = main("Single", df_d, cd_d, {**cfg, "max_depth_list": [3], "prediction_round": 1, "outdir": tmp})
    assert out_s["train_result"]["max_depth"] == 3 and out_s["train_result"]["max_depth_search"] == []
    assert out_s["train_result"]["params"]["prediction_round"] == 1
    assert all(n["prediction_rounded"] == _round_half_up(n["prediction"], 1) for n in out_s["model_detail"]["nodes"] if n["is_leaf"])

    # 同点なら浅い方（None は一番深いものとして扱う）：Wine の 5 / 8 / None は同じスコアになる
    with tempfile.TemporaryDirectory() as tmp:
        _, out_t = main("Tie", df_w, cd_w, {**cfg, "max_depth_list": [None, 8, 5], "outdir": tmp})
    assert len({round(r["score_mean"], 12) for r in out_t["train_result"]["max_depth_search"]}) == 1, out_t["train_result"]["max_depth_search"]
    assert out_t["train_result"]["max_depth"] == 5, out_t["train_result"]["max_depth"]

    # dataset_info を model_info に入れる／同名のファイルがあれば学習せずに飛ばす
    with tempfile.TemporaryDirectory() as tmp:
        dinfo = {"dataset_title": "Info", "dataset_module": "wine.py", "dataset_comment": "テスト"}
        _, out_i = main("Info", df_w, cd_w, {**cfg, "max_depth_list": [3], "outdir": tmp, "dataset_info": dinfo})
        assert out_i["model_info"]["dataset_info"] == dinfo and list(out_i["model_info"])[3] == "dataset_info"
        mtime = os.path.getmtime(os.path.join(tmp, "Info_sv_DTree_v2.json"))
        assert main("Info", df_w, cd_w, {**cfg, "max_depth_list": [3], "outdir": tmp}) == (None, None)
        assert os.path.getmtime(os.path.join(tmp, "Info_sv_DTree_v2.json")) == mtime

    # カテゴリの対応表に無い値・欠損は推論しない
    with tempfile.TemporaryDirectory() as tmp:
        _, out_c = main("Unknown", df_d, cd_c, {**cfg, "max_depth_list": [3], "outdir": tmp})
    row = df_d.iloc[0].to_dict()
    assert predict_from_model(out_c, {**row, "color": "Z"}) is None
    assert predict_from_model(out_c, {**row, "carat": None}) is None
    print("[TEST] all OK", flush=True)
