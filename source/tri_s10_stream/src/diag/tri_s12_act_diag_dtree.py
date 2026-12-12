# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Act Trigger Module [Decision Tree Diagnosis]
# Ver: 01.b.20261212    By: IWATA,Y.'s Agent AI
# Mod: ack_ext の先頭の「.」を取り除くようにした（".done" で ..done にならない）。ack_mode（done / judge）を追加し、judge では正常・異常で ack の拡張子を変える
########################################
波形の統計量から、Stored で学習した決定木で予測し、予測値を judge で判定して、異常を見つける

主要関数:
a_dtree_diag_trigger  # セグメントの統計量を求め、決定木で予測し、judge・anomaly を判定して CSV で保存する。
_load_dtree_model     # 決定木のモデルの JSON を読み込み、検証する（起動時に1回）。
_predict              # モデルの nodes をたどって予測する（標準ライブラリのみ）。
_split_predict_cols   # column_register_map を、予測値の列とそれを元にする judge・それ以外に分ける。

位置づけ: 決定木の学習は Stored 領域（tri_s21_learn_sv_dtree）で行い、このモジュールは推論と判定だけを受け持つ。統計量の算出と judge は tri_s10_stream_wave_stat を使う。
設計意図: 予測値も column_register_map / out_coldef の1列（[-1, "predict"]）として扱い、統計量と同じ judge（slmp などと同じ書き方）で判定する。
            予測値の列とそれを元にする judge は、統計量を求めた後でないと計算できないため、この Act が受け持つ（wave_stat の _compile_judge を使うので、照合のしかたは同じ）。
            推論は木を根から葉へたどるだけなので、外部ライブラリを使わず、exe を軽く保つ。予測に至った条件（path）も出力し、判定の理由を追えるようにする。
            品番などの値でモデルを切り替え、1台のエッジで複数の品種を診断できるようにする（diag_mt と同じ）。
前提・制約: モデルは format=TriOnEdge_DecisionTree・format_version=2 の JSON。モデルの特徴量（feature_col_names）は out_coldef の統計量の列名と一致させる。
            予測値の列の dtype は、分類なら str、回帰なら float（judge の照合のしかたが dtype で決まるため）。anomaly_column を省略すると、常に正常と判定する。
"""
MODULE_NAME = "ACT_DTree_Diag"

"""standard library"""
import csv
from   datetime import datetime as dt
import json
import os
import queue
import struct
import sys
import threading
import traceback
from   typing   import Any, Dict, List, Optional, Tuple

"""external library"""
## Not Using

"""[Bootstrap] Adjust Path and Import Base Module"""
try:
    import src.tri_s00_supervise_base as base
    sys.stdout.write(f"{dt.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}  [{MODULE_NAME}]  Base Module Imported Successfully.\n")
    sys.stdout.flush()

except ModuleNotFoundError:
    try: # Check and Add Path
        cur_dir  = os.path.dirname(os.path.abspath(__file__))
        dir_name = os.path.basename(cur_dir)
        if dir_name != 'diag':
            raise FileNotFoundError(f".py MUST be in 'src/diag' dir. Current: {dir_name}")

        root_dir = os.path.abspath(os.path.join(cur_dir, "..", ".."))
        if root_dir not in sys.path:
            sys.path.append(root_dir)

        for i in range(10):
            if cur_dir in sys.path:
                sys.path.remove(cur_dir)
            else:
                break

        import src.tri_s00_supervise_base as base
        sys.stdout.write(f"{dt.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}  [{MODULE_NAME}]  Base Module Imported Successfully after Path Adjusted.\n")
        sys.stdout.flush()

    except Exception as e:
        msg = f"{dt.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}  [{MODULE_NAME}]    {e}\n{traceback.format_exc()}"
        sys.stdout.write(f"{msg}\n")
        sys.stdout.flush()

        with open(f"{MODULE_NAME}_Import_Error.log", "a", encoding="utf-8-sig") as f:
            f.write(f"{msg}\n")
        sys.exit(1)

"""local module"""
from   src.tri_s01_error_if          import ErrorIF, SIGNAL_STOP
from   src.tri_s10_stream_wave_stat  import init_stats, calc_stats, _compile_judge  # judge は統計量の judge と同じ照合のしかたにする
import src.tri_s19_util        as utl

"""system dir, file"""
system_root = base.get_system_root()
log_dir  = base.get_log_dir()
log_file = base.get_log_path()

base.output_log(MODULE_NAME, f"system_root={system_root}", log_file)
base.output_log(MODULE_NAME, f"log_file={log_file}", log_file)


SUPPORTED_FORMAT         = "TriOnEdge_DecisionTree"
SUPPORTED_FORMAT_VERSION = 2
PREDICT_DTYPE = {"clf": "str", "rgr": "float"}   # 予測値の列の dtype（judge の照合のしかたを決める）


########################################
# Filename Token Helper（tri_s12_act_diag_mt と同じ）
########################################
def _resolve_filename(
    tokens: List[str],
    counter: int,
    seg_start: Any,
    seg_end: Any,
    encode_: str,
    ext: str = ".csv",
) -> str:
    """
    filename_tokens に従ってファイル名を組み立てる。
    使える変数は "$999"（連番、999の次は001） / "$seg_start" / "$seg_end" / "$encode" のみ。
    それ以外の文字列はリテラルとして扱う。トークンは "_" で連結し、拡張子（ext）を付ける。
    """
    import re

    def _fmt_ts(v: Any) -> str:
        """タイムスタンプを YYYYMMDDHHMMSS + センチ秒2桁 の16桁文字列にする（パースできなければ使えない文字を除く）"""
        d = v
        if not isinstance(d, dt):
            for _fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S"):
                try:
                    d = dt.strptime(str(v), _fmt)
                    break
                except Exception:
                    d = None
            else:
                d = None

        if isinstance(d, dt):
            return d.strftime("%Y%m%d%H%M%S") + f"{d.microsecond // 10000:02d}"
        return re.sub(r"[^0-9A-Za-z]", "", str(v))

    parts = []
    for tok in tokens:
        if tok == "$999":
            disp = ((counter - 1) % 999) + 1  # 999の次は001（0は使わない）
            parts.append(f"{disp:03d}")
        elif tok == "$seg_start":
            parts.append(_fmt_ts(seg_start))
        elif tok == "$seg_end":
            parts.append(_fmt_ts(seg_end))
        elif tok == "$encode":
            parts.append(str(encode_))
        else:
            parts.append(str(tok))  # リテラル

    return "_".join(parts) + ext


########################################
# 列の振り分け・検証
########################################
def _split_predict_cols(crm: Dict[str, Any], oc: Dict[str, Any]) -> Tuple[str, List[str]]:
    """
    column_register_map から、予測値の列（[-1, "predict"]。1つだけ）と、予測値を元にする judge の番号を見つける
    Returns: 予測値の列の番号, 予測値を元にする judge の番号のリスト（番号の昇順）
    """
    def _kind(entry: Any) -> str:
        return str(entry[1]) if isinstance(entry, (list, tuple)) and len(entry) > 1 else ""

    pred_idx = [k for k, v in crm.items() if _kind(v) == "predict"]
    if len(pred_idx) != 1:
        raise ValueError(f"column_register_map に予測値の列 [-1, \"predict\"] を1つだけ書いてください: {sorted(pred_idx, key=int)}")
    pred_idx_ = pred_idx[0]
    if len(crm[pred_idx_]) != 2:
        raise ValueError(f"column_register_map[{pred_idx_}]: 予測値の列は [-1, \"predict\"] の形で書いてください: {crm[pred_idx_]}")
    if pred_idx_ not in oc:
        raise ValueError(f"out_coldef に予測値の列の番号 {pred_idx_} がありません")

    judge_on_pred = sorted([k for k, v in crm.items() if _kind(v) == "judge" and str(v[0]).strip() == pred_idx_], key=int)
    return pred_idx_, judge_on_pred


def _load_dtree_model(json_path: str, stats_names: List[str], pred_dtype: str) -> Dict[str, Any]:
    """
    決定木のモデルの JSON（tri_s21_learn_sv_dtree の出力）を読み込み、検証する
    形式・特徴量（out_coldef の統計量の列名にあるか）・予測値の列の dtype と問題の種類の対応・nodes の形を確かめる
    """
    data, _used_enc = base.read_json_safely(json_path)
    info   = data.get("model_info", {})
    detail = data.get("model_detail", {})
    if info.get("format") != SUPPORTED_FORMAT or info.get("format_version") != SUPPORTED_FORMAT_VERSION:
        raise ValueError(f"読めない形式のモデルです（format={info.get('format')!r}, format_version={info.get('format_version')!r}。"
                         f"format={SUPPORTED_FORMAT!r}, format_version={SUPPORTED_FORMAT_VERSION} が必要）: {json_path}")

    features = info.get("feature_col_names") or []
    missing  = [c for c in features if c not in stats_names]
    if not features or missing:
        raise ValueError(f"モデルの特徴量のうち、out_coldef の統計量の列名に無いものがあります: {missing or features}  "
                         f"（統計量の列名={stats_names}）: {json_path}")

    problem_type = info.get("problem_type")
    if PREDICT_DTYPE.get(problem_type) != pred_dtype:
        raise ValueError(f"予測値の列の dtype（{pred_dtype}）が、モデルの問題の種類（{problem_type}）と合いません。"
                         f"分類は str、回帰は float にしてください: {json_path}")

    nodes = detail.get("nodes") or []
    if not nodes or any(n.get("node") != i for i, n in enumerate(nodes)):
        raise ValueError(f"model_detail.nodes が空か、node の番号が並び順と一致しません: {json_path}")
    for n in nodes:
        if n.get("is_leaf"):
            if "prediction" not in n:
                raise ValueError(f"葉のノード {n.get('node')} に prediction がありません: {json_path}")
        else:
            if n.get("feature") not in features or not isinstance(n.get("threshold"), (int, float)) \
                    or not all(isinstance(n.get(k), int) and 0 <= n[k] < len(nodes) for k in ("child_if_true", "child_if_false")):
                raise ValueError(f"分岐のノード {n.get('node')} の feature / threshold / child が不正です: {json_path}")

    leaf_paths = {p["leaf_node"]: p for p in detail.get("paths", [])}
    return {
        "features":     features,
        "category_map": info.get("category_map") or {},
        "problem_type": problem_type,
        "nodes":        nodes,
        "leaf_paths":   leaf_paths,
        "target":       info.get("target"),
    }


########################################
# 推論（標準ライブラリのみ。tri_s21_learn_sv_dtree の predict_from_model と同じたどり方）
########################################
def _to_float32(v: float) -> float:
    """学習側（sklearn）は入力を float32 にしてから閾値と比べるため、同じ丸めをする"""
    return struct.unpack("f", struct.pack("f", float(v)))[0]


def _predict(model: Dict[str, Any], stats: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """
    統計量（列名 → 値）からモデルで予測する
    Returns: (葉のノード, None) / 予測できないときは (None, 理由)。理由は特徴量が無い・数値にできない・カテゴリの対応表に無い値
    """
    x: Dict[str, float] = {}
    for c in model["features"]:
        v = stats.get(c)
        if v is None:
            return None, f"{c} の値がありません（統計量を計算できませんでした）"
        if c in model["category_map"]:
            try:
                x[c] = float(model["category_map"][c].index(str(v)))
            except ValueError:
                return None, f"{c}={v!r} はカテゴリの対応表にありません（{model['category_map'][c]}）"
        else:
            try:
                fv = float(v)
            except (TypeError, ValueError):
                return None, f"{c}={v!r} を数値にできません"
            if fv != fv:  # NaN
                return None, f"{c} が NaN です"
            x[c] = fv

    nodes = model["nodes"]
    node  = nodes[0]
    while not node["is_leaf"]:
        node = nodes[node["child_if_true"] if _to_float32(x[node["feature"]]) <= node["threshold"] else node["child_if_false"]]
    return node, None


########################################
# Act Trigger Functions
########################################
def a_dtree_diag_trigger(
    post_queue: queue.Queue,
    col_def: Dict[int, Any],
    config: Dict[str, Any],
    stop_event: threading.Event
) -> None:
    """
    セグメントの統計量を求め、決定木で予測し、judge・anomaly を判定して CSV で保存する
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI

    [動作の要点]
        統計量（calc_stats）→ モデルの選択 → 予測（予測値の列に入れる）→ 予測値を元にする judge → anomaly_column の値で正常／異常
        判定結果 CSV（1セグメント = ヘッダ + 1行。正常 / 異常でファイル名の接頭語を変える）:
            seg_id・anomaly・val（使用モデル名・out_coldef の全列の値・prediction_rounded（回帰）・leaf_node・path_no・path・端末情報）
    """
    TRIGGER_NAME = "a_dtree_diag_trigger"

    try:
        base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Start.", log_file)
        save_dir = os.path.join(system_root, config.get("save_dir", "output"))
        os.makedirs(save_dir, exist_ok=True)
        encode_  = config.get("encode", "utf-8")
        normal_file_pfx  = config.get("normal_file_pfx",  "dtreediag_normal")
        anomaly_file_pfx = config.get("anomaly_file_pfx", "dtreediag_anomaly")
        ack_cfg  = utl.get_ack_config(config)  # ack ファイル（done / judge モード）
        base.output_log(MODULE_NAME, f"ack_cfg={ack_cfg}", log_file)
        filename_tokens = config.get("filename_tokens")  # 省略時は従来のファイル名形式
        base.output_log(MODULE_NAME, f"filename_tokens={filename_tokens}", log_file)

        """データ項目定義"""
        n_col_def = len(col_def)
        col_keys  = [col_def[k][0] for k in sorted(col_def.keys())]
        base.output_log(MODULE_NAME, f"n_col_def={n_col_def}  col_keys={col_keys}", log_file)

        """列の振り分け：予測値の列・それを元にする judge（この Act で計算）と、それ以外（init_stats で計算）"""
        crm = {str(k): v for k, v in (config.get("column_register_map") or {}).items()}
        oc  = {str(k): v for k, v in (config.get("out_coldef") or {}).items()}
        if not crm or not oc:
            raise ValueError("column_register_map / out_coldef is required")
        pred_idx, judge_idx = _split_predict_cols(crm, oc)
        act_idx = [pred_idx] + judge_idx
        stats_ctx = init_stats({**config,
                                "column_register_map": {k: v for k, v in crm.items() if k not in act_idx},
                                "out_coldef":          {k: v for k, v in oc.items()  if k not in act_idx}},
                               col_def, MODULE_NAME, TRIGGER_NAME)
        stats_names = stats_ctx.out_keys

        pred_key   = str(oc[pred_idx][0])
        pred_dtype = str(oc[pred_idx][1])
        if pred_dtype not in PREDICT_DTYPE.values():
            raise ValueError(f"out_coldef[{pred_idx}]（予測値の列）の dtype は str（分類）か float（回帰）にしてください: {pred_dtype!r}")
        """ モデル選択設定（diag_mt と同じ）
            model_select_col_idx の値（品番・設備状態等）でモデルを切り替える。統計量・judge の定義は全モデル共通。
            全モデルは起動時に一括で読込み・検証しておく。該当モデルが無いセグメントは default_model、無ければ判定をスキップする。
        """
        model_select_col_idx = config.get("model_select_col_idx")
        if model_select_col_idx is None:
            raise ValueError("model_select_col_idx is required")
        model_select_col_idx = base.resolve_act_col(model_select_col_idx, col_def, "model_select_col_idx")

        models_cfg = config.get("models")
        if not models_cfg:
            raise ValueError("models is required (at least 1 model)")

        model_val_map_cfg = config.get("model_val_map")
        if not model_val_map_cfg:
            raise ValueError("model_val_map is required (値 → モデルキー の対応)")

        value_to_model: Dict[str, str] = {}
        for model_key, val_list in model_val_map_cfg.items():
            if str(model_key) not in models_cfg:
                raise ValueError(f"model_val_map のモデルキー {model_key!r} が models にありません: {list(models_cfg.keys())}")
            for raw_val in val_list:
                v = str(raw_val)
                if v in value_to_model and value_to_model[v] != str(model_key):
                    raise ValueError(
                        f"model_val_map の値 {v!r} が複数のモデル（{value_to_model[v]!r} と {model_key!r}）"
                        f"に重複して割り当てられています")
                value_to_model[v] = str(model_key)

        default_model = config.get("default_model")
        if default_model is not None and str(default_model) not in models_cfg:
            raise ValueError(f"default_model={default_model!r} not found in models: {list(models_cfg.keys())}")

        compiled_models: Dict[str, Dict[str, Any]] = {}
        for model_key, model_cfg in models_cfg.items():
            _model_json = model_cfg.get("model_json")
            if not _model_json:
                raise ValueError(f"models[{model_key!r}].model_json is required")
            _model_json = base.get_absolute_path(_model_json)
            compiled_models[str(model_key)] = _load_dtree_model(_model_json, stats_names, pred_dtype)
            m = compiled_models[str(model_key)]
            base.output_log(MODULE_NAME,
                f"model={model_key!r}  model_json={_model_json}  problem_type={m['problem_type']}  target={m['target']}  "
                f"features={m['features']}  nodes={len(m['nodes'])}", log_file)

        base.output_log(MODULE_NAME,
            f"model_select_col_idx={model_select_col_idx}  models={list(compiled_models.keys())}  "
            f"model_val_map={model_val_map_cfg}  default_model={default_model}", log_file)

        """予測値を元にする judge・anomaly_column（モデルの検証の後に行う。dtype の不一致を先に分かりやすく止めるため）"""
        pred_judges = [(str(oc[k][0]), _compile_judge(k, crm[k], crm, oc)) for k in judge_idx]
        out_names   = [str(oc[k][0]) for k in sorted(oc.keys(), key=int)]
        base.output_log(MODULE_NAME,
            f"predict column=[{pred_idx}] {pred_key}({pred_dtype})  judge on predict={judge_idx}  stats={stats_names}", log_file)

        """anomaly_column：out_coldef の番号。dtype は int、judge の列なら to・既定値は 0 / 1"""
        anomaly_column = config.get("anomaly_column")
        anomaly_key: Optional[str] = None
        if anomaly_column is None:
            base.output_log(MODULE_NAME, "WARNING  anomaly_column が未指定です。常に正常（anomaly=0）として扱います。", log_file)
        else:
            a_idx = str(anomaly_column).strip()
            if a_idx not in oc:
                raise ValueError(f"anomaly_column={anomaly_column!r} が out_coldef にありません: {sorted(oc.keys(), key=int)}")
            if str(oc[a_idx][1]) != "int":
                raise ValueError(f"anomaly_column の列（out_coldef[{a_idx}] {oc[a_idx][0]}）の dtype は int にしてください: {oc[a_idx][1]!r}")
            a_entry = crm[a_idx]
            if isinstance(a_entry, (list, tuple)) and len(a_entry) > 1 and str(a_entry[1]) == "judge":
                jf = _compile_judge(a_idx, a_entry, crm, oc)
                bad = [to for _, _, to in jf.rules if to not in (0, 1)] + ([jf.default] if jf.default not in (None, 0, 1) else [])
                if bad:
                    raise ValueError(f"anomaly_column の judge（column_register_map[{a_idx}]）の to・既定値は 0 か 1 にしてください: {bad}")
            anomaly_key = str(oc[a_idx][0])
        base.output_log(MODULE_NAME, f"anomaly_column={anomaly_column}  anomaly_key={anomaly_key}", log_file)

        # デバイス情報を読込み
        device_key_to_add, device_info_to_add = utl.get_device_info_to_add(config)
        base.output_log(MODULE_NAME, f"device_key_to_add={device_key_to_add}  device_info_to_add={device_info_to_add}", log_file)

    except Exception as e:
        ErrorIF.report_exception(e, phase="startup", category="config", trigger_id=TRIGGER_NAME, log_file=log_file)
        stop_event.set()
        return None

    """======== LOOP START ========"""
    file_counter = 1
    while True:
        try:
            segment = post_queue.get(timeout=1.0)

        except queue.Empty:
            if stop_event.is_set() and post_queue.qsize() == 0 and getattr(post_queue, "unfinished_tasks", 0) == 0: break
            continue

        if segment is None:
            post_queue.task_done()
            break

        try:
            """空セグメントチェック"""
            if len(segment) == 0:
                base.output_log(MODULE_NAME, "WARNING  セグメントが空です。スキップします。", log_file)
                continue

            """項目の整合性（※現状、個数のみ）"""
            n_col_act = len(segment[0])
            if n_col_act != n_col_def:
                base.output_log(MODULE_NAME,
                f"Segment Columns NOT Match with Columns Define: seg_id={segment[0][0]}  Expected:{n_col_def}  Actual:{n_col_act}", log_file)
                continue

            """セグメントid（終点行（変化後）の除外は core が行う。CUT_LAST_ROW = True）"""
            seg_id = segment[0][0]

            """空レコードチェック"""
            if (isinstance(segment[0][-1], list)) and (segment[0][-1][0] is None):
                base.output_log(MODULE_NAME, f"WARNING  レコードが空です。スキップします。id={seg_id}", log_file)
                continue

            """モデル選択"""
            raw_val   = str(segment[0][model_select_col_idx])
            model_key = value_to_model.get(raw_val)
            model     = compiled_models.get(model_key) if model_key else None
            if model is None and default_model is not None:
                model_key = str(default_model)
                model     = compiled_models.get(model_key)
            if model is None:
                base.output_log(MODULE_NAME,
                    f"WARNING  該当モデルが見つかりません。判定をスキップします。"
                    f"id={seg_id}  raw_val={raw_val!r}  models={list(compiled_models.keys())}", log_file)
                continue

            """統計量 → 予測（予測値の列に入れる）→ 予測値を元にする judge"""
            result = calc_stats(stats_ctx, segment, seg_id)
            leaf, reason = _predict(model, result)
            if leaf is None:
                base.output_log(MODULE_NAME, f"WARNING  予測できないため、判定をスキップします。id={seg_id}  model={model_key!r}  {reason}", log_file)
                continue
            result[pred_key] = str(leaf["prediction"]) if pred_dtype == "str" else float(leaf["prediction"])  # 予測値の列の dtype にそろえる
            for out_key, jf in pred_judges:
                value = jf(result)
                if value is not None:
                    result[out_key] = value

            """anomaly（anomaly_column の列の値。0 / 1 以外はスキップ）"""
            if anomaly_key is None:
                anomaly = 0
            else:
                a_val = result.get(anomaly_key)
                if isinstance(a_val, bool) or a_val not in (0, 1):
                    base.output_log(MODULE_NAME,
                        f"WARNING  anomaly_column の値（{anomaly_key}={a_val!r}）が 0 / 1 ではないため、判定をスキップします。id={seg_id}", log_file)
                    continue
                anomaly = int(a_val)

            """val_dict（判定の詳細情報。CSV の val 列へ JSON 文字列として格納する）"""
            path = model["leaf_paths"].get(leaf["node"], {})
            val_dict: Dict[str, Any] = {"model": model_key}
            for name in out_names:
                val_dict[name] = result.get(name)
            if "prediction_rounded" in leaf:
                val_dict["prediction_rounded"] = leaf["prediction_rounded"]
            val_dict["leaf_node"] = leaf["node"]
            val_dict["path_no"]   = path.get("path_no")
            val_dict["path"]      = [s.get("condition") for s in path.get("path", [])]
            if device_info_to_add:
                for k, v in zip(device_key_to_add, device_info_to_add):
                    val_dict[k] = v

            """CSV ファイル保存（1セグメント=1ファイル。正常/異常でプレフィックスを分ける）"""
            file_pfx = anomaly_file_pfx if anomaly == 1 else normal_file_pfx
            if filename_tokens:
                filename = f"{file_pfx}_" + _resolve_filename(filename_tokens, file_counter, result.get("seg_ts_start"), result.get("seg_ts_end"), encode_, ext=".csv")
            else:
                filename = f"{file_pfx}{file_counter:03}_{seg_id}_{encode_}.csv"
            filepath = os.path.join(save_dir, filename)
            base.output_log(MODULE_NAME, f"{filename} 保存開始: seg_id={seg_id}")

            with open(filepath, "w", newline="", encoding=encode_) as f:
                writer = csv.writer(f)
                writer.writerow(["seg_id", "anomaly", "val"])
                writer.writerow([seg_id, anomaly, json.dumps(val_dict, ensure_ascii=False, default=str)])

            """make Ack file"""
            utl.make_ack_file(filepath, ack_cfg, anomaly)

            base.output_log(MODULE_NAME,
                f"{filename} 保存完了: id={seg_id}  model={model_key!r}  {pred_key}={result[pred_key]!r}  anomaly={anomaly}  "
                f"leaf_node={leaf['node']}  path_no={path.get('path_no')}", log_file)

            file_counter += 1

        except Exception as e:
            _sig = ErrorIF.report_exception(e, phase="loop", category="io", trigger_id=TRIGGER_NAME, log_file=log_file)
            if _sig == SIGNAL_STOP:
                stop_event.set()
                break  # finally経由でtask_done()後にループ離脱
            continue # ループ継続

        finally:
            post_queue.task_done()
    """======== LOOP END ========"""
    base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Stop.", log_file)
    return None

a_dtree_diag_trigger.QMODE = "imq"
a_dtree_diag_trigger.CUT_LAST_ROW = True  # 終点行（変化後）を core が除外して渡す


########################################
# Entry Point (for Debug)
########################################
if __name__ == "__main__":
    base.output_log(MODULE_NAME, "Run Standalone.")
    base.output_log(MODULE_NAME, f"test save Log  {log_file}", log_file)
