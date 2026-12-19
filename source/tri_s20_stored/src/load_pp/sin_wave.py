# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Data Load Module [Guard Band Learning Data]
# Ver: 01.k.20261215    By: IWATA,Y.'s Agent AI
# Mod: キャッシュの名前を cache/[cache_title]_data_raw.pickle（normal だけは _data_raw_normal）にした（cache_title は runner が dataset_title を渡す。省略時は sin_wave）
# Ver: 01.j.20261214    By: IWATA,Y.'s Agent AI
# Mod: インデックスを、波形は Timestamp、統計量は seg_id にした（列も残す。対話的なグラフの hover=simple でホバーに出す値）
# Ver: 01.i.20261212    By: IWATA,Y.'s Agent AI
# Mod: seg_id / seg_ts_start / seg_ts_end / seg_rows を既定の統計量定義の列にした（tri_s29_calc_stats が固定ヘッダを付けなくなったため。出力は変わらない）
########################################
Stream が保存したセグメントの CSV を読み、分析・学習に使えるデータと列定義にする（Sin_wave のデータセット）

主要関数:
load_wave_data  # 波形のデータ（1セグメント = 複数行）と列定義を返す。
load_data       # 波形から統計量を求め、統計量のテーブル（1セグメント = 1行）と列定義を返す。
load_wave_data_normal / load_data_normal  # 上と同じ。ただし normal のファイル（sin_wave_[normal]_*）だけを読む（MT 法・ガードバンドの学習用）。
_00_load_raw    # セグメントの CSV 群を読む（結果を pickle にキャッシュする）。

位置づけ: データロードモジュールの1つ。設定の dataset_module（sin_wave.py）で選ばれ、tri_s20_eda_runner / tri_s20_learn_us_runner に呼ばれる。統計量は tri_s29_calc_stats で求める。
設計意図: 読込み（重い）はキャッシュし、前処理は毎回実行する。前処理を直したときに、古いキャッシュのせいで反映されない事故を防ぐ。
インデックス: 波形（load_wave_data*）は Timestamp、統計量（load_data*）は seg_id（column_register_map に seg_id が無いときは行の番号）（対話的なグラフで hover=simple のとき、ホバーに出す値。名前は付けない）。
前提・制約: キャッシュは cache/[cache_title]_data_raw.pickle（normal だけのときは cache/[cache_title]_data_raw_normal.pickle）。強制的に読み直す場合は、これを削除・退避するか、cache_title（設定の dataset_title）を変える。戻り値の col_def は {"0": [name, dtype, num/cat, exp/obj, comment], ...}。
"""
MODULE_NAME = "SinWave"

"""standard library"""
from   pathlib  import Path
import sys
from   typing   import Any, Dict, List, Optional, Tuple

"""external library"""
import pandas as pd
pd.options.display.max_rows = None
pd.options.display.max_columns = None
pd.options.display.show_dimensions = True
pd.options.display.precision = 2
pd.options.display.float_format = '{:.2f}'.format

"""local module"""
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    sys_dir = Path(sys._MEIPASS)
else:
    sys_dir = Path(__file__).resolve().parent.parent
if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
import tri_s29_util as utl


########################################
# キャッシュ先パス
########################################
_CACHE_DIR     = Path(__file__).resolve().parent / "cache"
_CACHE_TITLE   = "sin_wave"  # cache_title を省略したときのキャッシュの名前の先頭


def _cache_path(cache_title: str, normal: bool = False) -> Path:
    """キャッシュの場所: cache/[cache_title]_data_raw(_normal).pickle"""
    return _CACHE_DIR / (utl.out_name(cache_title, "data", "raw", "normal" if normal else None) + ".pickle")

# 読むファイル名の先頭（utl.list_files は先頭一致で探す）
_PFX_ALL    = "sin_wave_"
_PFX_NORMAL = "sin_wave_[normal]"


########################################
# 1. Load Raw Data (Wave Data)
########################################
def _00_load_raw(pfx: str = _PFX_ALL, cache_path: Optional[Path] = None) -> Tuple[pd.DataFrame, List[str]]:
    """
    Load Raw Data
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（cache_path の既定を _cache_path(_CACHE_TITLE) にした）
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI（読むファイル名の先頭 pfx と、キャッシュ先 cache_path を引数にした。
         normal だけを読むときは、全件とは別のキャッシュにする）
    Mod: 2026.08.15    By: IWATA,Y.（utl.load_or_create_pickle() でキャッシュ対応。
         CSVセグメント群の読込み（utl.read_segment_csv_dir）はファイル数が多いと重いため、
         結果をキャッシュに保存し、2回目以降はそちらから読む。
         強制的に読み直したい場合は、キャッシュを削除するか退避すること）
    """
    if cache_path is None:
        cache_path = _cache_path(_CACHE_TITLE)

    def _read_raw() -> Tuple[pd.DataFrame, List[str]]:
        return utl.read_segment_csv_dir(
            data_dir=Path(__file__).resolve().parent / "data" / "sin" ,
            pfx_sfx=([pfx], [".csv"]),
            search_subdir=False,
            encodings=("utf-8-sig", "cp932", "euc-jp"),
            data_start_row=5,
            header_row_idx=0,
        )

    df_raw, header_row = utl.load_or_create_pickle(str(cache_path), _read_raw)
    return df_raw, header_row


########################################
# 2. Pre-Processing (Wave Data)
########################################
def _10_preprocess(df_raw: pd.DataFrame, header_row: List[str]) -> "tuple[pd.DataFrame, dict]":
    """Pre-Processing"""

    df = df_raw.drop("seg_index", axis=1)
    # インデックスは Timestamp（列も残す。名前は付けない：seg_id などの列名と紛れないように）
    df.index = df["Timestamp"].to_numpy()
    print(f"df.shape={df.shape}", flush=True)##
    print(f"df.head=\n{df.head()}", flush=True)##
    
    col_def = {
        "0": ["seg_id"    , "str" , "key", "key", "Segment ID"] ,
        "1": ["seg_ind"   , "int" , "key", "key", "Segment Row Index"] ,
        "2": ["seg_ts"    , "time", "key", "key", "Timestamp When Data Collected"] ,
        "3": ["seg_status", "int" , "key", "key", "Segment Process Status"] ,
        
        "4": ["Timestamp", "time" , "key"        , "key"        , "データ発生時の時刻"] ,
        "5": ["LOT"      , "str"  , "key"        , "key"        , "製造id"] ,
        "6": ["Sin"      , "float", "numeric"    , "explanatory", "軸１トルク電流値（単位：Ｎ・ｍ／Ａ)）"] ,
        "7": ["Cos"      , "float", "numeric"    , "explanatory", "押出速度（単位：ｍｍ／ｓｅｃ）"] ,
        "8": ["Tan"      , "float", "numeric"    , "explanatory", "機内温度（単位：℃）"] ,
        "9": ["CL"       , "int"  , "categorical", "objective"  , "正常／異常"] ,
        
        "10": ["dev_name"   , "str" , "key", "key", "dev_name"] ,
        "11": ["dev_ip"     , "str" , "key", "key", "dev_ip"] ,
        "12": ["kotei_name" , "str" , "key", "key", "kotei_name"] ,
    }
    
    print("col_def=", flush=True)##
    for k, v in col_def.items():
        print(f"{k} : {v}", flush=True)##
    
    return df, col_def


########################################
# 3. Data Accessor (Wave Data)
########################################
def load_wave_data(cache_title: str = _CACHE_TITLE) -> "tuple[pd.DataFrame, dict]":
    """Data Accessor for External Module（全ファイル：normal / warn / error。cache_title: キャッシュの名前の先頭。runner は dataset_title を渡す）"""

    df_raw, header_row = _00_load_raw(_PFX_ALL, _cache_path(cache_title))
    df, col_def = _10_preprocess(df_raw, header_row)

    return df, col_def


def load_wave_data_normal(cache_title: str = _CACHE_TITLE) -> "tuple[pd.DataFrame, dict]":
    """
    Data Accessor for External Module（normal のファイルだけ）
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI（新規。ガードバンドの学習など、正常なデータだけで学習するときに使う）
    """

    df_raw, header_row = _00_load_raw(_PFX_NORMAL, _cache_path(cache_title, normal=True))
    df, col_def = _10_preprocess(df_raw, header_row)

    return df, col_def


########################################
# 4. Segment Stats（波形統計量）
########################################
def _default_stat_register_map() -> "tuple[dict, dict]":
    """
    load_stat_data() のデフォルトの統計量定義（column_register_map / out_coldef）。
    Sin/Cos/Tan（col_defの列インデックス6/7/8）それぞれについて mean/std/min/max/med を、
    CL（目的変数）を max（セグメントの中に1行でも CL=1 があれば 1）、LOT（セグメント内では一定値の想定）を
    mode（最頻値、実質「その1値」）で1セグメント1値ずつ計算する。
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI（CL を mode から max に変更。異常のセグメントでも CL=1 の行は一部だけのため、
         mode では異常が 0 になっていた）
    Mod: 2026.12.12    By: IWATA,Y.'s Agent AI（先頭に seg_id / seg_ts_start / seg_ts_end / seg_rows を key の列として追加。
         tri_s29_calc_stats の build_stats が固定ヘッダを付けなくなったため）

    column_register_map の "index": [src_col_idx, "stat_name"] における src_col_idx は、
    load_wave_data() が返す col_def の列インデックス（0始点）と一致させている
    （0:seg_id 1:seg_ind 2:seg_ts 3:seg_status 4:Timestamp 5:LOT 6:Sin 7:Cos 8:Tan 9:CL ...）。
    """
    stat_targets = [("Sin", 6), ("Cos", 7), ("Tan", 8)]
    stat_kinds   = ["mean", "std", "min", "max", "med"]

    column_register_map: Dict[str, Any] = {}
    out_coldef:           Dict[str, Any] = {}

    # セグメントを表す key の列（0:seg_id 2:seg_ts）
    key_cols = [
        ([0,  "first"],   ["seg_id",       "str",  "key", "key", "Segment ID"]),
        ([2,  "first"],   ["seg_ts_start", "time", "key", "key", "セグメント開始時刻"]),
        ([2,  "last"],    ["seg_ts_end",   "time", "key", "key", "セグメント終了時刻"]),
        ([-1, "seg_len"], ["seg_rows",     "int",  "key", "key", "セグメント行数"]),
    ]
    idx = 0
    for crm_entry, oc_entry in key_cols:
        column_register_map[str(idx)] = crm_entry
        out_coldef[str(idx)] = oc_entry
        idx += 1

    for col_name, src_idx in stat_targets:
        for kind in stat_kinds:
            column_register_map[str(idx)] = [src_idx, kind]
            out_coldef[str(idx)] = [
                f"{col_name}_{kind}", "float", "numeric",  "explanatory",
                f"{col_name}の{kind}（セグメント内）"
            ]
            idx += 1

    # 目的変数(CL)は max（1行でも異常があれば異常）、LOT（セグメント内では一定値の想定）は mode（最頻値）で代表値を取る
    column_register_map[str(idx)] = [9, "max"]
    out_coldef[str(idx)] = ["CL", "int", "categorical", "objective", "正常／異常"]
    idx += 1

    column_register_map[str(idx)] = [5, "mode"]
    out_coldef[str(idx)] = ["LOT", "str", "key", "key", "製造id"]

    return column_register_map, out_coldef


########################################
# 5. Data Accessor (Stat Data)
########################################
def load_data(
    column_register_map: "Optional[Dict[str, Any]]" = None,
    out_coldef:           "Optional[Dict[str, Any]]" = None,
    cache_title:          str = _CACHE_TITLE,
) -> "tuple[pd.DataFrame, dict]":
    """Data Accessor for External Module（波形統計量版。全ファイル：normal / warn / error）"""
    return _load_stat(load_wave_data, column_register_map, out_coldef, cache_title)


def load_data_normal(
    column_register_map: "Optional[Dict[str, Any]]" = None,
    out_coldef:           "Optional[Dict[str, Any]]" = None,
    cache_title:          str = _CACHE_TITLE,
) -> "tuple[pd.DataFrame, dict]":
    """
    Data Accessor for External Module（波形統計量版。normal のファイルだけ）
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI（新規。MT 法の単位空間など、正常なデータだけで学習するときに使う）
    """
    return _load_stat(load_wave_data_normal, column_register_map, out_coldef, cache_title)


def _load_stat(
    load_wave_fn,
    column_register_map: "Optional[Dict[str, Any]]" = None,
    out_coldef:           "Optional[Dict[str, Any]]" = None,
    cache_title:          str = _CACHE_TITLE,
) -> "tuple[pd.DataFrame, dict]":
    """
    波形（load_wave_fn() の戻り値）を、セグメントごとの統計量にする
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.12.11    By: IWATA,Y.'s Agent AI（load_data の中身を移し、波形の読み込み関数を引数にした）

    load_wave_data() が返す波形データ（1セグメント=複数行）を、seg_id ごとにグループ化し、
    tri_s29_calc_stats.py の compile_register_map() / build_stats() を使って
    1セグメント=1行の統計量（Sin/Cos/Tan の mean/std/min/max/med 等）に変換する。

    column_register_map / out_coldef を省略した場合は _default_stat_register_map() の
    既定値（Sin/Cos/Tan の mean/std/min/max/med + CL/LOT）を使う。呼び出し側で独自の
    統計量定義を渡したい場合は、tri_s29_calc_stats.compile_register_map() の
    docstring（column_register_map / output_column のフォーマット）を参照して指定すること。

    Returns:
        df      : pandas.DataFrame（1行=1セグメントの統計量。column_register_map で指定した列。
                  既定の定義では seg_id/seg_ts_start/seg_ts_end/seg_rows と Sin/Cos/Tan の統計量・CL・LOT。
                  独自の定義を渡すときは、seg_id 等の列も自分で書く（書かなければ出力されない））
        col_def : {"0": [name, dtype, role, var_type, comment], ...}
    """
    from tri_s29_calc_stats import compile_register_map, build_stats

    utl.log("Load Stat Data Start.", MODULE_NAME)

    df, col_def = load_wave_fn(cache_title=cache_title)
    
    #### 統計量定義 ####
    '''column_register_map = {
          "0": [-1, "seg_len"]
        , "1": [6,  "mean"]
        , "2": [6,  "mean", [0.25, 0.75]]
        , "3": [6,  "med"]
        , "4": [6,  "min"]
        , "5": [6,  "max"]
        , "6": [6,  "range"]
        , "7": [6,  "std"]
        , "8": [6,  "count"]
        , "9": [6,  "n_null"]
        , "10": [6, "pertl", 25]
        , "11": [6, "pertl", 75]
        , "12": [6, "iqr"]
        , "13": [6, "sig_u", 3]
        , "14": [6, "sig_l", 3]
        , "15": [5, "mode"]
        , "16": [5, "nth",  1]
        , "17": [5, "nth", -1]
        , "18": [5, "nth", [0.25, 0.75], 10]
    }
    
    out_coldef = {
          "0":  ["Seg_Len",              "int",   "numeric",     "explanatory", "区間長"]
        , "1":  ["Sin_mean",             "float", "numeric",     "explanatory", "平均＿全区間"]
        , "2":  ["Sin_mean_025_075",     "float", "numeric",     "explanatory", "平均＿25～75％区間"]
        , "3":  ["Sin_med",              "float", "numeric",     "explanatory", "中央値＿全区間"]
        , "4":  ["Sin_min",              "float", "numeric",     "explanatory", "最小値＿全区間"]
        , "5":  ["Sin_max",              "float", "numeric",     "explanatory", "最大値＿全区間"]
        , "6":  ["Sin_range",            "float", "numeric",     "explanatory", "範囲＿全区間"]
        , "7":  ["Sin_std",              "float", "numeric",     "explanatory", "標準偏差＿全区間"]
        , "8":  ["Sin_count",            "int",   "numeric",     "explanatory", "個数＿全区間"]
        , "9":  ["Sin_n_null",           "int",   "numeric",     "explanatory", "Null数＿全区間"]
        , "10": ["Sin_pertl_25",         "float", "numeric",     "explanatory", "第１四分位＿全区間"]
        , "11": ["Sin_pertl_75",         "float", "numeric",     "explanatory", "第３四分位＿全区間"]
        , "12": ["Sin_iqr",              "float", "numeric",     "explanatory", "IQR＿全区間"]
        , "13": ["Sin_sig_u",            "float", "numeric",     "explanatory", "上方３σ＿全区間"]
        , "14": ["Sin_sig_l",            "float", "numeric",     "explanatory", "下方３σ＿全区間"]
        , "15": ["LOT_mode",             "str",   "categorical", "explanatory",    "最頻値＿全区間"]
        , "16": ["LOT_first",            "str",   "categorical", "explanatory",    "最初行＿全区間"]
        , "17": ["LOT_last",             "str",   "categorical", "explanatory",    "最終行＿全区間"]
        , "18": ["LOT_nth_025_075_10",   "str",   "categorical", "explanatory",    "１０行目＿25～75％区間"]
    }'''
    
    if column_register_map is None or out_coldef is None:
        column_register_map, out_coldef = _default_stat_register_map()
    ################

    col_keys = [col_def[str(i)][0] for i in range(len(col_def))]
    compiled_map = compile_register_map(column_register_map, out_coldef, col_keys)
    utl.log(f"compiled_map entries={len(compiled_map)}", MODULE_NAME)

    rows: List[Dict[str, Any]] = []
    for seg_id, seg_df in df.groupby("seg_id", sort=False):
        # column_register_map の列番号は col_keys（col_defの並び順）の位置（0:seg_id 2:seg_ts ...）
        seg = seg_df[col_keys].values.tolist()
        stats_dict = build_stats(seg, compiled_map)
        rows.append(stats_dict)

    df_stat = pd.DataFrame(rows)

    # out_coldef の dtype が int の列を整数にする（build_stats の max などは float を返すため。
    # 例: CL が 1.0 / 0.0 になると、決定木のクラスが "1.0" / "0.0" になってしまう）。欠損がある列はそのまま
    for v in out_coldef.values():
        if v[1] == "int" and v[0] in df_stat.columns and df_stat[v[0]].notna().all():
            df_stat[v[0]] = df_stat[v[0]].astype(int)
    # インデックスは seg_id（列も残す。名前は付けない）。seg_id の列が無いときは行の番号のまま
    if "seg_id" in df_stat.columns: df_stat.index = df_stat["seg_id"].to_numpy()
    print(f"df_stat.shape={df_stat.shape}", flush=True)##
    print(f"df_stat.head=\n{df_stat.head()}", flush=True)##

    # ---- 出力col_def組み立て：out_coldef を番号順に 0 から振り直す ----
    stat_col_def: Dict[str, List[Any]] = {}
    for i, k in enumerate(sorted(out_coldef.keys(), key=int)):
        stat_col_def[str(i)] = list(out_coldef[k])

    print("col_def=", flush=True)##
    for k, v in stat_col_def.items():
        print(f"{k} : {v}", flush=True)##

    utl.log(f"Load Stat Data End.  df_stat.shape={df_stat.shape}", MODULE_NAME)
    return df_stat, stat_col_def


########################################
# Entry Point
########################################
if __name__ == "__main__":
    ##load_wave_data()
    df, col = load_data()
    
    print("________________________________")##
    for c in list(df.columns):
        print(c,'\n')##
        print(df[[c]].head(5),'\n')##
        print(df[[c]].describe(),'\n')##
        print("________________________________")##
