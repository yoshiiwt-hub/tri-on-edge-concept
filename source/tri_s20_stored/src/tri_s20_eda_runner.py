# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# EDA Runner
# Ver: 01.i.20261212    By: IWATA,Y.'s Agent AI
# Mod: 設定ファイルの読み込みを utl.load_setting にし、書式の誤り（行・列）・足りないキーが分かるメッセージで止めるようにした
########################################
蓄積したデータを読み込み、探索的データ分析（EDA）の統計表とグラフをまとめて作る入口

主要関数:
_is_wave   # 読み込みモジュールに load_wave_data があるか（波形として読めるデータか）を返す。
load       # load_pp のデータロードモジュールを呼び、データと列定義を得る。
explore    # 統計量を求めて Excel に出力する（tri_s21_eda_profiler）。
visualise  # グラフを作る（tri_s21_eda_viz_interact / tri_s21_eda_viz_static）。

位置づけ: Stored 領域の分析の入口。データの読込み・統計・可視化のモジュールを、設定（tri_s20_setting.json）に従って動的に呼び出す。学習の入口は tri_s20_learn_us_runner。
設計意図: 読込み・統計・可視化を差し替えられる部品に分け、データセットが変わってもデータロードモジュールを1つ追加するだけで同じ分析を回せるようにする。
前提・制約: 設定は同じフォルダの tri_s20_setting.json から読む（設定項目の説明は同ファイルのコメントを参照）。単体で実行する（__main__）。
            波形として読めるかは、読み込みモジュールに load_wave_data があるかで判定する（データの性質）。波形の重ね合わせを描くかは、設定の graph_to_viz の overlap で決める（使う人の意図）。
            overlap は load_wave_data で、ほかのグラフ（dist / line / scat）は load_data で読み、両方を指定すれば両方を順に行う。
"""
MODULE_NAME = "Eda_Runner"

"""standard library"""
import importlib
import os
from   pathlib  import Path
import sys
import traceback
from   typing   import Tuple

"""external library"""
# (Not Using)

"""local module"""
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    sys_dir = Path(sys._MEIPASS)
else:
    sys_dir = Path(__file__).resolve().parent
if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
import tri_s29_util as utl


########################################
# Helpers
########################################
def _load_setting(json_path: str) -> dict:
    """設定ファイルを読み、必須のキーを確かめる。おかしければ理由（書式の誤りの行・列、足りないキー）を出して止める"""
    label = os.path.basename(json_path)
    try:
        setting = utl.load_setting(json_path, label)
        utl.require_keys(setting, ["TITLE", "OUTDIR", "eda"], label)
        utl.require_keys(setting["eda"], ["INTERACT_MODE"], f"{label} の eda")
    except (FileNotFoundError, ValueError) as e:
        print(f"[ERROR] {e}", flush=True)
        sys.exit(1)
    return setting

def _resolve_outdir(outdir_val: str, json_path: str) -> str:
    if os.path.isabs(outdir_val):
        return outdir_val
    return os.path.normpath(os.path.join(os.path.dirname(json_path), outdir_val))


########################################
# 0. Data Property
########################################
def _is_wave(MODULE) -> bool:
    """読み込みモジュールに load_wave_data があるか（波形として読めるデータか）を返す"""
    try:
        _module = importlib.import_module(f"{MODULE[0]}.{MODULE[1]}")
    except Exception as e:
        utl.log(f"ERROR  {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        raise
    return hasattr(_module, "load_wave_data")


########################################
# 1. Load and Pre-Processing
########################################
def load(TITLE, MODULE, OUTPUT) -> Tuple:
    utl.log("Data Load Start.", MODULE_NAME)
    try:
        _module = importlib.import_module(f"{MODULE[0]}.{MODULE[1]}")
        if not hasattr(_module, MODULE[2]):
            raise AttributeError(f"{MODULE[0]}.{MODULE[1]} に {MODULE[2]} がありません")
        _func = getattr(_module, MODULE[2])
        
        df, col_def = _func()
        
        save_col_path = f"{OUTPUT}/{TITLE}_ColDef.json"
        utl.save_json(col_def, save_col_path)
        
    except Exception as e:
        utl.log(f"ERROR  {e}")
        print(traceback.format_exc(), flush=True)
        raise
    
    utl.log("Data Load End.", MODULE_NAME)
    return df, col_def


########################################
# 2. Explore Data
########################################
def explore(TITLE, MODULE, OUTPUT, df, col_def) -> None:
    utl.log("Explore Start.", MODULE_NAME)
    try:
        _module = importlib.import_module(f"{MODULE[0]}.{MODULE[1]}")
        if not hasattr(_module, MODULE[2]):
            raise AttributeError(f"{MODULE[0]}.{MODULE[1]} に {MODULE[2]} がありません")
        _func = getattr(_module, MODULE[2])
        _func(OUTPUT, TITLE, df, col_def)
        
    except Exception as e:
        utl.log(f"ERROR  {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        raise

    utl.log("Explore End.", MODULE_NAME)


########################################
# 3. Visualise
########################################
def visualise(TITLE, MODULE, df, col_def, CONFIG) -> None:
    utl.log("Visualise Start.", MODULE_NAME)
    try:
        _module = importlib.import_module(f"{MODULE[0]}.{MODULE[1]}")
        if not hasattr(_module, MODULE[2]):
            raise AttributeError(f"{MODULE[0]}.{MODULE[1]} に {MODULE[2]} がありません")
        
        _func = getattr(_module, MODULE[2])
        _func(TITLE, df, col_def, CONFIG)

    except Exception as e:
        utl.log(f"ERROR  {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        raise

    utl.log("Visualise End.", MODULE_NAME)


########################################
# Entry Point
########################################
if __name__ == "__main__":

    ################################
    # Load Config                  #
    ################################
    JSON_PATH    = os.path.join(os.path.dirname(__file__), "tri_s20_setting.json")
    setting      = _load_setting(JSON_PATH)
    TITLE        = setting["TITLE"]
    OUTDIR       = _resolve_outdir(setting["OUTDIR"], JSON_PATH)
    LOAD_MODULE  = TITLE.lower()
    GRAPH_TO_VIZ = setting["eda"].get("graph_to_viz", ["dist"])
    CONFIG       = {
        "OUTDIR"        : OUTDIR,
        "INTERACT_MODE" : setting["eda"]["INTERACT_MODE"],
        "graph_to_viz"  : GRAPH_TO_VIZ,
    }
    os.makedirs(OUTDIR, exist_ok=True)

    # 波形として読めるか（データの性質）は、読み込みモジュールに load_wave_data があるかで判定する
    is_wave = _is_wave(["load_pp", LOAD_MODULE])
    # 波形として見たいか（使う人の意図）は、graph_to_viz の overlap で指定する。ほかのグラフは表（load_data）で描く
    graph_wave  = [g for g in GRAPH_TO_VIZ if (g == "overlap")]
    graph_table = [g for g in GRAPH_TO_VIZ if (g != "overlap")]
    done        = False

    ################################
    # Wave Data                    #
    ################################
    if graph_wave:
        if is_wave:
            # Load Data
            df, col_def = load(TITLE, ["load_pp", LOAD_MODULE, "load_wave_data"], CONFIG["OUTDIR"])

            # Interactive Plot
            visualise(TITLE, ["eda", "tri_s21_eda_viz_interact", "main"] , df, col_def, {**CONFIG, "graph_to_viz": graph_wave})
            done = True
        else:
            utl.log(f"WARNING  load_pp.{LOAD_MODULE} に load_wave_data が無いため（波形として読めないデータ）、overlap を飛ばします", MODULE_NAME)

    ################################
    # Stat (Table) Data            #
    ################################
    if graph_table:
        # Load Data
        df, col_def = load(TITLE, ["load_pp", LOAD_MODULE, "load_data"], CONFIG["OUTDIR"])

        # Explore Data
        explore(TITLE, ["eda", "tri_s21_eda_profiler", "main"], CONFIG["OUTDIR"], df, col_def)

        # Stable Plot
        ##visualise(TITLE, ["eda", "tri_s21_eda_viz_static", "main"], df, col_def, CONFIG)

        # Interactive Plot
        visualise(TITLE, ["eda", "tri_s21_eda_viz_interact", "main"] , df, col_def, {**CONFIG, "graph_to_viz": graph_table})
        done = True

    if not done:
        utl.log(f"ERROR  実行するグラフがありません（graph_to_viz={GRAPH_TO_VIZ}、load_wave_data の有無={is_wave}）。"
                 "graph_to_viz に dist / line / scat / overlap を指定してください（overlap は load_wave_data があるデータだけ）", MODULE_NAME)
        sys.exit(1)
    