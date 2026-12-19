# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# EDA Runner
# Ver: 01.m.20261215    By: IWATA,Y.'s Agent AI
# Mod: static_plot をやめ、設定（eda）の static_graphs（静的なグラフの種類。省略・空なら作らない）で、静的なグラフを作るかと種類を決めるようにした。
#      static_graphs は起動時に検証し、static_plot が残っていれば書き換えを案内して止める
# Ver: 01.l.20261215    By: IWATA,Y.'s Agent AI
# Mod: TITLE をやめ、dataset_title（出力の名前の先頭）/ dataset_module（load_pp のモジュール。.py まで）/ dataset_comment を読むようにした。
#      列定義は [dataset_title]_data_ColDef.json に dataset_info を付けて保存し、キャッシュの名前にも dataset_title を使う。同名のファイルがあれば飛ばす
# Ver: 01.k.20261214    By: IWATA,Y.'s Agent AI
# Mod: 設定（eda）の static_plot（true / false）で、静的なグラフ（tri_s21_eda_viz_static）を作るかを切り替えるようにした。
#      graph_to_viz が空なら、統計量の Excel だけを作る。graph_to_viz・static_plot の値を起動時に検証する
# Ver: 01.j.20261214    By: IWATA,Y.'s Agent AI
# Mod: 対話的なグラフのモジュール名を tri_s21_eda_viz_ui_report に変更。設定（eda）の hover / dist_points / slider_transition_ms を渡す
# Ver: 01.i.20261212    By: IWATA,Y.'s Agent AI
# Mod: 設定ファイルの読み込みを utl.load_setting にし、書式の誤り（行・列）・足りないキーが分かるメッセージで止めるようにした
########################################
蓄積したデータを読み込み、探索的データ分析（EDA）の統計表とグラフをまとめて作る入口

主要関数:
_is_wave   # 読み込みモジュールに load_wave_data があるか（波形として読めるデータか）を返す。
load       # load_pp のデータロードモジュールを呼び、データと列定義を得る。
explore    # 統計量を求めて Excel に出力する（tri_s21_eda_profiler）。
visualise  # グラフを作る（tri_s21_eda_viz_ui_report / tri_s21_eda_viz_static）。

位置づけ: Stored 領域の分析の入口。データの読込み・統計・可視化のモジュールを、設定（tri_s20_setting.json）に従って動的に呼び出す。学習の入口は tri_s20_learn_us_runner。
設計意図: 読込み・統計・可視化を差し替えられる部品に分け、データセットが変わってもデータロードモジュールを1つ追加するだけで同じ分析を回せるようにする。
前提・制約: 設定は同じフォルダの tri_s20_setting.json から読む（設定項目の説明は同ファイルのコメントを参照）。単体で実行する（__main__）。
            波形として読めるかは、読み込みモジュールに load_wave_data があるかで判定する（データの性質）。波形の重ね合わせを描くかは、設定の graph_to_viz の overlap で決める（使う人の意図）。
            overlap は load_wave_data で、ほかのグラフ（dist / line / scat）は load_data で読み、両方を指定すれば両方を順に行う。
            静的なグラフ（png と Excel のレポート）は、設定の static_graphs に種類を書いたときに load_data で作る。
            graph_to_viz が空（[]）なら、load_data で読んで統計量の Excel だけを作る（static_graphs があれば静的なグラフも）。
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
        dataset_info = utl.read_dataset_info(setting, label)
        utl.require_keys(setting, ["OUTDIR", "eda"], label)
        utl.require_keys(setting["eda"], ["INTERACT_MODE"], f"{label} の eda")
    except (FileNotFoundError, ValueError) as e:
        print(f"[ERROR] {e}", flush=True)
        sys.exit(1)
    return setting, dataset_info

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
def load(DATASET_INFO, MODULE, OUTPUT) -> Tuple:
    utl.log("Data Load Start.", MODULE_NAME)
    try:
        _module = importlib.import_module(f"{MODULE[0]}.{MODULE[1]}")
        if not hasattr(_module, MODULE[2]):
            raise AttributeError(f"{MODULE[0]}.{MODULE[1]} に {MODULE[2]} がありません")
        _func = getattr(_module, MODULE[2])
        
        # キャッシュの名前にも dataset_title を使う（dataset_title を変えれば、前のキャッシュを残したまま読み直せる）
        df, col_def = _func(cache_title=DATASET_INFO["dataset_title"])

        # 列定義を、dataset_info を付けて [dataset_title]_data_ColDef.json（波形のデータは _data_ColDef_wave.json）に保存する（あれば飛ばす）
        utl.save_col_def(col_def, DATASET_INFO, OUTPUT, MODULE_NAME, "wave" if "wave" in MODULE[2] else None)
        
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
    setting, DATASET_INFO = _load_setting(JSON_PATH)
    TITLE        = DATASET_INFO["dataset_title"]                 # 出力の名前の先頭
    OUTDIR       = _resolve_outdir(setting["OUTDIR"], JSON_PATH)
    LOAD_MODULE  = DATASET_INFO["dataset_module"][:-len(".py")]  # load_pp のモジュール（.py を除いた名前）
    GRAPH_TO_VIZ = setting["eda"].get("graph_to_viz", ["dist"])
    # 値の検証（打ち間違いを、何も言わずに無視しないように、起動時に止める）
    GRAPHS_OK    = ("dist", "line", "scat", "overlap")
    if not isinstance(GRAPH_TO_VIZ, list) or any(g not in GRAPHS_OK for g in GRAPH_TO_VIZ):
        utl.log(f"ERROR  eda.graph_to_viz は {list(GRAPHS_OK)} から選んだリストにしてください（空 [] も可）。Got: {GRAPH_TO_VIZ!r}", MODULE_NAME)
        sys.exit(1)
    if "static_plot" in setting["eda"]:
        utl.log("ERROR  eda.static_plot は使わなくなりました。static_plot を消し、作る静的なグラフの種類を static_graphs に書いてください"
                 "（例: [\"line\", \"box\", \"hist\", \"heat_cat\", \"scat_tar\", \"scat_fea\", \"corr\", \"pca\"]。作らないなら [] か省略）", MODULE_NAME)
        sys.exit(1)
    STATIC_GRAPHS = setting["eda"].get("static_graphs")   # 静的なグラフの種類（省略・空なら作らない）
    if STATIC_GRAPHS is not None:
        try:
            from eda.tri_s21_eda_viz_static import check_static_graphs
            STATIC_GRAPHS = check_static_graphs(STATIC_GRAPHS)
        except ValueError as e:
            utl.log(f"ERROR  {e}", MODULE_NAME)
            sys.exit(1)
    STATIC_PLOT  = bool(STATIC_GRAPHS)                    # 静的なグラフを作るか
    CONFIG       = {
        "OUTDIR"        : OUTDIR,
        "INTERACT_MODE" : setting["eda"]["INTERACT_MODE"],
        "graph_to_viz"  : GRAPH_TO_VIZ,
        "static_graphs" : STATIC_GRAPHS,
    }
    # 対話的なグラフの速さ・見た目の設定（省略可。値の検証は tri_s21_eda_viz_ui_report が行う）
    for key_ in ("hover", "dist_points", "slider_transition_ms"):
        if key_ in setting["eda"]: CONFIG[key_] = setting["eda"][key_]
    os.makedirs(OUTDIR, exist_ok=True)

    # 波形として読めるか（データの性質）は、読み込みモジュールに load_wave_data があるかで判定する
    is_wave = _is_wave(["load_pp", LOAD_MODULE])
    # 波形として見たいか（使う人の意図）は、graph_to_viz の overlap で指定する。ほかのグラフは表（load_data）で描く
    graph_wave  = [g for g in GRAPH_TO_VIZ if (g == "overlap")]
    graph_table = [g for g in GRAPH_TO_VIZ if (g != "overlap")]
    # 表のデータ（load_data）を読むのは、表の対話的なグラフ・静的なグラフがあるとき、または graph_to_viz が空（統計量の Excel だけ）のとき
    use_table   = bool(graph_table) or STATIC_PLOT or (len(GRAPH_TO_VIZ) == 0)
    done        = False

    ################################
    # Wave Data                    #
    ################################
    if graph_wave:
        if is_wave:
            # Load Data
            df, col_def = load(DATASET_INFO, ["load_pp", LOAD_MODULE, "load_wave_data"], CONFIG["OUTDIR"])

            # Interactive Plot
            visualise(TITLE, ["eda", "tri_s21_eda_viz_ui_report", "main"] , df, col_def, {**CONFIG, "graph_to_viz": graph_wave})
            done = True
        else:
            utl.log(f"WARNING  load_pp.{LOAD_MODULE} に load_wave_data が無いため（波形として読めないデータ）、overlap を飛ばします", MODULE_NAME)

    ################################
    # Stat (Table) Data            #
    ################################
    if use_table:
        # Load Data
        df, col_def = load(DATASET_INFO, ["load_pp", LOAD_MODULE, "load_data"], CONFIG["OUTDIR"])

        # Explore Data
        explore(TITLE, ["eda", "tri_s21_eda_profiler", "main"], CONFIG["OUTDIR"], df, col_def)

        # Stable Plot（static_graphs に種類が書いてあるとき）
        if STATIC_PLOT:
            visualise(TITLE, ["eda", "tri_s21_eda_viz_static", "main"], df, col_def, CONFIG)

        # Interactive Plot（dist / line / scat があるとき）
        if graph_table:
            visualise(TITLE, ["eda", "tri_s21_eda_viz_ui_report", "main"] , df, col_def, {**CONFIG, "graph_to_viz": graph_table})
        done = True

    if not done:
        utl.log(f"ERROR  実行するグラフがありません（graph_to_viz={GRAPH_TO_VIZ}、load_wave_data の有無={is_wave}）。"
                 "graph_to_viz に dist / line / scat / overlap を指定するか、static_graphs に種類を書いてください（overlap は load_wave_data があるデータだけ）", MODULE_NAME)
        sys.exit(1)
    