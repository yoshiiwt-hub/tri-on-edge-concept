# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Learn Runner
# Ver: 02.g.20261215    By: IWATA,Y.'s Agent AI
# Mod: TITLE をやめ、dataset_title / dataset_module（.py まで）/ dataset_comment を読むようにした。学習ごとの title は使わない（残っていれば止める）。
#      列定義は [dataset_title]_data_ColDef.json に dataset_info を付けて保存し、キャッシュの名前にも dataset_title を使う。学習の設定に dataset_info を渡す
# Ver: 02.f.20261212    By: IWATA,Y.'s Agent AI
# Mod: 設定ファイルの読み込みを utl.load_setting にし、書式の誤り（行・列）・足りないキーが分かるメッセージで止めるようにした
########################################
蓄積したデータから、Stream の診断（異常判定）で使う正常状態のモデルを学習する入口

主要関数:
load   # load_pp のデータロードモジュールを呼び、データと列定義を得る。
learn  # 学習モジュール（tri_s21_learn_us_mt / tri_s21_learn_us_gb）を呼び、モデルをファイルに出力する。

位置づけ: 学習の結果（単位空間・ガードバンド）は、Stream の診断の Act（tri_s12_act_diag_mt / tri_s12_act_diag_gb）がそのまま読む。EDA の入口は tri_s20_eda_runner。
設計意図: 学習（重い計算・pandas 等を使う）はオフラインの Stored 側で行い、エッジの Stream 側は学習済みのモデルで判定するだけにして、エッジを軽く保つ。呼び出し方は tri_s20_eda_runner と同じ構成にそろえる。
前提・制約: 設定は同じフォルダの tri_s20_setting.json から読む（設定項目の説明は同ファイルのコメントを参照）。単体で実行する（__main__）。
"""
MODULE_NAME = "Learn_Runner"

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
        utl.require_keys(setting, ["OUTDIR", "learn"], label)
        utl.require_keys(setting["learn"], ["LEARN_MODULE", "LOAD_FUNC", "LEARN_CONFIG_KEY"], f"{label} の learn")
        config_key = setting["learn"]["LEARN_CONFIG_KEY"]
        utl.require_keys(setting["learn"], [config_key], f"{label} の learn（LEARN_CONFIG_KEY が指す設定）")
        utl.check_no_old_title(setting["learn"][config_key], f"{label} の learn.{config_key}")
    except (FileNotFoundError, ValueError) as e:
        print(f"[ERROR] {e}", flush=True)
        sys.exit(1)
    return setting, dataset_info

def _resolve_outdir(outdir_val: str, json_path: str) -> str:
    if os.path.isabs(outdir_val):
        return outdir_val
    return os.path.normpath(os.path.join(os.path.dirname(json_path), outdir_val))


########################################
# 1. Load Data
########################################
def load(DATASET_INFO, MODULE, OUTPUT) -> Tuple:
    """
    MODULE = [package, module_name, func_name]。load_pp配下のデータロードモジュールを
    動的importして呼び出す（tri_s20_eda_runner.py の load() と同じ構成）。
    func_name には、(df, col_def) を返す関数であれば何を指定してもよい
    （例: sin_wave.py の load_wave_data()＝波形データ、load_data()＝波形統計量。
    今後 load_pp/ に追加する他モジュールの関数も同様に指定可能）。
    """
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
        utl.log(f"ERROR  {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        raise

    utl.log("Data Load End.", MODULE_NAME)
    return df, col_def


########################################
# 2. Learn
########################################
def learn(TITLE, MODULE, df, col_def, CONFIG) -> None:
    """
    MODULE = [package, module_name, func_name]。learn配下の学習モジュールを動的import
    して呼び出す（tri_s20_eda_runner.py の visualise() と同じ構成・引数順）。
    呼び出し先の関数は main(TITLE, df, col_def, config) の形式であること
    （tri_s21_learn_us_gb.py / tri_s21_learn_us_mt.py の main() 参照）。
    """
    utl.log("Learn Start.", MODULE_NAME)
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

    utl.log("Learn End.", MODULE_NAME)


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
    LEARN_MODULE = setting["learn"]["LEARN_MODULE"]
    LOAD_FUNC    = setting["learn"]["LOAD_FUNC"]
    config_key   = setting["learn"]["LEARN_CONFIG_KEY"]
    LEARN_CONFIG = {**setting["learn"][config_key], "outdir": OUTDIR, "dataset_info": DATASET_INFO}
    os.makedirs(OUTDIR, exist_ok=True)
    
    # Load Data
    df, col_def = load(DATASET_INFO, ["load_pp", LOAD_MODULE, LOAD_FUNC], OUTDIR)

    # Learn
    learn(TITLE, ["learn", LEARN_MODULE, "main"], df, col_def, LEARN_CONFIG)
