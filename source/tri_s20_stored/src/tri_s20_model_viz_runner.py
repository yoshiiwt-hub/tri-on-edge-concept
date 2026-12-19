# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Model Visualization Runner
# Ver: 01.c.20261215    By: IWATA,Y.'s Agent AI
# Mod: 木の図を、OUTDIR の [dataset_title]_model_DTree_v[形式の版].html に保存するようにした（同名のファイルがあれば飛ばす）
# Ver: 01.b.20261212    By: IWATA,Y.'s Agent AI
# Mod: 設定ファイルの読み込みを utl.load_setting にし、書式の誤り（行・列）・足りないキーが分かるメッセージで止めるようにした
########################################
学習したモデルの JSON を、設定ファイルで指定して可視化する入口（今は決定木だけ）

主要関数:
viz  # model_viz.MODEL_FILE のモデルを、可視化モジュール（tri_s21_viz_dtree）で HTML にする。

位置づけ: 決定木のモデル（tri_s21_learn_sv_dtree の出力 [dataset_title]_sv_DTree_v2.json）の木の図を作る。学習の入口は tri_s20_learn_sv_runner。
設計意図: まずは、モデルのファイル名を設定ファイルから読んで可視化モジュールを呼ぶだけの最小の形にする。
            可視化の細かな指定（label_max_depth / max_paths / show）は、tri_s21_viz_dtree の既定値のまま。
前提・制約: 設定は同じフォルダの tri_s20_setting.json の model_viz セクションから読む。MODEL_FILE の相対パスは、設定ファイルの場所を基点に解決する（OUTDIR と同じ）。
            HTML は、OUTDIR に [dataset_title]_model_DTree_v[形式の版].html として保存する（同名のファイルがあれば飛ばす）。単体で実行する（__main__）。
"""
MODULE_NAME = "Model_Viz_Runner"

"""standard library"""
import os
from   pathlib  import Path
import sys
import traceback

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
        utl.read_dataset_info(setting, label, need_module=False)  # 木の図の名前の先頭（dataset_title）に使う
        utl.require_keys(setting, ["OUTDIR", "model_viz"], label)
        utl.require_keys(setting["model_viz"], ["MODEL_FILE"], f"{label} の model_viz")
        if not setting["model_viz"]["MODEL_FILE"]:
            raise ValueError(f"{label} の model_viz.MODEL_FILE に、モデルの JSON のパスを書いてください")
    except (FileNotFoundError, ValueError) as e:
        print(f"[ERROR] {e}", flush=True)
        sys.exit(1)
    return setting

def _resolve_path(path_val: str, json_path: str) -> str:
    """相対パスは設定ファイルの場所を基点に解決する（絶対パスはそのまま）"""
    if os.path.isabs(path_val):
        return path_val
    return os.path.normpath(os.path.join(os.path.dirname(json_path), path_val))


########################################
# Visualize
########################################
def viz(model_file: str, title: str, outdir: str) -> str:
    """
    モデルの JSON を可視化モジュールで HTML にする（OUTDIR の [title]_model_DTree_v[形式の版].html。あれば飛ばす）
    Returns: HTML のパス
    """
    utl.log(f"Model Viz Start.  model_file={model_file}", MODULE_NAME)
    try:
        if not os.path.exists(model_file):
            raise FileNotFoundError(f"model_viz.MODEL_FILE のファイルが見つかりません: {model_file}")
        from learn import tri_s21_viz_dtree
        model = tri_s21_viz_dtree.load_model_json(model_file)
        out   = os.path.join(outdir, utl.out_name(title, "model", "DTree", f"v{model['model_info']['format_version']}", ".html"))
        if not utl.skip_if_exists(out, MODULE_NAME):
            tri_s21_viz_dtree.main(model_file, out=out)

    except Exception as e:
        utl.log(f"ERROR  {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        raise

    utl.log(f"Model Viz End.  html={out}", MODULE_NAME)
    return out


########################################
# Entry Point
########################################
if __name__ == "__main__":

    ################################
    # Load Config                  #
    ################################
    JSON_PATH  = os.path.join(os.path.dirname(__file__), "tri_s20_setting.json")
    setting    = _load_setting(JSON_PATH)
    MODEL_FILE = setting["model_viz"]["MODEL_FILE"]
    OUTDIR     = _resolve_path(setting["OUTDIR"], JSON_PATH)

    # Visualize
    viz(_resolve_path(MODEL_FILE, JSON_PATH), setting["dataset_title"], OUTDIR)
