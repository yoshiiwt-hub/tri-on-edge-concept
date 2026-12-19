# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# EDA Visualizer
# Ver: 01.i.20261215    By: IWATA,Y.'s Agent AI
# Mod: 設定の static_graphs で作るグラフの種類を選べるようにした（runner は、省略・空なら呼ばない。知らない値は止める）。画像は [dataset_title]_eda_VizSt フォルダに
#      [dataset_title]_eda_VizSt_[種類]_[詳細].png で保存し、あれば描かずに飛ばす。Excel（[dataset_title]_eda_VizSt.xlsx）は OUTDIR の直下に、毎回作り直す
# Ver: 01.h.20261215    By: IWATA,Y.'s Agent AI
# Mod: 出力の名前を [dataset_title]_eda_VizSt.xlsx（画像は [dataset_title]_eda_VizSt で始まる名前）にした。Excel があれば、グラフも作らずに飛ばす
# Ver: 01.g.20261214    By: IWATA,Y.'s Agent AI
# Mod: docstring の対話的なグラフのモジュール名を tri_s21_eda_viz_ui_report に変更
# Ver: 01.f.20261130    By: IWATA,Y.'s Agent AI
# Mod: col_def の role の語を numeric / categorical に変更（旧 numetory / category）。role が key / numeric / categorical 以外の列があれば止める
########################################
データの分布・関係・相関のグラフを画像で保存し、Excel のレポートにまとめる

主要関数:
main            # グラフの画像と Excel のレポートを作る（tri_s20_eda_runner の visualise から呼ばれる）。
check_static_graphs  # 設定の static_graphs を検証し、作るグラフの種類のリストを返す（runner の起動時にも呼ぶ）。
_parse_col_def  # col_def から、説明変数・目的変数・質的変数・量的変数・型が str の質的変数の列名を組み立てる。

位置づけ: グラフの生成とレポートの作成そのものは tri_s29_eda_vz_dt（旧 AnalyzeFunctionsVZ_DT）が受け持ち、このモジュールは col_def から引数を組み立てて呼び出す。対話的に確かめる場合は tri_s21_eda_viz_ui_report を使う。
設計意図: col_def の role / var_type から引数を自動で組み立て、データセットごとにグラフの設定を書かなくて済むようにする。画像を Excel に埋め込み、ファイル1つで共有できるようにする。
出力: OUTDIR/[dataset_title]_eda_VizSt.xlsx（目次。種類ごとに列を分け、画像のファイル名・リンク・画像を縦に並べる）と、
      OUTDIR/[dataset_title]_eda_VizSt/[dataset_title]_eda_VizSt_[種類]_[詳細].png（画像。あれば描かずに飛ばす。1枚だけ作り直すときは、その画像を消す）
前提・制約: col_def の role は key / numeric / categorical（それ以外は止める）、var_type は key / explanatory / objective。量的変数に欠損がある行は除いて描く。
"""
MODULE_NAME = "Eda_Visualizer"

"""standard library"""
import os
import sys
from   pathlib import Path
from   typing  import Any, Dict, List, Tuple, Optional

"""local module"""
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    sys_dir = Path(sys._MEIPASS)
else:
    sys_dir = Path(__file__).resolve().parent.parent
if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
import tri_s29_util as utl


########################################
# col_def -> gen_viz_report() 引数への変換
########################################
def _parse_col_def(
    col_def: Dict[str, List[Any]]
) -> Tuple[List[str], Optional[str], str, List[str], List[str], List[str]]:
    """
    col_def を走査し、gen_viz_report() が必要とするパラメータ一式を組み立てる。
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.11.28    By: IWATA, Y.'s Agent AI（戻り値に IsQlStr を追加）
    Mod: 2026.11.30    By: IWATA,Y.'s Agent AI（col_def の role の語を numeric / categorical に変更（旧 numetory / category）。知らない role があれば止める）

    Returns:
        featurename : explanatory列の列名リスト
        targetname  : objective列の列名（1つのみ想定。複数ある場合は最初の1つを使う）
        target_is   : targetname の role に応じて "qn"（numeric）/ "ql"（categorical）/ ""（不明）
        IsQualittv  : role="categorical" の列名リスト
        IsQuanttv   : role="numeric" の列名リスト
        IsQlStr     : role="categorical" かつ型（col_def の2番目）が "str" の列名リスト
                      （折れ線で番号に置き換える列。文字・数値をデータ型ではなく col_def で判別するため）
    """
    utl.check_col_def_role(col_def)   # 知らない role の列が黙って対象外にならないよう、先に止める

    featurename: List[str] = []
    targetname:  Optional[str] = None
    IsQualittv:  List[str] = []
    IsQuanttv:   List[str] = []
    IsQlStr:     List[str] = []

    # col_defのキーは "0","1",... の文字列想定だが、念のため数値順にソートして走査する
    for k in sorted(col_def.keys(), key=lambda s: int(s) if str(s).isdigit() else s):
        entry = col_def[k]
        name, dtype, role, var_type = entry[0], entry[1], entry[2], entry[3]

        if role == "categorical":
            IsQualittv.append(name)
            if dtype == "str":
                IsQlStr.append(name)
        elif role == "numeric":
            IsQuanttv.append(name)
        # role == "key" は可視化対象外（散布図・箱ひげ図等の軸には使わない）

        if var_type == "explanatory":
            featurename.append(name)
        elif var_type == "objective":
            if targetname is None:  # 目的変数が複数定義されていても、最初の1つのみを使う
                targetname = name

    if targetname in IsQualittv:
        target_is = "ql"
    elif targetname in IsQuanttv:
        target_is = "qn"
    else:
        target_is = ""  # 目的変数が col_def に見当たらない、または role="key" だった場合

    return featurename, targetname, target_is, IsQualittv, IsQuanttv, IsQlStr


########################################
# static_graphs の検証
########################################
def check_static_graphs(value: Any) -> List[str]:
    """
    設定の static_graphs を検証し、作るグラフの種類のリストを返す（None・空なら []。作らない）
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
    Raises: ValueError（リストでない・知らない値がある）
    """
    from eda.tri_s29_eda_vz_dt import STATIC_GRAPH_KINDS
    if value is None:
        return []
    if (not isinstance(value, list)) or any(g not in STATIC_GRAPH_KINDS for g in value):
        raise ValueError(f"eda.static_graphs は {list(STATIC_GRAPH_KINDS)} から選んだリストにしてください"
                         f"（作らないなら [] か省略）。Got: {value!r}")
    return [g for g in STATIC_GRAPH_KINDS if g in value]


########################################
# Public Entry Point（tri_s20_eda_runner.py から呼ばれる）
########################################
def main(TITLE: str, df, col_def: Dict[str, List[Any]], config: Dict[str, Any]) -> None:
    """
    可視化レポートを生成する（グラフ画像フォルダ保存 ＋ Excelレポート出力）。
    Mod: 2026.08.09    By: IWATA,Y.

    Args:
        OUTPUT  : 出力先ディレクトリ（末尾スラッシュの有無どちらでも可）
        TITLE   : レポートタイトル（画像ファイル名・Excelファイル名のプレフィックスに使われる）
        df      : pandas.DataFrame（load ステップの戻り値）
        col_def : 列定義辞書（load ステップの戻り値。フォーマットは本モジュールdocstring参照）
        config  : OUTDIR / static_graphs（作る種類。runner は、1つ以上あるときだけ呼ぶ）
    """
    from eda import tri_s29_eda_vz_dt as AFVD  # 可視化本体（画像保存・Excelレポート生成）

    utl.log("Visualize Start.", MODULE_NAME)
    OUTPUT = config.get("OUTDIR", "./output/")
    graphs = check_static_graphs(config.get("static_graphs"))

    featurename, targetname, target_is, IsQualittv, IsQuanttv, IsQlStr = _parse_col_def(col_def)
    utl.log(
        f"featurename={featurename}  targetname={targetname}({target_is})  "
        f"IsQualittv={IsQualittv}  IsQuanttv={IsQuanttv}",
        MODULE_NAME
    )

    if targetname is None:
        utl.log("WARNING  col_def に var_type='objective' の列が見つかりません。"
                 "目的変数なし（相関・分布の可視化のみ）として続行します。", MODULE_NAME)

    # 出力先ディレクトリ（末尾スラッシュを保証。gen_viz_report() 内部は文字列結合でパスを組むため）
    outdir = os.path.join(OUTPUT, "") if OUTPUT else "./output/"
    os.makedirs(outdir, exist_ok=True)

    # モバイル（Pydroid3等）かどうかで画像サイズを切り替え（AnalyzeFunctionsVZ_DT.py の
    # __main__ ブロックと同じ判定方式に合わせている）
    IS_MOBILE = bool(str(Path(__file__).resolve())[:9] in ["/storage/"])
    figsize = [4.2, 6.5, 300, 0.5, 10] if IS_MOBILE else [3000 / 300, 2000 / 300, 300, 1.0, 10]

    # 画像は [TITLE]_eda_VizSt フォルダに置く（あれば描かずに飛ばす）。Excel は OUTDIR の直下に、毎回作り直す（今ある画像と合わせるため）
    base_name = utl.out_name(TITLE, "eda", "VizSt")
    img_dir   = os.path.join(outdir, base_name, "")
    os.makedirs(img_dir, exist_ok=True)
    utl.log(f"graphs={graphs}  img_dir={img_dir}", MODULE_NAME)

    cfg = dict(
        figsize=figsize,
        title=base_name,                                     # 画像の名前の先頭
        xlsx_path=os.path.join(outdir, base_name + ".xlsx"),
        img_rel=base_name + "/",                             # Excel から見た画像のフォルダ（リンクに使う）
        sheet_name="VizSt",
        outdir=img_dir,
        FC="darkslategray",
        EC="snow",
    )

    # 目的変数側の数値列に欠損があると後続の可視化処理で崩れるため、
    # AnalyzeFunctionsVZ_DT.py の __main__ ブロックと同じく事前に除外しておく
    df_viz = df.dropna(subset=IsQuanttv) if IsQuanttv else df

    AFVD.gen_viz_report(featurename, targetname, target_is, df_viz, IsQualittv, IsQuanttv, cfg, IsQlStr, graphs)

    utl.log(f"Visualize End.  outdir={outdir}", MODULE_NAME)
    return None
