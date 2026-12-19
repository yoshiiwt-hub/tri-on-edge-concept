# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# EDA Interactive Visualizer
# Ver: 01.m.20261215    By: IWATA,Y.'s Agent AI
# Mod: 出力の名前を [dataset_title]_eda_VizUI_dist / _line / _scat / _overlap.html にした（offline で同名のファイルがあれば、グラフも作らずに飛ばす）
# Ver: 01.l.20261214    By: IWATA,Y.'s Agent AI
# Mod: ファイル名を tri_s21_eda_viz_interact から tri_s21_eda_viz_ui_report に変更。設定（eda）の hover（full / simple）・
#      dist_points（all / outliers / none）・slider_transition_ms を読み、検証して tri_s29_eda_vz_ui_chart に渡す
# Ver: 01.k.20261214    By: IWATA,Y.'s Agent AI
# Mod: overlap：カテゴリの列が無い波形でも重ね描きできるようにした（overlap の中だけ、全件を同じカテゴリ（疑似列 __overlap_category__）として扱う）
# Ver: 01.j.20261130    By: IWATA,Y.'s Agent AI
# Mod: col_def の role の語を numeric / categorical に変更（旧 numetory / category）。role が key / numeric / categorical 以外の列があれば止める
########################################
データの傾向・関係・波形の重なりを、拡大・絞り込みのできる対話的なグラフ（Plotly）で確かめる

主要関数:
main                   # 設定（graph_to_viz / INTERACT_MODE / hover / dist_points / slider_transition_ms）に従ってグラフを作り、表示または保存する（tri_s20_eda_runner の visualise から呼ばれる）。
_chart_opts            # 設定の hover / dist_points / slider_transition_ms を検証して取り出す（誤りは ValueError）。
_parse_col_def         # col_def から、説明変数・目的変数・質的変数・量的変数の列名を組み立てる。
_prepare_wave_columns  # Stream のセグメントの列（seg_id / seg_ind）を、波形の重ね描きが使う列（WVID / WVPT）に変換する。

位置づけ: グラフの生成そのものは tri_s29_eda_vz_ui_chart（旧 tri_s29_eda_vz_ui、AnalyzeFunctionsVZ_UI）が受け持ち、このモジュールは col_def から引数を組み立てて呼び出す。画像・Excel のレポートは tri_s21_eda_viz_static を使う。
設計意図: col_def の role / var_type から引数を自動で組み立て、データセットごとにグラフの設定を書かなくて済むようにする。1つのグラフの生成に失敗しても、残りのグラフは作り続ける。
前提・制約: col_def の role は key / numeric / categorical（それ以外は止める）、var_type は key / explanatory / objective。目的変数（objective）が無いと、正しく描けないグラフがある。online（その場で表示）はブラウザ等の表示環境が必要。
"""
MODULE_NAME = "Eda_Interactive"

"""standard library"""
import os
import sys
import traceback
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
# col_def -> gen_interact_*() 引数への変換
########################################
def _parse_col_def(
    col_def: Dict[str, List[Any]]
) -> Tuple[List[str], Optional[str], List[str], List[str]]:
    """
    col_def を走査し、gen_interact_*() が必要とするパラメータ一式を組み立てる。
    tri_s21_eda_viz_static の _parse_col_def() と同じロジック
    （目的変数の role による target_is 判定は gen_interact_* 側では不要なため省いている）。
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.11.30    By: IWATA,Y.'s Agent AI（col_def の role の語を numeric / categorical に変更（旧 numetory / category）。知らない role があれば止める）

    Returns:
        featurename : explanatory列の列名リスト（本モジュールでは参考情報。gen_interact_*には未使用）
        targetname  : objective列の列名（1つのみ想定。複数ある場合は最初の1つを使う）
        IsQualittv  : role="categorical" の列名リスト
        IsQuanttv   : role="numeric" の列名リスト
    """
    utl.check_col_def_role(col_def)   # 知らない role の列が黙って対象外にならないよう、先に止める

    featurename: List[str] = []
    targetname:  Optional[str] = None
    IsQualittv:  List[str] = []
    IsQuanttv:   List[str] = []

    for k in sorted(col_def.keys(), key=lambda s: int(s) if str(s).isdigit() else s):
        entry = col_def[k]
        name, role, var_type = entry[0], entry[2], entry[3]

        if role == "categorical":
            IsQualittv.append(name)
        elif role == "numeric":
            IsQuanttv.append(name)
        # role == "key" は可視化対象外

        if var_type == "explanatory":
            featurename.append(name)
        elif var_type == "objective":
            if targetname is None:
                targetname = name

    return featurename, targetname, IsQualittv, IsQuanttv


def _safe(label_: str, func_, *args_, hint_: str = ""):
    """
    1つのグラフ生成が失敗しても、残りのグラフ生成・保存を止めないための保護ラッパー。
    AnalyzeFunctionsVZ_DT.py の gen_viz_report() に加えた _safe() と同じ考え方。
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.08.09    By: IWATA,Y.  hint_ 引数を追加。エラーメッセージだけでは原因が分かりにくい
         ケース（例: 目的変数未設定時の "TypeError: None"）向けに、呼び出し側からヒント文言を渡せるようにした。
    """
    try:
        return func_(*args_)
    except Exception as e_:
        utl.log(f"WARNING  '{label_}' の生成中にエラーが発生したためスキップします: {e_}{hint_}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)
        return None


def _out_name(title: str, kind: str) -> str:
    """出力の名前（拡張子なし）: [title]_eda_VizUI_[kind]（kind は graph_to_viz の名前: dist / line / scat / overlap）"""
    return utl.out_name(title, "eda", "VizUI", kind)


def _skip_existing(outdir: str, title: str, kind: str, mode: str) -> bool:
    """offline で同名の HTML があれば True（グラフも作らずに飛ばす）。online は保存しないので飛ばさない"""
    return (mode != "online") and utl.skip_if_exists(os.path.join(outdir, _out_name(title, kind) + ".html"), MODULE_NAME)


def _save_fig(fig, outdir: str, title: str, suffix: str, mode: str) -> None:
    """
    Figure を mode に応じて出力する。
    Mod: 2026.08.09    By: IWATA,Y.
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（title に出力の名前（[dataset_title]_eda_VizUI_[種類]）を、suffix に "" を渡す形にした）

    Args:
        fig     : plotly.graph_objects.Figure（Noneの場合は何もしない）
        outdir  : 保存先ディレクトリ（mode="offline" 時のみ使用）
        title   : ファイル名／表示タイトルのプレフィックス
        suffix  : サフィックス
        mode    : "offline" : HTMLファイルとして outdir へ保存する
                  "online"  : ファイルに保存せず、メモリ上の Figure をそのまま
                              fig.show() で対話的に即時表示する
    """
    if fig is None:
        return

    if mode == "online":
        _show_live(fig, title, suffix)
    else:
        _save_offline(fig, outdir, title, suffix)


def _show_live(fig, title: str, suffix: str) -> None:
    """
    Figure をファイルに保存せず、メモリ上のデータのまま対話的に表示する（fig.show()）。
    AnalyzeFunctionsVZ_UI.py の __main__ ブロックで使われている fig.show() と同じもの。
    実行環境のデフォルトレンダラー（ブラウザ・Jupyter等）に依存するため、GUIの無い
    サーバー環境等で呼ぶと失敗する場合がある。失敗時は警告ログを出すのみで、
    ファイル保存へのフォールバックは行わない（"ファイルを作らず今すぐ見る"のが
    このmodeの目的のため、フォールバックしてファイルを作ると意図に反するため）。
    Mod: 2026.08.09    By: IWATA,Y.
    """
    try:
        fig.show()
        utl.log(f"Shown (live, in-memory): {title}{suffix}", MODULE_NAME)
    except Exception as e:
        utl.log(f"WARNING  '{title}{suffix}' の対話的表示に失敗しました"
                 f"（GUI/ブラウザ等のレンダラーが無い環境の可能性があります）: {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)


def _save_offline(fig, outdir: str, title: str, suffix: str) -> None:
    """
    Figure をローカルHTMLファイルとして保存する。
    Mod: 2026.08.09    By: IWATA,Y.
    """
    try:
        import plotly
        filepath = os.path.join(outdir, f"{title}{suffix}.html")
        plotly.offline.plot(fig, auto_open=False, filename=filepath)
        utl.log(f"Saved: {filepath}", MODULE_NAME)
    except Exception as e:
        utl.log(f"WARNING  '{title}{suffix}' の保存中にエラーが発生したためスキップします: {e}", MODULE_NAME)
        print(traceback.format_exc(), flush=True)


def _prepare_wave_columns(df) -> Tuple[Any, bool]:
    """
    TriEdge標準のセグメント列名（seg_id, seg_ind）を、AnalyzeFunctionsVZ_UI.py の
    gen_interact_layered_wave が内部でハードコードして参照している列名
    （WVID=波形ID, WVPT=波形内位置）に変換する。
    実際に AnalyzeFunctionsVZ_UI.py 内で参照されているのは WVID/WVPT の2つのみ
    （ログ表示にだけ出てくる COUT という3つ目の名前は、コード中では未使用のため対応不要）。

    既に WVID 列がある場合は、呼び出し側が独自にWVID/WVPT付きのdfを用意済みとみなし、
    何もしない（元の呼び出し方との後方互換のため）。
    Mod: 2026.08.09    By: IWATA,Y.

    Returns:
        df       : WVID/WVPT追加後のコピー（元のdfオブジェクトは変更しない）
        is_wave  : 波形重ね合わせ（gen_interact_layered_wave）が実行できる状態か
    """
    if "WVID" in df.columns:
        return df, True
    if "seg_id" in df.columns and "seg_ind" in df.columns:
        df = df.copy()
        df["WVID"] = df["seg_id"]
        df["WVPT"] = df["seg_ind"]
        return df, True
    return df, False


########################################
# 設定の検証
########################################
HOVER_MODES       = ("full", "simple")
DIST_POINTS_MODES = ("all", "outliers", "none")

def _chart_opts(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    設定（eda）の hover / dist_points / slider_transition_ms を検証して返す。誤りは ValueError（理由付き）。
      hover               : full=今までの詳しいホバー / simple=df のインデックスと x・y の値だけ（省略時 full）
      dist_points         : 箱ひげ・分布の点 all / outliers / none（省略時 all）
      slider_transition_ms: スライダー切替のアニメーションの長さ（ミリ秒。0 以上の整数。0 でアニメーションなし。省略時 350）
    """
    hover = config.get("hover", "full")
    if hover not in HOVER_MODES:
        raise ValueError(f"eda.hover は {list(HOVER_MODES)} のどれかにしてください。Got: {hover!r}")
    points = config.get("dist_points", "all")
    if points not in DIST_POINTS_MODES:
        raise ValueError(f"eda.dist_points は {list(DIST_POINTS_MODES)} のどれかにしてください。Got: {points!r}")
    trans = config.get("slider_transition_ms", 350)
    if isinstance(trans, bool) or not isinstance(trans, int) or trans < 0:
        raise ValueError(f"eda.slider_transition_ms は 0 以上の整数にしてください。Got: {trans!r}")
    return {"hover": hover, "dist_points": points, "slider_transition_ms": trans}
##:def


########################################
# Public Entry Point（tri_s20_eda_runner.py から呼ばれる）
########################################
def main(TITLE: str, df, col_def: Dict[str, List[Any]], config: Dict[str, Any]) -> None:
    """
    対話的（Plotly）可視化レポートを生成する。
    Mod: 2026.08.09    By: IWATA,Y.

    Args:
        OUTPUT  : 出力先ディレクトリ（mode="offline" 時のみ使用。末尾スラッシュの有無どちらでも可）
        TITLE   : レポートタイトル（ファイル名／表示タイトルのプレフィックスに使われる）
        df      : pandas.DataFrame（load ステップの戻り値）
        col_def : 列定義辞書（load ステップの戻り値。フォーマットは本モジュールdocstring参照）
        mode    : "offline"（デフォルト）: HTMLファイルとして OUTPUT フォルダへ保存する
                  "online"               : ファイルに保存せず、メモリ上の Figure をそのまま
                                            fig.show() で対話的に即時表示する
                  tri_s20_eda_runner.py 経由の呼び出しでは常にデフォルト値（"offline"）が
                  使われる（呼び出しシグネチャが _func(OUTPUT, TITLE, df, col_def) で固定のため）。
                  online/offline を明示的に切り替えたい場合は、本関数を直接呼び出すこと。
    """
    from eda import tri_s29_eda_vz_ui_chart as AFVU  # 対話的可視化本体（Figure生成）
    
    graph_to_viz = config.get("graph_to_viz", ["dist"])

    mode = config.get("INTERACT_MODE", "online")
    if mode not in ("offline", "online"):
        raise ValueError(f"mode must be 'offline' or 'online'. Got: {mode!r}")
    chart_opts = _chart_opts(config)  # 誤りは、グラフを作る前に止める

    OUTPUT = config.get("OUTDIR", "./output/")
    outdir = os.path.join(OUTPUT, "") if OUTPUT else "./output/"
    os.makedirs(outdir, exist_ok=True)

    utl.log(f"Interactive Visualize Start.  mode={mode}  {chart_opts}", MODULE_NAME)

    featurename, targetname, IsQualittv, IsQuanttv = _parse_col_def(col_def)
    utl.log(
        f"featurename={featurename}  targetname={targetname}  "
        f"IsQualittv={IsQualittv}  IsQuanttv={IsQuanttv}",
        MODULE_NAME
    )

    if targetname is None:
        utl.log("WARNING  col_def に var_type='objective' の列が見つかりません。"
                 "gen_interact_* 側の仕様上、目的変数無しでは正しく動作しない可能性があります。",
                 MODULE_NAME)

    # 波形重ね合わせ（gen_interact_layered_wave）向けに、TriEdge標準のseg_id/seg_indを
    # WVID/WVPTへ変換する（既にWVID列がある場合はそのまま。無ければdfをコピーして追加する）
    df, _ = _prepare_wave_columns(df)

    cfg = {"title": TITLE, **chart_opts}

    # 目的変数未設定時、_safe() のエラーメッセージに添えるヒント（原因が分かりやすくなるように）
    _no_tar_hint = "（目的変数(objective)が未設定なため、この処理は実行できなかった可能性があります）" \
        if (targetname is None) else ""

    # ---- 箱ひげ→分布 ----
    if ("dist" in graph_to_viz) and not _skip_existing(outdir, TITLE, "dist", mode):
        fig_dist = _safe("gen_interact_dist", AFVU.gen_interact_dist, df, IsQualittv, IsQuanttv, targetname, cfg,
                        hint_=_no_tar_hint)
        _save_fig(fig_dist, outdir, _out_name(TITLE, "dist"), "", mode)

    # ---- 折れ線（時系列／値順の傾向） ----
    if ("line" in graph_to_viz) and not _skip_existing(outdir, TITLE, "line", mode):
        fig_line = _safe("gen_interact_linechart", AFVU.gen_interact_linechart, df, IsQualittv, IsQuanttv, targetname, cfg,
                        hint_=_no_tar_hint)
        _save_fig(fig_line, outdir, _out_name(TITLE, "line"), "", mode)

    # ---- 散布図（変数間の関係性） ----
    if ("scat" in graph_to_viz) and not _skip_existing(outdir, TITLE, "scat", mode):
        fig_scat = _safe("gen_interact_scatter", AFVU.gen_interact_scatter, df, IsQualittv, IsQuanttv, targetname, cfg,
                        hint_=_no_tar_hint)
        _save_fig(fig_scat, outdir, _out_name(TITLE, "scat"), "", mode)

    # ---- 波形重ね合わせ（WVID列がある場合のみ） ----
    if ("overlap" in graph_to_viz) and not _skip_existing(outdir, TITLE, "overlap", mode):
        # カテゴリなしの波形は、overlap の内部だけ全件同一カテゴリとして扱う。
        df_layer = df
        ql_layer = IsQualittv.copy()
        if not ql_layer:
            dummy_col = "__overlap_category__"
            if dummy_col in df.columns:
                raise ValueError(f"疑似カテゴリ名が既存列と重複: {dummy_col}")
            df_layer = df.copy()
            df_layer[dummy_col] = "0"
            ql_layer = [dummy_col]
        cfg_layer = {**cfg, "ql_to_v_cl": ql_layer[:2]}
        fig_layer = _safe("gen_interact_layered_wave", AFVU.gen_interact_layered_wave,
                           df_layer, ql_layer, IsQuanttv, targetname, cfg_layer, hint_=_no_tar_hint)
        _save_fig(fig_layer, outdir, _out_name(TITLE, "overlap"), "", mode)

    utl.log(f"Interactive Visualize End.  outdir={outdir}", MODULE_NAME)
