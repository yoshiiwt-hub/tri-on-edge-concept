# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Decision Tree Visualization (plotly)
# Ver: 01.c.20261215    By: IWATA,Y.'s Agent AI
# Mod: 入力のファイル名の説明を、新しい名前（[dataset_title]_sv_DTree_v2.json）にした（動作は変えない。runner からは保存先を渡す）
# Ver: 01.b.20261212    By: IWATA,Y.'s Agent AI
# Mod: モデルの JSON の読み込みを utl.read_json_safely にし、書式の誤りの行・列が分かるようにした
########################################
決定木の学習結果（tri_s21_learn_sv_dtree の JSON）を、plotly で木の図（HTML）にする

主要関数:
main             # JSON を読み、木の図を作って HTML に保存する（runner からも呼べる）。
build_figure     # 木の図（plotly の Figure）を作る。
compute_layout   # ノードの配置（x・y）を求める。
load_model_json  # JSON を読み、形式（format・format_version）を確かめる。

位置づけ: 入力は tri_s21_learn_sv_dtree が出力する [dataset_title]_sv_DTree_v2.json（model_info / train_result / model_detail）。
            単体で実行する（__main__）ときは、JSON と同じ場所・同じ名前の .html に保存する。
            tri_s20_model_viz_runner からは、保存先（OUTDIR の [dataset_title]_model_DTree_v2.html）を渡される。
図の見方:
    根が上、葉が下。true 側（条件を満たす）が左の実線、false 側が右の点線。
    ○ が分岐（条件を書く）、□ が葉（予測値を書く）。大きさは件数、色は予測値（回帰）または予測のクラス（分類）。
    分岐の色は、回帰は配下の葉の予測値の件数加重平均、分類は件数の一番多いクラス（表示のためだけの値）。
    label_max_depth より深いノードは文字を書かず、マウスを重ねたときだけ表示する（大きな木でも読めるように）。
    プルダウンでパス（model_detail.paths。prediction の小さい順）を選ぶと、その道筋を太線で強調し、条件の一覧と予測値を図に出す。
前提・制約: format が TriOnEdge_DecisionTree、format_version が 2 の JSON だけを読む。HTML は plotly を同梱するので、オフラインでも開ける（約 5MB）。
"""
MODULE_NAME = "VIZ_DTREE"

"""standard library"""
import argparse
import os
import sys
from   pathlib import Path
from   typing   import Any, Dict, List, Optional, Tuple

"""external library"""
import plotly.colors as pc
import plotly.graph_objects as go

"""local module"""
if getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'):
    sys_dir = Path(sys._MEIPASS)
else:
    sys_dir = Path(__file__).resolve().parent.parent
if str(sys_dir) not in sys.path: sys.path.insert(0, str(sys_dir))
import tri_s29_util as utl


SUPPORTED_FORMAT         = "TriOnEdge_DecisionTree"
SUPPORTED_FORMAT_VERSION = 2


########################################
# 読込み
########################################
def load_model_json(json_path: str) -> Dict[str, Any]:
    """決定木の JSON を読み、形式（format・format_version）と必要なキーを確かめる（書式の誤りは行・列を付けた ValueError）"""
    model, _ = utl.read_json_safely(json_path)
    if not isinstance(model, dict):
        raise ValueError(f"決定木の JSON のいちばん外側は {{ }} にしてください: {json_path}")

    info = model.get("model_info", {})
    if info.get("format") != SUPPORTED_FORMAT or info.get("format_version") != SUPPORTED_FORMAT_VERSION:
        raise ValueError(
            f"読めない形式の JSON です（format={info.get('format')!r}, format_version={info.get('format_version')!r}）。"
            f"format={SUPPORTED_FORMAT!r}, format_version={SUPPORTED_FORMAT_VERSION} の JSON（tri_s21_learn_sv_dtree の出力）を指定してください: {json_path}")
    detail = model.get("model_detail", {})
    if not detail.get("nodes"):
        raise ValueError(f"model_detail.nodes がありません: {json_path}")
    return model


########################################
# 配置
########################################
def compute_layout(nodes: List[Dict[str, Any]]) -> Tuple[Dict[int, float], Dict[int, float]]:
    """
    ノードの配置を求める。x：葉を true 側（左）から順に 0, 1, 2, … と並べ、分岐は子の x の中間。y：-depth（根が上）
    Returns: x（node → x）, y（node → y）
    """
    x: Dict[int, float] = {}
    leaf_order: List[int] = []

    def _order(i: int) -> None:
        n = nodes[i]
        if n["is_leaf"]:
            leaf_order.append(i)
            return None
        _order(n["child_if_true"])
        _order(n["child_if_false"])
        return None

    def _place(i: int) -> float:
        n = nodes[i]
        if not n["is_leaf"]:
            x[i] = (_place(n["child_if_true"]) + _place(n["child_if_false"])) / 2
        return x[i]

    _order(0)
    for k, i in enumerate(leaf_order):
        x[i] = float(k)
    _place(0)
    y = {n["node"]: -float(n["depth"]) for n in nodes}
    return x, y


########################################
# 図
########################################
def _node_color_values(nodes: List[Dict[str, Any]], problem_type: str, classes: Optional[List[Any]]) -> List[Any]:
    """ノードの色に使う値（回帰：葉は予測値、分岐は配下の葉の件数加重平均。分類：予測のクラスの番号）"""
    if problem_type == "clf":
        out = []
        for n in nodes:
            if n["is_leaf"]:
                out.append(classes.index(n["prediction"]))
            else:
                ratio = n.get("class_ratio", {})
                out.append(classes.index(max(classes, key=lambda c: ratio.get(str(c), 0.0))))
        return out

    memo: Dict[int, Tuple[float, int]] = {}

    def _avg(i: int) -> Tuple[float, int]:
        if i in memo:
            return memo[i]
        n = nodes[i]
        if n["is_leaf"]:
            memo[i] = (float(n["prediction"]), int(n["samples"]))
        else:
            a, wa = _avg(n["child_if_true"])
            b, wb = _avg(n["child_if_false"])
            memo[i] = ((a * wa + b * wb) / max(wa + wb, 1), wa + wb)
        return memo[i]

    return [_avg(n["node"])[0] for n in nodes]


def _leaf_label(n: Dict[str, Any], target: str, problem_type: str) -> str:
    return f"{target} = {n['prediction_rounded']}" if problem_type == "rgr" else f"{target} = {n['prediction']}"


def build_figure(model: Dict[str, Any], label_max_depth: int = 4, max_paths: int = 200) -> go.Figure:
    """木の図（枝・ノード・パスの強調とプルダウン）を作る"""
    info, detail, train = model["model_info"], model["model_detail"], model.get("train_result", {})
    nodes, paths = detail["nodes"], detail.get("paths", [])
    problem_type, target = info["problem_type"], info["target"]
    classes = info.get("classes")
    x, y = compute_layout(nodes)

    fig = go.Figure()

    """枝（true＝実線、false＝点線）"""
    for key, dash, name in [("child_if_true", "solid", "条件を満たす（true）"), ("child_if_false", "dot", "満たさない（false）")]:
        ex: List[Optional[float]] = []
        ey: List[Optional[float]] = []
        for n in nodes:
            if not n["is_leaf"]:
                c = n[key]
                ex += [x[n["node"]], x[c], None]
                ey += [y[n["node"]], y[c], None]
        fig.add_trace(go.Scatter(x=ex, y=ey, mode="lines", line=dict(color="gray", width=1.5, dash=dash),
                                 name=name, hoverinfo="skip"))

    """ノード（○分岐／□葉、大きさ＝件数、色＝予測値または予測のクラス）"""
    color_vals = _node_color_values(nodes, problem_type, classes)
    texts, hovers = [], []
    for n in nodes:
        label = n["condition"] if not n["is_leaf"] else _leaf_label(n, target, problem_type)
        texts.append(label if n["depth"] <= label_max_depth else "")
        h = f"node {n['node']}  depth {n['depth']}<br>{label}<br>samples {n['samples']} ({n['samples_ratio']:.1%})"
        if "class_ratio" in n:
            h += "<br>" + "  ".join(f"{k}: {v:.2f}" for k, v in n["class_ratio"].items())
        hovers.append(h)

    if problem_type == "clf":
        palette = pc.qualitative.Plotly
        marker_color = [palette[v % len(palette)] for v in color_vals]
        marker = dict(color=marker_color)
    else:
        marker = dict(color=color_vals, colorscale="RdYlGn", showscale=True, colorbar=dict(title=target))
    marker.update(size=[10 + 30 * n["samples_ratio"] ** 0.5 for n in nodes],
                  symbol=["square" if n["is_leaf"] else "circle" for n in nodes],
                  line=dict(color="black", width=1))
    fig.add_trace(go.Scatter(
        x=[x[n["node"]] for n in nodes], y=[y[n["node"]] for n in nodes], mode="markers+text",
        marker=marker, text=texts, textposition=["bottom center" if n["is_leaf"] else "top center" for n in nodes],
        textfont=dict(size=10), hovertext=hovers, hoverinfo="text", name="ノード（○分岐／□葉）"))

    if problem_type == "clf":  # 分類のクラスの色の凡例
        palette = pc.qualitative.Plotly
        for k, c in enumerate(classes):
            fig.add_trace(go.Scatter(x=[None], y=[None], mode="markers", name=f"{target} = {c}",
                                     marker=dict(color=palette[k % len(palette)], size=12, symbol="square")))

    """パスの強調（1本の線のデータを、プルダウンで差し替える）"""
    hl_index = len(fig.data)
    fig.add_trace(go.Scatter(x=[], y=[], mode="lines+markers", line=dict(color="royalblue", width=6),
                             marker=dict(size=8, color="royalblue"), opacity=0.6, name="選んだパス", hoverinfo="skip"))

    def _path_annotation(text: str) -> List[Dict[str, Any]]:
        return [dict(text=text, xref="paper", yref="paper", x=0.0, y=1.0, xanchor="left", yanchor="top",
                     align="left", showarrow=False, bgcolor="rgba(255,255,255,0.85)", bordercolor="royalblue",
                     font=dict(size=11))] if text else []

    buttons = [dict(label="（パスを選ぶ）", method="update", args=[{"x": [[]], "y": [[]]}, {"annotations": []}, [hl_index]])]
    shown = paths[:max_paths]
    for p in shown:
        chain = [s["node"] for s in p["path"]] + [p["leaf_node"]]
        pred  = p.get("prediction_rounded", p.get("prediction"))
        conds = "<br>".join(f"{k + 1}. {s['condition']}" for k, s in enumerate(p["path"])) or "（根が葉）"
        text  = f"<b>path {p['path_no']}：{target} = {pred}</b>  （samples {p['samples']}, {p['samples_ratio']:.1%}）<br>{conds}"
        buttons.append(dict(label=f"path {p['path_no']}：{pred}（n={p['samples']}）", method="update",
                            args=[{"x": [[x[i] for i in chain]], "y": [[y[i] for i in chain]]}, {"annotations": _path_annotation(text)}, [hl_index]]))
    if len(paths) > len(shown):
        utl.log(f"パスが {len(paths)} 本あるため、プルダウンには先頭の {len(shown)} 本（prediction の小さい順）だけを並べます", MODULE_NAME)

    """タイトル・レイアウト"""
    score = train.get("score", {}).get("test", {})
    score_txt = (f"test R2={score['r2']:.3f}" if "r2" in score else f"test accuracy={score['accuracy']:.3f}" if "accuracy" in score else "")
    title = (f"{target}（{'回帰' if problem_type == 'rgr' else '分類'}）  ノード {detail.get('n_nodes')} / 葉 {detail.get('n_leaves')} / "
             f"深さ {detail.get('depth')}  {score_txt}<br><sup>左＝true（実線）・右＝false（点線）、○分岐・□葉、大きさ＝件数、"
             f"色＝{'予測値' if problem_type == 'rgr' else '予測のクラス'}。プルダウンでパスを強調</sup>")
    depth = int(detail.get("depth") or max(n["depth"] for n in nodes))
    fig.update_layout(
        title=dict(text=title, x=0.5, xanchor="center"),
        xaxis=dict(visible=False), yaxis=dict(visible=False, range=[-depth - 0.7, 0.6]),
        plot_bgcolor="white", height=max(600, 140 * (depth + 1)), margin=dict(t=110, l=20, r=20, b=40),
        legend=dict(orientation="h", y=-0.02),
        updatemenus=[dict(buttons=buttons, direction="down", x=1.0, xanchor="right", y=1.12, yanchor="top", showactive=True)],
    )
    return fig


########################################
# 保存・表示
########################################
def save_figure(fig: go.Figure, out_html: str, show: bool = False) -> str:
    """HTML に保存する（plotly を同梱）。show=True ならその場でも表示する"""
    out_dir = os.path.dirname(out_html)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    fig.write_html(out_html, include_plotlyjs=True)
    utl.log(f"木の図を保存: {out_html}", MODULE_NAME)
    if show:
        fig.show()
    return out_html


########################################
# Entry Point
########################################
def main(json_path: str, out: Optional[str] = None, show: bool = False, label_max_depth: int = 4, max_paths: int = 200) -> str:
    """
    JSON を読み、木の図を作って HTML に保存する（runner からも呼べる）
    out を省略すると、JSON と同じ場所に同じ名前で拡張子だけ .html にして保存する
    Returns: 保存した HTML のパス
    """
    utl.log(f"可視化開始: {json_path}", MODULE_NAME)
    model = load_model_json(json_path)
    fig   = build_figure(model, label_max_depth=label_max_depth, max_paths=max_paths)
    out   = out or os.path.splitext(json_path)[0] + ".html"
    save_figure(fig, out, show=show)
    utl.log("可視化完了", MODULE_NAME)
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="決定木の JSON（tri_s21_learn_sv_dtree の出力）を、plotly で木の図（HTML）にする")
    ap.add_argument("json_path", help="決定木の JSON（[dataset_title]_sv_DTree_v2.json）")
    ap.add_argument("--out", default=None, help="保存先の HTML。省略時は JSON と同じ場所・同じ名前で .html")
    ap.add_argument("--show", action="store_true", help="保存に加えて、その場で表示する（ブラウザ等の表示環境が必要）")
    ap.add_argument("--label-max-depth", type=int, default=4, help="この深さまでのノードに文字を書く（より深いノードはマウスを重ねたときだけ）。既定 4")
    ap.add_argument("--max-paths", type=int, default=200, help="プルダウンに並べるパスの最大数（prediction の小さい順）。既定 200")
    args = ap.parse_args()
    main(args.json_path, out=args.out, show=args.show, label_max_depth=args.label_max_depth, max_paths=args.max_paths)
