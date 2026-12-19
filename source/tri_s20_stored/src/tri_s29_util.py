# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Stored Common Utility
# Ver: 01.l.20261215    By: IWATA,Y.'s Agent AI
# Mod: 出力の名前・データセットの情報の共通部品 read_dataset_info / check_no_old_title / out_name / skip_if_exists / save_col_def を追加
# Ver: 01.k.20261212    By: IWATA,Y.'s Agent AI
# Mod: JSON の誤りの場所が分かるように read_json_safely / load_setting / require_keys を追加
########################################
Stored 領域の各モジュールが共通で使う、ファイル読込み・キャッシュ・データ確認の部品集

主要関数:
read_segment_csv_dir                    # Stream が保存したセグメントの CSV 群を読み、1つの DataFrame にまとめる。
load_or_create_cache                    # 重い読込みの結果をファイルに保存し、2回目以降はそこから読む（pyarrow があれば parquet、無ければ pickle）。
load_or_create_pickle / load_or_create_parquet  # 同上（形式を固定する版）。
read_csv_all_rows                       # 区切りテキストを、文字コードを順に試しながら読む。
check_df                                # 列ごとの型・値の範囲・ユニーク数を確かめる。
check_col_def_role                      # col_def の role が key / numeric / categorical のどれかかを確かめる。
log                                     # ログを出力する。
read_json_safely                        # JSON を、文字コードを順に試して読む。書式の誤りは行・列・その行の中身を付けて報告する。
load_setting                            # 設定ファイル（tri_s20_setting.json など）を読む（read_json_safely ＋ ファイルの有無・utf-8 以外の警告）。
require_keys                            # 必須のキーがあるかを確かめ、無ければどこに何が無いかを報告する。
read_dataset_info                       # 設定の dataset_title / dataset_module / dataset_comment を確かめて取り出す。
check_no_old_title                      # 学習ごとの title（使わなくなったキー）が残っていないかを確かめる。
out_name                                # 出力の名前 [dataset_title]_[モジュール]_[種別](_[詳細]).[拡張子] を作る。
skip_if_exists                          # 出力のファイルが既にあれば、ログを出して True を返す（作らずに飛ばすため）。
save_col_def                            # 列定義を、dataset_info を付けて [dataset_title]_data_ColDef.json に保存する（あれば飛ばす）。

位置づけ: Stream 本体のモジュール（supervise_base・tri_s19_util 等）には依存しない、Stored 用の共通部品。
設計意図: Stream が保存したセグメントの CSV（5行のヘッダー）をそのまま学習・分析のデータにできるようにする。ファイル数の多い読込みはキャッシュし、分析を繰り返すときの待ち時間を減らす。
"""
MODULE_NAME = "UTIL"

"""standard library"""
import csv
import glob
import importlib.util
import json
import os
import pickle
from   datetime import datetime as dt
from   typing   import Any, Callable, Dict, List, Optional, Sequence, Tuple

"""external library"""
import pandas as pd
try: import pyarrow # 名前は使わないが、save_parquet / load_parquet（pandas の to_parquet / read_parquet）のエンジンなので消さない（入っていなくても止めない）
except ImportError: pass
_HAS_PYARROW = importlib.util.find_spec("pyarrow") is not None  # load_or_create_cache が、キャッシュの形式（parquet / pickle）を選ぶのに使う


def log(msg: str, src: str = "UTIL") -> None:
    ts = dt.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    print(f"{ts}  [{src}]  {msg}")


_JSON_ENCODINGS    = ("utf-8-sig", "cp932", "euc-jp")
_JSON_ERR_LINE_MAX = 200   # 書式の誤りの報告で表示する、該当行の最大の文字数（長い行は誤りの位置の前後を切り出す）


def read_json_safely(filepath: str) -> Tuple[Any, str]:
    """
    JSON を読む（Stream の tri_s00_supervise_base.read_json_safely と同じ動き）
    1. 文字コードの判定: utf-8-sig → cp932 → euc-jp の順に、テキストとして読めるかだけを試す
    2. JSON の解析: 読めた文字コードで解析する。書式の誤りは別の文字コードで読み直さず、行・列・該当行を付けて報告する
    Mod: 2026.12.12    By: IWATA,Y.'s Agent AI（新規）
    Returns: (内容, 使用した文字コード)
    Raises : FileNotFoundError（ファイルが無い）/ ValueError（文字コードが合わない・書式の誤り）
    """
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"ファイルが見つかりません: {filepath}")

    text, used_enc, error = None, None, None
    for enc in _JSON_ENCODINGS:
        try:
            with open(filepath, mode="r", encoding=enc) as f:
                text = f.read()
            used_enc = enc
            break
        except UnicodeDecodeError as e:
            error = e
    if used_enc is None:
        raise ValueError(f"文字コードが合いません（{', '.join(_JSON_ENCODINGS)} のどれでも読めません）: {filepath}") from error

    try:
        return json.loads(text), used_enc
    except json.JSONDecodeError as e:
        lines = text.splitlines()
        line_ = lines[e.lineno - 1] if 0 < e.lineno <= len(lines) else ""
        if len(line_) > _JSON_ERR_LINE_MAX:
            start = max(0, e.colno - 1 - _JSON_ERR_LINE_MAX // 2)
            end   = start + _JSON_ERR_LINE_MAX
            line_ = ("..." if start > 0 else "") + line_[start:end] + ("..." if end < len(line_) else "")
        raise ValueError(
            f"Invalid JSON format: {e.msg} (line {e.lineno}, column {e.colno})  file={filepath}  encoding={used_enc}\n"
            f"    line {e.lineno}: {line_.strip()}") from e


def load_setting(path: str, label: str = "tri_s20_setting.json") -> Dict[str, Any]:
    """
    設定ファイルを読む。おかしければ理由の分かる例外を出す（止めない。止めるかどうかは呼んだ側の runner が決める）
    Mod: 2026.12.12    By: IWATA,Y.'s Agent AI（新規）
    Returns: 設定の dict（## で始まるキーもそのまま）
    Raises : FileNotFoundError（ファイルが無い）/ ValueError（文字コード・書式の誤り、いちばん外側が { } でない）
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"設定ファイル（{label}）が見つかりません: {path}")
    data, used_enc = read_json_safely(path)
    if not isinstance(data, dict):
        raise ValueError(f"{label} のいちばん外側は {{ }}（キーと値の組）にしてください: {path}")
    if used_enc != "utf-8-sig":
        log(f"WARNING  {label} を {used_enc} で読みました。UTF-8 で保存してください: {path}", MODULE_NAME)
    return data


def require_keys(d: Any, keys: Sequence[str], where: str) -> None:
    """
    d（dict）に keys がすべてあるかを確かめる
    Mod: 2026.12.12    By: IWATA,Y.'s Agent AI（新規）
    Raises: ValueError（「{where} に {キー} がありません」。d が dict でないときも、その旨を出す）
    """
    if not isinstance(d, dict):
        raise ValueError(f"{where} は {{ }}（キーと値の組）にしてください（今の値: {d!r}）")
    missing = [k for k in keys if k not in d]
    if missing:
        raise ValueError(f"{where} に {', '.join(missing)} がありません")
    return None


def save_json(
        dic_: dict,
        file_: str = r'./dict.json',
        enc_: str = "utf-8-sig"
    ) -> None:
    """dictをjson形式のテキストで保存"""
    def convert(o):
        if isinstance(o, (list, tuple)): return list(o)
        if isinstance(o, dict):          return o
        if hasattr(o, "item"):           return o.item()
        return None

    # 保存先ディレクトリが無ければ作成
    dir_ = os.path.dirname(file_)
    if dir_:
        os.makedirs(dir_, exist_ok=True)
    
    with open(file_, "w", encoding=enc_) as f:
        json.dump(dic_, f, ensure_ascii=False, separators=(',', ':'), indent=2, default=convert)
    
    return None


########################################
# ヘッダー行の正規化
########################################

def _sanitize_header_row(header_row: List[str]) -> List[str]:
    """
    列名が空文字列、または既に出現済み（重複）の場合、"column_{列位置}" を自動的に割り当てる
    （列位置は0始点。最初に出現した名前はそのまま使い、2回目以降の重複だけ置き換える）。
    """
    seen: set = set()
    result: List[str] = []
    n_renamed = 0
    for idx, name in enumerate(header_row):
        name = (name or "").strip()
        if not name or name in seen:
            name = f"column_{idx}"
            n_renamed += 1
        seen.add(name)
        result.append(name)

    if n_renamed > 0:
        log(f"WARNING  列名が空または重複していたため、{n_renamed}列を自動採番しました "
             f"(column_連番): {result}")

    return result


########################################
# セーフティ・エンコード CSV 読込み
########################################

def read_csv_all_rows(
    file_path: str,
    delimiter: str = ",",
    encodings: Sequence[str] = ("utf-8-sig", "cp932", "euc-jp"),
) -> Tuple[List[List[str]], str]:
    """
    区切りテキスト(CSV/TSV等)を標準ライブラリのみでセーフティ・エンコード読込みする
    （Stream の tri_s19_util の parse_delimited_text と同じ考え方。空行は除外する）。
    base.py に依存しないスタンドアロン実装のため、学習スクリプトから直接呼べる。

    戻り値:
        all_rows      : 全行（ヘッダー行も含む）のリスト
        used_encoding : 実際に読込みに使用したエンコード名
    ファイル不存在・全エンコード候補で読込み失敗した場合は例外を投げる
    （FileNotFoundError / ValueError。呼び出し側で対応すること）。
    """
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"Text File Not Found: {file_path}")

    all_rows, used_encoding, error = [], "", None
    for enc in encodings:
        try:
            with open(file_path, mode="r", encoding=enc, newline="") as f:
                reader   = csv.reader(f, delimiter=delimiter)
                all_rows = [row for row in reader if row]  # 空行除外
            used_encoding = enc
            break
        except (UnicodeDecodeError, csv.Error) as e:
            error = e
            continue
    else:
        raise ValueError(f"Encode NOT Match in {list(encodings)} or Invalid Format: {file_path}") from error

    return all_rows, used_encoding


########################################
# ファイル列挙
########################################

def list_files(
    dir_: str,
    pfx_sfx: Tuple[List[str], List[str]] = ([""], [".csv"]),
    search_subdir: bool = False,
) -> List[str]:
    """dir_ 内のファイルを、前方一致・後方一致でフィルタして列挙する（名前順）"""
    prefixes = tuple(pfx_sfx[0]) if pfx_sfx and pfx_sfx[0] else ("",)
    suffixes = tuple(pfx_sfx[1]) if pfx_sfx and pfx_sfx[1] else ("",)

    pattern    = os.path.join(dir_, "**" if search_subdir else "", "*")
    all_files  = glob.glob(pattern, recursive=search_subdir)

    result = [
        f for f in all_files
        if os.path.isfile(f)
        and os.path.basename(f).startswith(prefixes)
        and os.path.basename(f).endswith(suffixes)
    ]
    return sorted(result)


########################################
# セグメントCSV群 → DataFrame 結合
########################################

def read_segment_csv_dir(
    data_dir      : str,
    pfx_sfx       : Tuple[List[str], List[str]] = ([""], [".csv"]),
    search_subdir : bool = False,
    encodings     : Sequence[str] = ("utf-8-sig", "cp932", "euc-jp"),
    data_start_row: int = 5,
    header_row_idx: int = 0,
    seg_id_col    : str = "seg_id",
    seg_index_col : str = "seg_index",
) -> Tuple[pd.DataFrame, List[str]]:
    """
    TriEdgeの act_csv.py（a_save_seg_trigger）が保存したセグメントCSV群
    （1ファイル=1セグメント、5行ヘッダー形式。デフォルト data_start_row=5 はこれに対応）、
    または同様の「ヘッダー数行＋データ本体」形式のCSV群を読込み、1つのDataFrameに結合する。
    read_csv_all_rows のセーフティ・エンコード機構を使うため、find_text_csv.py と
    同じ複数候補（utf-8-sig→cp932→euc-jp）を順に試す
    （単一エンコード固定だった頃より頑健。1ファイルの読込みに失敗しても、その1件をスキップして継続する）。

    列名は header_row_idx で指定した行（0始点）をそのまま使う。
    TriEdgeの act_csv.py 出力では列名は0行目（デフォルト）にあるが、他のロガー等が出力する
    CSV（例: メタ情報行が0行目、実際の列名は3行目、といった構成）では header_row_idx で
    明示的にずらす必要がある。ヘッダー行の列数とデータ行の列数が一致しない場合は、
    設定ミスの可能性が高いとみなして分かりやすいエラーメッセージで停止する
    （device_key_to_add で列が追加されている場合でも、col_def由来の列数とズレて
      誤った列名を割り当ててしまう事故を防ぐ）。
    数値として解釈できる列は自動的に数値型に変換する（pandas.read_csv の自動型推論相当）。
    列名が空文字列・重複している場合は "column_{列位置}" を自動採番する（_sanitize_header_row）。

    seg_index（波形内での位置）・seg_id（セグメント識別子）は、実データに既に同名の列があれば
    そのまま使う。無い場合のみ、ファイル内の行番号・ファイル名から合成する。

    戻り値:
        df_merge   : 結合済みDataFrame（seg_id/seg_index が自動付与された場合は先頭に入る）
        header_row : ファイル自身のヘッダー行（正規化済み、seg_id/seg_index付与前の元の並び）。
                     複数ファイルで列構成が異なる場合は ValueError（列インデックス指定が
                     ファイルによって意味が変わってしまうと危険なため、これは許容しない）
    """
    files = list_files(data_dir, pfx_sfx, search_subdir)
    log(f"対象ファイル数={len(files)}  data_dir={data_dir}  pfx_sfx={pfx_sfx}")

    dfs: List[pd.DataFrame] = []
    ref_header_row: Optional[List[str]] = None

    for f_path in files:
        try:
            all_rows, used_encoding = read_csv_all_rows(f_path, delimiter=",", encodings=encodings)
        except (FileNotFoundError, ValueError) as e:
            log(f"WARNING  ファイル読込み失敗: {f_path}  {e}")
            continue

        if len(all_rows) <= header_row_idx:
            log(f"WARNING  ヘッダー行(header_row_idx={header_row_idx})が存在しません。"
                 f"スキップします: {f_path}  (総行数={len(all_rows)})")
            continue

        header_row = _sanitize_header_row(all_rows[header_row_idx])
        data_rows  = all_rows[data_start_row:]
        if not data_rows:
            continue

        # ヘッダー行とデータ行の列数不一致は、header_row_idx/data_start_row の設定ミスの
        # 可能性が高い。pandasの分かりにくいAssertionErrorに落ちる前に検知して知らせる。
        n_head = len(header_row)
        n_data = len(data_rows[0])
        if n_head != n_data:
            raise ValueError(
                f"ヘッダー行(header_row_idx={header_row_idx})の列数={n_head} と "
                f"データ行(data_start_row={data_start_row})の列数={n_data} が一致しません: {f_path}\n"
                f"  header_row={header_row}\n"
                f"  設定ファイルの header_row_idx / data_start_row が、このCSVの実際の行構成と"
                f"合っているか確認してください。")

        # 列インデックス指定（val_to_judge_idx 等）が全ファイルで同じ意味になるよう、
        # ヘッダー構成がファイル間で一致していることを検証する
        if ref_header_row is None:
            ref_header_row = header_row
        elif header_row != ref_header_row:
            raise ValueError(
                f"ファイル間でヘッダー構成が一致しません（列インデックス指定の前提が崩れます）: {f_path}\n"
                f"  基準ヘッダー ={ref_header_row}\n"
                f"  このファイル ={header_row}")

        df = pd.DataFrame(data_rows, columns=header_row)

        # 数値として解釈できる列は数値型に変換する（read_csv の自動型推論相当）
        for col in df.columns:
            try:
                df[col] = pd.to_numeric(df[col])
            except (ValueError, TypeError):
                pass  # 数値化できない列（文字列列）はそのまま

        if seg_index_col not in df.columns:
            df.insert(0, seg_index_col, range(len(df)))
        if seg_id_col not in df.columns:
            df.insert(0, seg_id_col, os.path.splitext(os.path.basename(f_path))[0])

        dfs.append(df)

    if not dfs:
        raise ValueError(f"有効な学習データが1件もありません（data_dir={data_dir}）")

    df_merge = pd.concat(dfs, ignore_index=True)
    log(f"結合後の総行数={len(df_merge)}  セグメント数={df_merge[seg_id_col].nunique()}")
    return df_merge, ref_header_row


########################################
# Pickle 保存・読込み
########################################

def save_pickle(obj: Any, file_: str) -> str:
    """
    objをpickle形式で保存する
    Mod: 2026.08.15    By: IWATA,Y.（AnalyzeFunctionsDT.py の SAVE_PICKLE を移植。
         保存先ディレクトリが無ければ作成する）
    """
    dir_ = os.path.dirname(file_)
    if dir_:
        os.makedirs(dir_, exist_ok=True)

    with open(file_, "wb") as f:
        pickle.dump(obj, f)
    log(f"Pickle保存: {file_}")

    return file_


def load_pickle(file_: str) -> Any:
    """
    pickleファイルをロードする
    Mod: 2026.08.15    By: IWATA,Y.（AnalyzeFunctionsDT.py の LOAD_PICKLE を移植。
         元実装は FORCE フラグでキャッシュ無視・None返却に対応していたが、本関数は
         単純化して「読込み専用」とした。ファイルが無ければ FileNotFoundError を投げる
         ので、キャッシュの有無判定は呼び出し側（または load_or_create_pickle）で行う）
    """
    if not os.path.exists(file_):
        raise FileNotFoundError(f"Pickle File Not Found: {file_}")

    with open(file_, "rb") as f:
        obj = pickle.load(f)
    log(f"Pickle読込み: {file_}")

    return obj


def load_or_create_pickle(pickle_path: str, loader: Callable[[], Any]) -> Any:
    """
    pickle_path が存在すればそれをロードして返す（重い読込み・前処理をスキップする簡易キャッシュ）。
    存在しなければ loader() を呼び出して元データを読込み、その結果を pickle_path に保存してから返す。
    Mod: 2026.08.15    By: IWATA,Y.（AnalyzeFunctionsDT.py の SAVE_PICKLE/LOAD_PICKLE を
         「キャッシュがあれば使う、無ければ作って保存する」という1回の呼び出しにまとめた版。
         元の LOAD_PICKLE(FORCE, PKLFL) の FORCE引数（強制再読込み）に相当する動作が
         必要な場合は、呼び出し側で先に pickle_path を削除するか、本関数を使わず
         save_pickle/load_pickle を直接呼び分けること）

    Args:
        pickle_path (str): キャッシュ先の .pickle ファイルパス
        loader (Callable[[], Any]): pickle_path が存在しない場合に呼び出す、
            元データを読み込んで返す関数（引数なし）。
            例: lambda: pd.read_csv(csv_path) / lambda: read_segment_csv_dir(data_dir)
    Returns:
        Any: pickle_path から読み込んだ、または loader() が返したオブジェクト
    """
    if os.path.exists(pickle_path):
        return load_pickle(pickle_path)

    obj = loader()
    save_pickle(obj, pickle_path)

    return obj


########################################
# Parquet 保存・読込み
########################################

def save_parquet(df: pd.DataFrame, file_: str) -> str:
    """
    DataFrameをparquet形式で保存する（save_pickle と同じインターフェース）
    保存先ディレクトリが無ければ作成する
    """
    dir_ = os.path.dirname(file_)
    if dir_:
        os.makedirs(dir_, exist_ok=True)

    df.to_parquet(file_, index=False)
    log(f"Parquet保存: {file_}")

    return file_


def load_parquet(file_: str) -> pd.DataFrame:
    """
    parquetファイルをDataFrameとして読込む（load_pickle と同じインターフェース）
    ファイルが無ければ FileNotFoundError を投げる
    """
    if not os.path.exists(file_):
        raise FileNotFoundError(f"Parquet File Not Found: {file_}")

    df = pd.read_parquet(file_)
    log(f"Parquet読込み: {file_}")

    return df


def load_or_create_parquet(parquet_path: str, loader: Callable[[], pd.DataFrame]) -> pd.DataFrame:
    """
    parquet_path が存在すればそれをロードして返す（重い読込み・前処理をスキップする簡易キャッシュ）。
    存在しなければ loader() を呼び出してDataFrameを読込み、parquet_path に保存してから返す
    （load_or_create_pickle と同じキャッシュパターン。DataFrameに特化した版）。
    """
    if os.path.exists(parquet_path):
        return load_parquet(parquet_path)

    df = loader()
    save_parquet(df, parquet_path)

    return df


def load_or_create_cache(path_stem: str, loader: Callable[[], pd.DataFrame]) -> pd.DataFrame:
    """
    DataFrame のキャッシュ。pyarrow があれば parquet、無ければ pickle で保存する（標準ライブラリだけでも動く）
    Mod: 2026.11.18    By: IWATA,Y.'s Agent AI

    path_stem は拡張子なしのパス（例: load_pp/cache/<データ名>_raw）。読む順番は、
    ① pyarrow があり .parquet があればそれ、② .pickle があればそれ、③ どちらも無ければ loader() を呼んで保存する。
    キャッシュを読めなかったとき（壊れている、pandas のバージョンが違う等）は、警告を出して③と同じく作り直す。
    """
    parquet_path, pickle_path = path_stem + ".parquet", path_stem + ".pickle"
    try:
        if _HAS_PYARROW and os.path.exists(parquet_path):
            return load_parquet(parquet_path)
        if os.path.exists(pickle_path):
            return load_pickle(pickle_path)
    except Exception as e:
        log(f"WARNING  キャッシュを読めなかったため、取り直して作り直します: {e}")

    df = loader()
    if _HAS_PYARROW:
        save_parquet(df, parquet_path)
    else:
        save_pickle(df, pickle_path)

    return df


########################################
# Dataset info / Output name（出力の名前は [dataset_title]_[モジュール]_[種別](_[詳細]).[拡張子] にそろえる）
# Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
########################################
_LOAD_PP_DIR      = os.path.join(os.path.dirname(os.path.abspath(__file__)), "load_pp")
_BAD_NAME_CHARS   = '/\\:*?"<>|'   # ファイル名に使えない文字
OUT_MODULES       = ("data", "eda", "us", "sv", "model")  # 名前のモジュールの位置に書く語


def read_dataset_info(setting: Dict[str, Any], label: str, need_module: bool = True) -> Dict[str, str]:
    """
    設定の dataset_title / dataset_module / dataset_comment を確かめて、dataset_info（dict）にして返す
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
      dataset_title  : 出力の名前の先頭（自由に付けられる。ファイル名に使えない文字は不可）
      dataset_module : load_pp のモジュールのファイル名（.py まで書く。例: sin_wave.py）。need_module=False なら確かめない
      dataset_comment: データセットのコメント（省略時は空）
    Raises: ValueError（古いキー TITLE が残っている・値がおかしい・モジュールが無い）
    """
    if "TITLE" in setting:
        raise ValueError(f"{label} の TITLE は使わなくなりました。dataset_title（出力の名前の先頭）と "
                         f"dataset_module（load_pp のモジュール。例: sin_wave.py）に書き換えてください")
    require_keys(setting, ["dataset_title"] + (["dataset_module"] if need_module else []), label)
    title = setting["dataset_title"]
    if not isinstance(title, str) or not title.strip():
        raise ValueError(f"{label} の dataset_title を文字列で書いてください（今の値: {title!r}）")
    bad = sorted({c for c in title if c in _BAD_NAME_CHARS})
    if bad:
        raise ValueError(f"{label} の dataset_title に、ファイル名に使えない文字 {' '.join(bad)} があります（今の値: {title!r}）")
    comment = setting.get("dataset_comment", "")
    if not isinstance(comment, str):
        raise ValueError(f"{label} の dataset_comment を文字列で書いてください（今の値: {comment!r}）")
    module = setting.get("dataset_module", "")
    if need_module:
        if not (isinstance(module, str) and module.endswith(".py") and os.path.isfile(os.path.join(_LOAD_PP_DIR, module))):
            raise ValueError(f"{label} の dataset_module のモジュールがありません: load_pp/{module}"
                             f"（load_pp のファイル名を .py まで書いてください。例: sin_wave.py）")
    return {"dataset_title": title, "dataset_module": module, "dataset_comment": comment}


def check_no_old_title(config: Dict[str, Any], where: str) -> None:
    """
    学習ごとの title（使わなくなったキー）が残っていれば止める
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
    """
    if isinstance(config, dict) and "title" in config:
        raise ValueError(f"{where} の title は使わなくなりました（出力の名前は dataset_title で決まります）。title を消してください")
    return None


def out_name(title: str, module: str, kind: str, detail: Optional[str] = None, ext: str = "") -> str:
    """
    出力のファイル名 [title]_[module]_[kind](_[detail])[ext] を返す（ext は ".json" のように「.」から書く。フォルダ名なら空）
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
    """
    if module not in OUT_MODULES:
        raise ValueError(f"out_name の module は {list(OUT_MODULES)} のどれかにしてください（今の値: {module!r}）")
    return f"{title}_{module}_{kind}" + (f"_{detail}" if detail else "") + ext


def skip_if_exists(path: str, src: str = "UTIL") -> bool:
    """
    出力のファイル（またはフォルダ）が既にあれば、ログを出して True を返す（古くても作り直さない）
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規）
    """
    if os.path.exists(path):
        log(f"SKIP  あるので作らずに飛ばします: {path}（作り直すときは、ファイルを消すか dataset_title を変えてください）", src)
        return True
    return False


def save_col_def(col_def: Dict[str, Any], dataset_info: Dict[str, str], outdir: str, src: str = "UTIL", detail: Optional[str] = None) -> str:
    """
    列定義を {"dataset_info": {...}, "col_def": {...}} の形で [dataset_title]_data_ColDef(_[detail]).json に保存する（あれば飛ばす）
    detail: 波形のデータ（load_wave_data*）の列定義は "wave" にし、表のデータ（load_data*）の列定義と別のファイルにする
    Mod: 2026.12.15    By: IWATA,Y.'s Agent AI（新規。各 runner の load から呼ぶ）
    Returns: 保存先のパス
    """
    path = os.path.join(outdir, out_name(dataset_info["dataset_title"], "data", "ColDef", detail, ".json"))
    if not skip_if_exists(path, src):
        save_json({"dataset_info": dataset_info, "col_def": col_def}, path)
    return path


########################################
# check_col_def_role
########################################
COL_DEF_ROLES: Tuple[str, ...] = ("key", "numeric", "categorical")   # col_def の3番目（role）に書ける値


def check_col_def_role(col_def: Dict[str, Any]) -> None:
    """
    col_def の role（3番目の値）が key / numeric / categorical のどれかかを確かめ、違う列があれば止める
    （知らない role の列は、質的変数・量的変数のどちらにも入らず、黙って分析の対象から外れてしまうため）
    旧来の語（numetory / category）は読み替えない。列定義を直してから実行する
    Mod: 2026.11.30    By: IWATA,Y.'s Agent AI（新規）

    Raises:
        ValueError: role が key / numeric / categorical 以外の列がある（列番号・列名・値・使える値を示す）
    """
    bad = []
    for k in sorted(col_def.keys(), key=lambda s: int(s) if str(s).isdigit() else str(s)):
        entry = col_def[k]
        role = entry[2] if len(entry) > 2 else None
        if role not in COL_DEF_ROLES:
            bad.append(f"[{k}] {entry[0] if entry else ''}: {role!r}")
    if bad:
        raise ValueError(
            f"col_def の role（3番目の値）は {' / '.join(COL_DEF_ROLES)} のどれかにしてください。"
            f"違う列: {', '.join(bad)}")


########################################
# check_df
########################################
def check_df(df: pd.DataFrame, col_def: Dict[str, Any]) -> pd.DataFrame:
    """
    列ごとの概要（型・値の範囲・ユニーク値件数）を算出する
    Mod: 2026.07.19    By: IWATA,Y.（AnalyzeFunctionsDT.py の CHK_DF を移植）
    """
    rows = []
    col_names_ordered = [col_def[str(i)][0] for i in range(len(col_def))]

    for name in col_names_ordered:
        if name not in df.columns:
            continue
        srs = df[name]
        n_unique = int(srs.nunique(dropna=True))
        unq_sorted = srs.dropna().sort_values().unique()

        if pd.api.types.is_numeric_dtype(srs):
            vmin, vmax = srs.min(), srs.max()
        else:
            vmin = unq_sorted[0] if len(unq_sorted) else None
            vmax = unq_sorted[-1] if len(unq_sorted) else None

        rows.append({
            "col_name": name,
            "dtype": str(srs.dtype),
            "count": int(srs.count()),
            "miss_num": int(srs.isnull().sum()),
            "n_unique": n_unique,
            "min": vmin,
            "max": vmax,
        })

    return pd.DataFrame(rows)


########################################
# Entry Point（単体テスト）
########################################
if __name__ == "__main__":
    import tempfile

    log("=== Parquet 単体テスト 開始 ===", "TEST")

    with tempfile.TemporaryDirectory() as tmp_dir:
        parquet_path = os.path.join(tmp_dir, "test.parquet")

        df_orig = pd.DataFrame({
            "col_a": [1, 2, 3],
            "col_b": [0.1, 0.2, 0.3],
            "col_c": ["x", "y", "z"],
        })

        # save_parquet / load_parquet 往復テスト
        save_parquet(df_orig, parquet_path)
        df_loaded = load_parquet(parquet_path)
        assert df_orig.equals(df_loaded), "往復テスト NG"
        log("save_parquet / load_parquet 往復: OK", "TEST")

        # load_or_create_parquet — キャッシュあり（loader が呼ばれないことを確認）
        call_count = {"n": 0}
        def _loader() -> pd.DataFrame:
            call_count["n"] += 1
            return df_orig

        load_or_create_parquet(parquet_path, _loader)
        assert call_count["n"] == 0, "キャッシュあり: loader が呼ばれた（NG）"
        log("load_or_create_parquet（キャッシュあり）: OK", "TEST")

        # load_or_create_parquet — キャッシュなし（loader が呼ばれ、ファイルが作成されることを確認）
        new_path = os.path.join(tmp_dir, "new.parquet")
        load_or_create_parquet(new_path, _loader)
        assert call_count["n"] == 1, "キャッシュなし: loader が呼ばれなかった（NG）"
        assert os.path.exists(new_path), "キャッシュなし: ファイルが作成されなかった（NG）"
        log("load_or_create_parquet（キャッシュなし）: OK", "TEST")

        # load_parquet — ファイルなし → FileNotFoundError
        try:
            load_parquet(os.path.join(tmp_dir, "nonexistent.parquet"))
            assert False, "FileNotFoundError が発生しなかった（NG）"
        except FileNotFoundError:
            log("load_parquet（ファイルなし）→ FileNotFoundError: OK", "TEST")

    log("=== Parquet 単体テスト 全件 OK ===", "TEST")
