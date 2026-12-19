# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Act Trigger Module [SQLite Store]
# Ver: 03.a.20261218    By: IWATA,Y.'s Agent AI
# Mod: PostgreSQL の Act にそろえた。a_store_seg_trigger → a_insert_to_sqlite_trigger、a_store_stats_trigger → a_calc_stats_to_sqlite_trigger に改名し、
#      upsert_key / hide_col_loc / jsonb_col_loc / utc_to_jst_col_loc / col_custom_value / insert_when_inserted / inserted_at_col /
#      exclude_last_row と既存の表の確かめを入れた（INSERT OR REPLACE はやめた）。死活監視専用の a_upsert_alive_to_sqlite_trigger は削除
########################################
セグメントの値や統計量を、エッジ上の SQLite に蓄積する出口

主要関数:
a_insert_to_sqlite_trigger      # セグメントの行を SQLite に INSERT する（upsert_key を書けば UPSERT）。
a_calc_stats_to_sqlite_trigger  # セグメントの統計量を求め、SQLite に INSERT する（upsert_key を書けば UPSERT）。
_run_store_trigger              # 2つの trigger の共通ループ（保存する内容とテーブルの列だけが異なる）。

位置づけ: 上位の DB が無い・つながらない環境で、エッジ上にデータを貯める。統計量の算出は tri_s10_stream_wave_stat、
          SQLite の共通の処理は tri_s19_sqlite を使う。Operator の通知で SQLite に書くのは tri_s09_notify_sqlite。
設計意図: 設定は PostgreSQL の Act（tri_s12_act_rdb_postgres）と同じ書き方にし、書き先を変えても同じ設定で使えるようにする。
          列の選び方・変換の部品は、pg8000 を読み込まないよう、このファイルに同じものを持つ。
          キー列（upsert_key）を書けば UPSERT し、機器ごと・セグメントごとの最新の値を保てる（死活監視の結果は upsert_key: ["device_key"]）。
前提・制約: PostgreSQL の Act と違うのは、表・場所の設定（db_path / table_name / reset_table）、1行の失敗の扱い（セグメントごとにまとめて書く）、
          接続できないときの扱い（無い）だけ。
"""
MODULE_NAME = "ACT_SQLite"

"""standard library"""
from   datetime import datetime as dt
from   datetime import timedelta, timezone
import json
import os
import queue
import sqlite3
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
    try:
        cur_dir  = os.path.dirname(os.path.abspath(__file__))
        dir_name = os.path.basename(cur_dir)
        if dir_name != 'src':
            raise FileNotFoundError(f".py MUST be in 'src' dir. Current: {dir_name}")

        root_dir = os.path.dirname(cur_dir)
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
from   src.tri_s01_error_if import ErrorIF, SIGNAL_STOP
from   src.tri_s10_stream_wave_stat import init_stats, calc_stats  # Calc Stats（Act 共通。B-9）
import src.tri_s19_sqlite as sqlu                                 # SQLite の共通部品（tri_s09_notify_sqlite と共通）

"""system dir, file"""
system_root = base.get_system_root()
log_file    = base.get_log_path()
work_dir    = base.get_work_dir()

base.output_log(MODULE_NAME, f"system_root={system_root}", log_file)
base.output_log(MODULE_NAME, f"log_file={log_file}", log_file)
if __name__ == '__main__':
    base.output_log(MODULE_NAME, f"work_dir={work_dir}", log_file)


########################################
# 列の選び方・変換（tri_s12_act_rdb_postgres と同じ書き方・省略時の値。部品は SQLite 用にここに持つ）
########################################

# col_def の型 → SQLite の型（jsonb は JSON の文字列）
_DTYPE_TO_SQL: Dict[str, str] = {
    "int"  : "INTEGER",
    "float": "REAL",
    "str"  : "TEXT",
    "time" : "TEXT",
    "jsonb": "TEXT",
}

# 統計の表の先頭の固定列（今までの表と同じ型）
_STATS_FIXED_COLS: List[Tuple[str, str]] = [
    ("seg_id",       "TEXT"),
    ("seg_ts_start", "TEXT"),
    ("seg_ts_end",   "TEXT"),
    ("seg_rows",     "INTEGER"),
]

_COL_LOC_DEFAULTS: Dict[str, List[Any]] = {
    "hide_col_loc"      : ["seg_ind", "seg_ts", "seg_status"],
    "jsonb_col_loc"     : [5],
    "utc_to_jst_col_loc": [4],
}
_JST = timezone(timedelta(hours=9))


def _resolve_col_locs(config: Dict[str, Any], col_def: Dict[int, Any]) -> Tuple[List[int], List[int], List[int]]:
    """
    hide_col_loc / jsonb_col_loc / utc_to_jst_col_loc を読み、行の中の位置（固定4列 + Find の列）に変換して返す（起動時に1回）
    設定は Find と同じ列番号で書き、先頭の固定4列は "seg_id" / "seg_ind" / "seg_ts" / "seg_status" の名前で書く
    既定値は PostgreSQL の Act と同じ（既定値のうち Find の列数を超えるものは使わない）
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s19_rdb_postgres の pg_resolve_col_locs と同じ）
    """
    n_find = len(col_def) - len(base.SEG_HEADER_COLS)
    result = []
    for key, default in _COL_LOC_DEFAULTS.items():
        if key in config:
            result.append(base.resolve_act_cols(config.get(key), col_def, key))
        else:
            result.append([base.resolve_act_col(v, col_def, key) for v in default
                           if isinstance(v, str) or v < n_find])
    return result[0], result[1], result[2]


def _parse_col_custom_value(config: Dict[str, Any], col_def: Dict[int, Any], hide_col_loc: List[int]) -> Dict[int, Dict[str, Any]]:
    """
    col_custom_value（指定した列に、セグメントの値にかかわらず固定値または現在時刻を入れる）を確かめ、登録する列の位置に対応付けて返す
      {"<col>": {"src": "const", "value": 値}} / {"<col>": {"src": "now"}} / {"<col>": {"src": "now", "format": "%Y-%m-%d %H:%M:%S"}}
    範囲外・hide_col_loc に含まれる列・src の誤りは ValueError
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s19_rdb_postgres の pg_parse_col_custom_value と同じ）
    """
    raw = config.get("col_custom_value", None) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"col_custom_value は列番号（Find と同じ列番号）をキーとする辞書（{{\"0\": ...}}）で指定してください: {raw!r}")
    selected_keys = [k for k in col_def.keys() if k not in hide_col_loc]
    result: Dict[int, Dict[str, Any]] = {}
    for key, spec in raw.items():
        _k = str(key).strip()
        if not (_k.isdigit() or _k in base.SEG_HEADER_COLS):
            raise ValueError(
                f"col_custom_value のキーは列番号（Find と同じ列番号）か {list(base.SEG_HEADER_COLS)} で指定してください: {key!r}。"
                f"閉じ括弧 }} の位置を確認してください")
        col = base.resolve_act_col(_k, col_def, f"col_custom_value[{key!r}]")
        if col in hide_col_loc:
            raise ValueError(f"col_custom_value のキー {col} は hide_col_loc に含まれる（登録しない）列です")
        if not isinstance(spec, dict) or spec.get("src") not in ("const", "now"):
            raise ValueError(f"col_custom_value[{key!r}] は {{\"src\": \"const\", \"value\": 値}} または {{\"src\": \"now\"}} で指定してください: {spec!r}")
        if spec["src"] == "const" and "value" not in spec:
            raise ValueError(f"col_custom_value[{key!r}] (const) には value が必要です: {spec!r}")
        if spec["src"] == "now" and "format" in spec:
            if not isinstance(spec["format"], str) or not spec["format"]:
                raise ValueError(f"col_custom_value[{key!r}] (now) の format は書式の文字列で指定してください: {spec!r}")
            dt.now().strftime(spec["format"])  # 書式の誤りを起動時に検出する
        result[selected_keys.index(col)] = spec
    return result


def _add_inserted_at_col(config: Dict[str, Any], cols: List[Tuple[str, str]]) -> bool:
    """
    insert_when_inserted が true なら、書いた時刻の列（列名は inserted_at_col。省略時 uploaded_datetime）を最後に足す
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s12_act_rdb_postgres と同じ）
    """
    if not config.get("insert_when_inserted", False):
        return False
    name = config.get("inserted_at_col", "uploaded_datetime")
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"config['inserted_at_col'] must be a non-empty string. Got: {name!r}")
    name = name.strip()
    if any(c.lower() == name.lower() for c, _ in cols):
        raise ValueError(f"config['inserted_at_col'] {name!r} is already a column of the table")
    cols.append((sqlu.check_name(name, "inserted_at_col"), "TEXT"))
    return True


def _resolve_upsert_key(config: Dict[str, Any], cols: List[Tuple[str, str]]) -> List[str]:
    """
    upsert_key（表の列名のリスト。複数可。文字列1つでもよい）を確かめ、表の列名の書き方で返す（無ければ空 = INSERT）
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s19_rdb_postgres の pg_resolve_upsert_key と同じ）
    """
    raw = config.get("upsert_key")
    if raw is None or raw == []:
        return []
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, list) or not all(isinstance(k, str) and k for k in raw):
        raise ValueError(f"config['upsert_key'] must be a list of column names. Got: {raw!r}")
    names = {c.lower(): c for c, _ in cols}
    keys: List[str] = []
    for k in raw:
        if k.lower() not in names:
            raise ValueError(f"config['upsert_key'] {k!r} is not a column of the table. Columns: {list(names.values())}")
        if names[k.lower()] in keys:
            raise ValueError(f"config['upsert_key'] {k!r} is duplicated")
        keys.append(names[k.lower()])
    return keys


def _prepare_table(conn: sqlite3.Connection, table_name: str, cols: List[Tuple[str, str]], upsert_key: List[str]) -> bool:
    """
    表が無ければ作る（upsert_key の列を主キーにする）。あれば、列の数・名前と、キー列の一意性を確かめる（合わなければ ValueError。表は変えない）
    SQLite は型が緩いため、型は確かめない
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（新規。PostgreSQL の Act の pg_ensure_table / pg_check_schema と同じ考え方）
    Returns: True: 新しく作った / False: すでにあった
    """
    if sqlu.create_table_if_missing(conn, table_name, cols, upsert_key):
        conn.commit()
        return True
    have = [c.lower() for c in sqlu.table_columns(conn, table_name)]
    errors: List[str] = []
    if len(have) != len(cols):
        errors.append(f"列数不一致: 設定={len(cols)}列  DB={len(have)}列")
    missing = [c for c, _ in cols if c.lower() not in have]
    if missing:
        errors.append(f"列が存在しない: {missing}")
    if upsert_key and not sqlu.has_unique_key(conn, table_name, upsert_key):
        errors.append(f"upsert_key {upsert_key} に主キー（PRIMARY KEY）・ユニーク制約（UNIQUE）がありません（UPSERT に必要）")
    if errors:
        raise ValueError(f"テーブルの定義が合いません。テーブルは変更しないため、直すか別の table_name を指定してください。"
                         f"  table={table_name}  errors={errors}")
    return False


########################################
# 共通保存ループ（a_insert_to_sqlite_trigger / a_calc_stats_to_sqlite_trigger の実体）
########################################

def _run_store_trigger(
    mode:       str,  # "seg" または "stats"
    post_queue: queue.Queue,
    col_def:    Dict[int, Any],
    config:     Dict[str, Any],
    stop_event: threading.Event,
) -> None:
    """
    SQLite へ保存する共通ループ。mode で保存内容・テーブルの列だけが変わる
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（PostgreSQL の Act にそろえた：upsert_key / 列の選び方 / 書いた時刻 / exclude_last_row / 表の確かめ）

    [テーブルの列]
        seg  : col_def のうち hide_col_loc を除いた列（jsonb_col_loc の列は JSON の文字列）+ 書いた時刻の列（insert_when_inserted）
        stats: 固定列 seg_id / seg_ts_start / seg_ts_end / seg_rows + out_coldef の列 + 書いた時刻の列
    [書き方]
        upsert_key（表の列名のリスト。複数可）を書けば UPSERT（キー以外の全列を上書き。同じセグメントに同じキーの行が複数あれば後の行）、
        書かなければ INSERT。セグメントごとに1回コミットする（1行でも失敗すると、そのセグメントは書かない）
    [表]
        無ければ作る（upsert_key の列を主キーにする）。既存の表は、列の数・名前とキー列の一意性を確かめ、合わなければ起動時に止まる
        reset_table: true なら起動時に表を消して作り直す
    """
    TRIGGER_NAME = "a_insert_to_sqlite_trigger" if mode == "seg" else "a_calc_stats_to_sqlite_trigger"

    """======== STARTUP ========"""
    conn: Optional[sqlite3.Connection] = None
    try:
        n_col_def = len(col_def)
        col_keys  = [col_def[k][0] for k in sorted(col_def.keys())]
        base.output_log(MODULE_NAME, f"n_col_def={n_col_def}  col_keys={col_keys}  mode={mode}", log_file)

        hide_col_loc: List[int] = []
        jsonb_sel: List[int] = []
        utc_sel: List[int] = []
        custom_map: Dict[int, Dict[str, Any]] = {}
        if mode == "stats":
            """ 統計量マップ """
            stats_ctx  = init_stats(config, col_def, MODULE_NAME, TRIGGER_NAME)
            cols: List[Tuple[str, str]] = list(_STATS_FIXED_COLS)
            for _k, _v in sorted(stats_ctx.out_coldef.items(), key=lambda x: int(x[0])):
                cols.append((str(_v[0]), _DTYPE_TO_SQL.get(str(_v[1]).lower() if len(_v) > 1 else "str", "TEXT")))
        else:
            """ 列の選び方・変換（Find と同じ列番号。先頭の固定4列は "seg_id" 等の名前） """
            hide_col_loc, jsonb_col_loc, utc_to_jst_col_loc = _resolve_col_locs(config, col_def)
            cols = []
            for k in sorted(col_def.keys()):
                if k in hide_col_loc:
                    continue
                if k in jsonb_col_loc:
                    jsonb_sel.append(len(cols))
                if k in utc_to_jst_col_loc:
                    utc_sel.append(len(cols))
                dtype = "jsonb" if k in jsonb_col_loc else (str(col_def[k][1]).lower() if len(col_def[k]) > 1 else "str")
                cols.append((str(col_def[k][0]), _DTYPE_TO_SQL.get(dtype, "TEXT")))
            custom_map = _parse_col_custom_value(config, col_def, hide_col_loc)
            base.output_log(MODULE_NAME, f"hide_col_loc={hide_col_loc}  jsonb_col_loc={jsonb_col_loc}  "
                                         f"utc_to_jst_col_loc={utc_to_jst_col_loc}  (行の中の位置)  col_custom_value={custom_map}", log_file)

        insert_when_inserted = _add_inserted_at_col(config, cols)
        for c, _ in cols:
            sqlu.check_name(c, "column name")
        all_col_names = [c for c, _ in cols]
        upsert_key    = _resolve_upsert_key(config, cols)
        exclude_last_row = bool(config.get("exclude_last_row", True))

        """ テーブル設定 """
        db_path = base.get_absolute_path(str(config.get("db_path", "output/stats.db")))
        table_name = sqlu.check_name(config.get("table_name", "stats" if mode == "stats" else "segments"), "table_name")
        reset_table = bool(config.get("reset_table", False))

        sql_write = (sqlu.upsert_sql(table_name, all_col_names, upsert_key) if upsert_key
                     else sqlu.insert_sql(table_name, all_col_names))
        sql_kind  = "UPSERT" if upsert_key else "INSERT"
        base.output_log(MODULE_NAME, f"{sql_kind} SQL: {sql_write}", log_file)

        """ テーブル初期化 """
        conn = sqlu.open_db(db_path, check_same_thread=False)

        if reset_table:
            conn.execute(f'DROP TABLE IF EXISTS "{table_name}"')
            conn.commit()
            base.output_log(MODULE_NAME,
                f"!!! WARNING !!! Table Reset by config 'reset_table': True  "
                f"table={table_name}  db={db_path}", log_file)

        created = _prepare_table(conn, table_name, cols, upsert_key)

        base.output_log(MODULE_NAME,
            f"{TRIGGER_NAME} db={db_path}  table={table_name}  mode={mode}  {'created' if created else 'checked'}  "
            f"cols({len(all_col_names)})={all_col_names}  upsert_key={upsert_key}  exclude_last_row={exclude_last_row}", log_file)

    except Exception as e:
        ErrorIF.report_exception(e, phase="startup", category="config",
                                 trigger_id=TRIGGER_NAME, log_file=log_file)
        if conn:
            try: conn.close()
            except Exception: pass
        stop_event.set()
        return None

    def _make_rows(segment: List[List[Any]]) -> List[List[Any]]:
        """セグメントの行を、登録する列の並びの値にする（hide・jsonb・UTC→JST・col_custom_value・書いた時刻）"""
        now_ = dt.now()   # col_custom_value・書いた時刻（セグメント内の全行で同じ。この PC の現地時刻）
        rows: List[List[Any]] = []
        for row_val in segment:
            sel = [v for i, v in enumerate(row_val) if i not in hide_col_loc]
            for j in jsonb_sel:
                if j < len(sel):
                    if isinstance(sel[j], (dict, list)):
                        sel[j] = json.dumps(sel[j], ensure_ascii=False)
                    elif sel[j] == "____":
                        sel[j] = None
            for j in utc_sel:
                if j < len(sel) and sel[j] and isinstance(sel[j], str):
                    try:
                        sel[j] = dt.fromisoformat(sel[j].replace("Z", "+00:00")).astimezone(_JST).strftime("%Y-%m-%d %H:%M:%S")
                    except (ValueError, TypeError):
                        pass
            for pos, spec in custom_map.items():
                if spec["src"] == "const":
                    sel[pos] = spec.get("value")
                else:
                    sel[pos] = now_.strftime(spec["format"]) if "format" in spec else now_
            if insert_when_inserted:
                sel.append(now_)
            rows.append([sqlu.to_sqlite_val(v) for v in sel])
        return rows

    """======== LOOP START ========"""
    base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Start Loop...", log_file)
    while True:

        """キュー受信"""
        try:
            segment = post_queue.get(timeout=1.0)

        except queue.Empty:
            if (stop_event.is_set() and
                    post_queue.qsize() == 0 and
                    getattr(post_queue, "unfinished_tasks", 0) == 0):
                break
            continue

        """sentinel → 終了"""
        if segment is None:
            post_queue.task_done()
            break

        """セグメント処理"""
        try:
            if not segment:
                continue
            n_col_act = len(segment[0])
            if n_col_act != n_col_def:
                base.output_log(MODULE_NAME,
                    f"Segment Columns NOT Match: seg_id={segment[0][0]}  "
                    f"Expected:{n_col_def}  Actual:{n_col_act}", log_file)
                continue

            seg_id  = segment[0][0]

            """終点行を除外（最終行は変化後のため。PostgreSQL の Act と同じ）"""
            if exclude_last_row:
                segment = segment[:-1]
            if not segment:
                base.output_log(MODULE_NAME, f"seg_id={seg_id}  Null Segment was skipped.")
                continue

            """統計量算出 or 行の保存"""
            try:
                if mode == "stats":
                    stats_dict = calc_stats(stats_ctx, segment, seg_id)   # 値が出せなかった項目は calc_stats がログに出す
                    values = [sqlu.to_sqlite_val(stats_dict.get(c)) for c in all_col_names]
                    if insert_when_inserted:
                        values[-1] = sqlu.to_sqlite_val(dt.now())         # 書いた時刻の列（最後）
                    conn.execute(sql_write, values)
                else:
                    conn.executemany(sql_write, _make_rows(segment))
                conn.commit()
            except Exception:
                try: conn.rollback()
                except Exception: pass
                raise

            base.output_log(MODULE_NAME,
                f"{TRIGGER_NAME} Saved ({sql_kind}). seg_id={seg_id}  rows={len(segment)}  mode={mode}", log_file)

        except Exception as e:
            _sig = ErrorIF.report_exception(e, phase="loop", category="data",
                                            trigger_id=TRIGGER_NAME, log_file=log_file)
            if _sig == SIGNAL_STOP:
                stop_event.set()
                break
            continue

        finally:
            post_queue.task_done()

    """======== LOOP END ========"""
    if conn:
        try: conn.close()
        except Exception: pass

    base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Stop.", log_file)
    return None


########################################
# Act Trigger Functions（薄いラッパー）
########################################

def a_insert_to_sqlite_trigger(
    post_queue: queue.Queue,
    col_def:    Dict[int, Any],
    config:     Dict[str, Any],
    stop_event: threading.Event,
) -> None:
    """
    セグメントの行を SQLite の表へ INSERT する（upsert_key を書けば UPSERT）。設定は a_insert_to_pg_trigger と同じ書き方
    （表・場所は db_path / table_name（省略時 segments）/ reset_table）
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（a_store_seg_trigger から改名し、PostgreSQL の Act にそろえた）
    """
    _run_store_trigger("seg", post_queue, col_def, config, stop_event)

a_insert_to_sqlite_trigger.QMODE = "imq"
a_insert_to_sqlite_trigger.CUT_LAST_ROW = False  # 全行（終点行を含む）を受け取り、exclude_last_row 設定で Act 側が判断する（PostgreSQL の Act と同じ）


def a_calc_stats_to_sqlite_trigger(
    post_queue: queue.Queue,
    col_def:    Dict[int, Any],
    config:     Dict[str, Any],
    stop_event: threading.Event,
) -> None:
    """
    セグメントの統計量を求め、SQLite の表へ INSERT する（upsert_key を書けば UPSERT）。設定は a_calc_stats_to_pg_trigger と同じ書き方
    （表・場所は db_path / table_name（省略時 stats）/ reset_table）
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（a_store_stats_trigger から改名し、PostgreSQL の Act にそろえた）
    """
    _run_store_trigger("stats", post_queue, col_def, config, stop_event)

a_calc_stats_to_sqlite_trigger.QMODE = "imq"
a_calc_stats_to_sqlite_trigger.CUT_LAST_ROW = False  # 全行（終点行を含む）を受け取り、exclude_last_row 設定で Act 側が判断する（PostgreSQL の Act と同じ）


########################################
# Entry Point (for Debug)
########################################
if __name__ == "__main__":
    print(f"{MODULE_NAME} Run Standalone.")
    base.output_log(MODULE_NAME, "test show Log")
    base.output_log(MODULE_NAME, f"test save Log  {log_file}", log_file)
