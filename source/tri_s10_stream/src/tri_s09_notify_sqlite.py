# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Notify Module [SQLite]
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（tri_s12_act_sqlite の n_upsert_sqlite_status を移し、随時の通知を履歴の表に足す処理を追加）
########################################
Operator の通知（notifiers）の送り先のうち、SQLite に書くもの

主要関数:
notify_periodic   # 状態の表の「この端末の1行」を、起動・定期・停止のたびに UPSERT する（status は Started / Running / Stopped）。
notify_ondemand   # トリガーからの通知の要求を、通知の履歴の表に1行ずつ足す。

位置づけ: tri_s09_operator が、設定 notifiers に module: "src.tri_s09_notify_sqlite" と書いたときに読み込んで呼ぶ。
          開く・表の確かめ・SQL の組み立ては tri_s19_sqlite（tri_s12_act_sqlite と共通）、値の出どころは tri_s09_notify_common。
設計意図: 呼ぶたびに開いて閉じ、ロックを長く持たない。ほかのプログラムが同じ DB を読んでもよいようにする。

[設定]（01_operator.json の notifiers の1件）
    共通     : db_path（相対パスは system_root から。省略時 output/triedge_status.db）/
               key_field（端末を見分けるキーの列。省略時 device_key）/ key_value（キーの値の出どころ。省略時 device.dev_id）/
               timeout_sec（ほかが書いている間に待つ秒数。省略時 10）/ journal_mode（書けば PRAGMA journal_mode。省略時は変えない）
    periodic : interval_sec（Operator が使う）/ table_name（省略時 triedge_device_status）/
               fields（{"列名": "値の出どころ"}。必須。キーの列は含めない）
    ondemand : min_interval_sec / modules（Operator が使う）/ table_name（省略時 triedge_notice_log）
    値の出どころ: status / updated_at / uptime_hour / uptime_sec / pid / metrics_text /
                  device.<端末情報のキー> / system.<cpu・mem・disk 等> / metrics.<モジュール名>.<キー>
    表・列の名前は英字・数字・_ だけ（先頭は英字か _）
"""
MODULE_NAME = "NOTIFY_SQLite"

"""standard library"""
from   datetime import datetime as dt
import json
import os
import sys
import traceback
from   typing   import Any, Dict, List

"""external library"""
## NOT Use


"""[Bootstrap] Adjust Path and Import Base Module"""
try:
    import src.tri_s00_supervise_base as base
    sys.stdout.write(f"{dt.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}  [{MODULE_NAME}]  Base Module Imported Successfully.\n")
    sys.stdout.flush()

except ModuleNotFoundError:
    try: # Check and Add Path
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
import src.tri_s09_notify_common as nc
import src.tri_s19_sqlite        as sqlu

"""system dir, file"""
log_file = base.get_log_path()


# 設定の知らないキーを見つけるのに使う（Operator が見る）
CONFIG_KEYS = {
    "common"  : {"db_path", "key_field", "key_value", "timeout_sec", "journal_mode"},
    "periodic": {"table_name", "fields"},
    "ondemand": {"table_name"},
}

STATUS_TABLE_DEFAULT = "triedge_device_status"
NOTICE_TABLE_DEFAULT = "triedge_notice_log"
# 通知の履歴の表の列（id 以外）。key の列の名前は key_field
NOTICE_COLUMNS = ("time", "module", "message", "metrics")


def _load_common(config: Dict[str, Any], table_default: str) -> Dict[str, Any]:
    """共通の設定を確かめて返す（最初の呼び出しで1回）。誤りは ValueError"""
    timeout = config.get("timeout_sec", 10)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout < 0:
        raise ValueError(f"timeout_sec must be a number >= 0. Got: {timeout!r}")
    return {
        "db_path"     : base.get_absolute_path(str(config.get("db_path", "output/triedge_status.db"))),
        "table_name"  : sqlu.check_name(config.get("table_name", table_default), "table_name"),
        "key_field"   : sqlu.check_name(config.get("key_field", "device_key"), "key_field"),
        "key_value"   : nc.check_source(config.get("key_value", "device.dev_id"), "key_value"),
        "timeout"     : float(timeout),
        "journal_mode": sqlu.check_journal_mode(config.get("journal_mode")),
    }


def _key(conf: Dict[str, Any], snapshot: Dict[str, Any]) -> str:
    key = nc.resolve_source(conf["key_value"], snapshot)
    if key is None or str(key) == "":
        raise RuntimeError(f"key_value {conf['key_value']!r} has no value")
    return str(key)


def _open(conf: Dict[str, Any]):
    return sqlu.open_db(conf["db_path"], timeout=conf["timeout"], journal_mode=conf["journal_mode"])


########################################
# 状態の表（periodic）
########################################

def _ensure_status_table(conn, table: str, key_field: str, columns: List[str]):
    """
    状態の表が無ければ作る（キーの列は TEXT の PRIMARY KEY、ほかの列は型を宣言しない＝値をそのままの型で入れる）。
    あれば、キーの列の一意性（主キー・UNIQUE）を確かめ（無ければ ValueError。表は変えない）、足りない列を足す（列は消さない）
    Returns: (新しく作ったか, 足した列のリスト)
    """
    if sqlu.create_table_if_missing(conn, table, [(key_field, "TEXT")] + [(c, "") for c in columns], [key_field]):
        return True, []
    have = {c.lower() for c in sqlu.table_columns(conn, table)}
    if key_field.lower() not in have or not sqlu.has_unique_key(conn, table, [key_field]):
        raise ValueError(f"table {table!r} needs column {key_field!r} as PRIMARY KEY or UNIQUE (needed for UPSERT). "
                         f"The table is not changed. Fix it or use another table_name.")
    return False, sqlu.add_missing_columns(conn, table, [(c, "") for c in columns])


def notify_periodic(config: Dict[str, Any], event: Dict[str, Any], state: Dict[str, Any]) -> str:
    """
    状態の表の「この端末の1行」を、今の稼働状況で UPSERT する（start / periodic / stop のどれでも）
    status は Operator が start = Started / periodic = Running / stop = Stopped にする
    [表]   無ければ作る。既存の表は、キーの列の一意性が無ければ止める（表は変えない）。fields に足した列が無ければ足す
    [動作] 値が無い列は書かない（前の値を残す。列ごとに初回だけ戻り値で知らせる）
    [例外] 設定・表の形の誤りは ValueError。書けなかったとき（ロック等）は sqlite3 の例外（次の間隔で再び呼ばれる）
    """
    if "conf" not in state:
        conf = _load_common(config, STATUS_TABLE_DEFAULT)
        fields = config.get("fields")
        if not isinstance(fields, dict) or not fields:
            raise ValueError("fields must be a non-empty dict {\"column\": \"source\"}")
        conf["fields"] = {}
        for column, spec in fields.items():
            column = sqlu.check_name(column, "fields column")
            if column.lower() == conf["key_field"].lower():
                raise ValueError(f"fields must not include the key column {conf['key_field']!r} (use key_value)")
            conf["fields"][column] = nc.check_source(spec, f"fields[{column!r}]")
        state["conf"] = conf
        state["missing_noticed"] = set()
    conf = state["conf"]
    snapshot = event.get("snapshot") or {}

    key = _key(conf, snapshot)
    values: Dict[str, Any] = {}
    missing: List[str] = []
    for column, spec in conf["fields"].items():
        value = nc.resolve_source(spec, snapshot)
        if value is None:
            if column not in state["missing_noticed"]:
                state["missing_noticed"].add(column)
                missing.append(f"{column}({spec})")
            continue
        values[column] = sqlu.to_sqlite_val(value)

    table, key_field = conf["table_name"], conf["key_field"]
    conn = _open(conf)
    try:
        created, added = _ensure_status_table(conn, table, key_field, list(conf["fields"]))
        cols = [key_field] + list(values)
        conn.execute(sqlu.upsert_sql(table, cols, [key_field]), [key] + list(values.values()))
        conn.commit()
    except Exception:
        try: conn.rollback()
        except Exception: pass
        raise
    finally:
        conn.close()

    result = f"upserted {key_field}={key}  status={snapshot.get('status')}  cols={len(values)}  db={conf['db_path']}  table={table}"
    if created:
        result += "  (table created)"
    if added:
        result += f"  (columns added: {', '.join(added)})"
        base.output_log(MODULE_NAME, f"columns added to {table}: {added}  db={conf['db_path']}", log_file)
    if missing:
        result += f"  (no value, not written: {', '.join(missing)})"
    return result


########################################
# 通知の履歴の表（ondemand）
########################################

def _ensure_notice_table(conn, table: str, key_field: str):
    """
    通知の履歴の表が無ければ作る（id は自動の連番）。あれば足りない列を足す（id は足さない。列は消さない）
    Returns: (新しく作ったか, 足した列のリスト)
    """
    cols = [(key_field, "TEXT")] + [(c, "TEXT") for c in NOTICE_COLUMNS]
    if sqlu.create_table_if_missing(conn, table, [("id", "INTEGER PRIMARY KEY AUTOINCREMENT")] + cols):
        return True, []
    return False, sqlu.add_missing_columns(conn, table, cols)


def notify_ondemand(config: Dict[str, Any], event: Dict[str, Any], state: Dict[str, Any]) -> str:
    """
    トリガーからの通知の要求を、通知の履歴の表に1行足す
        start   : 設定を確かめ、表を用意する
        ondemand: time（ISO 形式）/ <key_field>（端末）/ module / message（添える文。複数は空行でつなぐ）/
                  metrics（そのモジュールのメトリクスの JSON）を1行足す
        stop    : 何もしない
    """
    if "conf" not in state:
        state["conf"] = _load_common(config, NOTICE_TABLE_DEFAULT)
    conf = state["conf"]
    kind = event.get("kind")
    table, key_field = conf["table_name"], conf["key_field"]
    if kind == nc.KIND_STOP:
        return "stop: nothing to write"

    conn = _open(conf)
    try:
        created, added = _ensure_notice_table(conn, table, key_field)
        if kind == nc.KIND_ONDEMAND:
            snapshot = event.get("snapshot") or {}
            module = str(event.get("module"))
            row = {
                key_field: _key(conf, snapshot),
                "time"   : snapshot.get("updated_at"),
                "module" : module,
                "message": "\n\n".join(str(m) for m in (event.get("messages") or [])),
                "metrics": json.dumps((snapshot.get("metrics") or {}).get(module, {}), ensure_ascii=False, default=str),
            }
            conn.execute(sqlu.insert_sql(table, list(row)), list(row.values()))
        conn.commit()
    except Exception:
        try: conn.rollback()
        except Exception: pass
        raise
    finally:
        conn.close()

    result = (f"inserted module={event.get('module')}" if kind == nc.KIND_ONDEMAND else f"{kind}: table ready") \
             + f"  db={conf['db_path']}  table={table}"
    if created:
        result += "  (table created)"
    if added:
        result += f"  (columns added: {', '.join(added)})"
        base.output_log(MODULE_NAME, f"columns added to {table}: {added}  db={conf['db_path']}", log_file)
    return result
