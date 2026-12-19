# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Find Trigger Module [Alive]
# Ver: 01.e.20261218    By: IWATA,Y.'s Agent AI
# Mod: 状態の変化の通知を、NG の発生（OK → NG・初回の NG）と OK への復帰（NG → OK）で分けて選べるようにした。
#      設定は notify ブロック（notify_ok_to_ng / notify_ng_to_ok / notify_time_format）。notify_change は使わない
########################################
現場の機器が通信できる状態か（死活）を定期的に確かめ、その結果をデータとして取り込む

主要関数:
f_check_alive_trigger  # 設定した機器へ TCP 接続を試み、死活（OK / NG）を1機器1行で送る。
check_alive            # 1機器の死活を確かめる（NG なら設定の回数まで再試行）。
alive_change_message   # 状態が変わった機器の通知文を作る。

位置づけ: 結果は通常のデータとして Act（RDB 等）に渡し、機器の稼働状況を記録・可視化する。
設計意図: ping ではなく TCP 接続で確かめ、ICMP が止められているネットワークでも使えるようにする。接続を拒否された（RST が返った）場合は、機器自体は応答しているとみなせるようにする。全機器を並列に確かめ、台数が増えても周期が延びにくいようにする。
前提・制約: NG はデータとして送り、ErrorIF には報告しない（ErrorIF への報告は設定・起動時の誤りのみ）。
            状態の変化は、OK と NG が入れ替わったときだけ ondemand 通知する（前回の状態が無い機器＝起動直後は NG のときだけ）。
            NG の発生（OK → NG・初回の NG）と OK への復帰（NG → OK）は、notify ブロックでそれぞれ通知するかを選べる。
            前回の状態はメモリにだけ持つため、再起動の直後は NG のままの機器をもう一度通知する。
"""
MODULE_NAME = "FIND_Alive"

"""standard library"""
from   concurrent.futures import ThreadPoolExecutor
from   datetime import datetime as dt
import os
import queue
import socket
import sys
import threading
import time
import traceback
from   typing   import Any, Dict, List, Optional, Tuple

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
from   src.tri_s01_error_if       import ErrorIF, SIGNAL_STOP

"""system dir, file"""
system_root = base.get_system_root()
log_dir  = base.get_log_dir()
log_file = base.get_log_path()
work_dir = base.get_work_dir()

base.output_log(MODULE_NAME, f"system_root={system_root}", log_file)
base.output_log(MODULE_NAME, f"log_file={log_file}", log_file)
if __name__=='__main__':
    base.output_log(MODULE_NAME, f"work_dir={work_dir}", log_file)


########################################
# Alive Check Functions
########################################

ALIVE_METHODS = ("tcp",)

# 送る列（column の列名 → 値の取り出し方は _make_row で対応付ける）
ALIVE_COLUMNS = ("device_key", "device_name", "status", "checked_at", "host", "port", "rtt_ms", "detail")

SEPARATOR = "____"


def parse_alive_targets(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    targets を検証し、[{"key","name","host","port"}, ...] に整えて返す（起動時に1回）
    key 未設定・重複、host 未設定、port の誤りは ValueError
    Mod: 2026.10.08    By: IWATA, Y.'s Agent AI
    """
    targets = config.get("targets")
    if not isinstance(targets, list) or not targets:
        raise ValueError("config['targets'] は1件以上のリストで指定してください。"
                         ' 例: [{"key": "dev01", "name": "機器１", "host": "192.168.0.10", "port": 502}]')

    default_port = config.get("default_port")
    result: List[Dict[str, Any]] = []
    seen: Dict[str, int] = {}
    for i, t in enumerate(targets):
        if not isinstance(t, dict):
            raise ValueError(f"targets[{i}] は {{\"key\",\"name\",\"host\",\"port\"}} の形で指定してください。 値: {t!r}")

        key = t.get("key")
        if key is None or str(key).strip() == "":
            raise ValueError(f"targets[{i}] に key がありません（key は必須）。 値: {t!r}")
        key = str(key).strip()
        if key == SEPARATOR:
            raise ValueError(f"targets[{i}] の key に区切り文字 '{SEPARATOR}' は使えません。")
        if key in seen:
            raise ValueError(f"targets[{i}] の key '{key}' が targets[{seen[key]}] と重複しています（key は重複不可）。")
        seen[key] = i

        host = t.get("host")
        if host is None or str(host).strip() == "":
            raise ValueError(f"targets[{i}] (key='{key}') に host がありません（host は必須）。")

        port = t.get("port", default_port)
        if port is None:
            raise ValueError(f"targets[{i}] (key='{key}') に port がありません（port か default_port を指定してください）。")
        try:
            port = int(port)
        except (TypeError, ValueError):
            raise ValueError(f"targets[{i}] (key='{key}') の port が数値ではありません。 値: {port!r}")
        if not (0 < port < 65536):
            raise ValueError(f"targets[{i}] (key='{key}') の port が範囲外です（1～65535）。 値: {port}")

        name = t.get("name")
        name = key if name is None or str(name) == "" else str(name)
        result.append({"key": key, "name": name, "host": str(host).strip(), "port": port})
    return result


def parse_alive_columns(col_def: Dict[int, Any]) -> List[str]:
    """
    column の列名を、送る列（ALIVE_COLUMNS）に対応付けて並び順のリストで返す（起動時に1回）
    対応しない列名・device_key が無い場合は ValueError
    Mod: 2026.10.08    By: IWATA, Y.'s Agent AI
    """
    names = [str(col_def[k][0]) for k in sorted(col_def.keys())]
    unknown = [n for n in names if n not in ALIVE_COLUMNS]
    if unknown:
        raise ValueError(f"column に対応しない列名があります: {unknown}  使える列名: {list(ALIVE_COLUMNS)}")
    if "device_key" not in names:
        raise ValueError(f"column に device_key がありません（必須）。 column の列名: {names}")
    return names


def tcp_check_once(host: str, port: int, timeout_sec: float, refused_is_ok: bool) -> Tuple[str, Optional[float], str]:
    """
    TCP 接続を1回試みて (status, rtt_ms, detail) を返す（例外は出さない）
    Mod: 2026.10.08    By: IWATA, Y.'s Agent AI
    """
    t0 = time.perf_counter()
    try:
        sock = socket.create_connection((host, port), timeout=timeout_sec)
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        try:
            sock.close()
        except Exception:
            pass
        return "OK", round(rtt_ms, 3), "connected"

    except ConnectionRefusedError:
        # RST が返った ＝ 機器（OS）は応答している
        rtt_ms = (time.perf_counter() - t0) * 1000.0
        if refused_is_ok:
            return "OK", round(rtt_ms, 3), "refused"
        return "NG", None, "refused"

    except socket.timeout:
        return "NG", None, "timeout"

    except socket.gaierror as e:
        return "NG", None, f"dns_error: {e}"

    except OSError as e:
        return "NG", None, f"unreachable: {type(e).__name__}: {e}"

    except Exception as e:
        return "NG", None, f"error: {type(e).__name__}: {e}"


def check_alive(target: Dict[str, Any], method: str, timeout_sec: float, retry: int,
                refused_is_ok: bool) -> Dict[str, Any]:
    """
    1機器の死活を確認して結果の dict を返す（NG なら retry 回まで再試行。1回でも OK なら OK）
    Mod: 2026.10.08    By: IWATA, Y.'s Agent AI
    """
    status, rtt_ms, detail = "NG", None, "not checked"
    for _ in range(max(0, int(retry)) + 1):
        if method == "tcp":
            status, rtt_ms, detail = tcp_check_once(target["host"], target["port"], timeout_sec, refused_is_ok)
        if status == "OK":
            break
    return {
        "device_key" : target["key"],
        "device_name": target["name"],
        "status"     : status,
        "checked_at" : dt.now(),
        "host"       : target["host"],
        "port"       : target["port"],
        "rtt_ms"     : rtt_ms,
        "detail"     : detail,
    }


def _make_row(result: Dict[str, Any], col_names: List[str]) -> List[Any]:
    """確認結果を column の並びの値リストにする"""
    return [result.get(n) for n in col_names]


def alive_change_message(rec: Dict[str, Any], prev: Optional[str], time_format: str) -> Optional[str]:
    """
    状態が変わった機器の通知文を返す（変わっていなければ None）
    前回の状態が無い機器（初回）は NG のときだけ通知する
    例: 「機器３（dev03）：OK → NG（2026-10-08 10:00:00、timeout）」
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s12_act_rdb_alive から移した。文は変えない）
    """
    new = rec.get("status")
    if prev is None:
        if new != "NG":
            return None
    elif prev == new:
        return None

    checked_at = rec.get("checked_at")
    if isinstance(checked_at, dt):
        when = checked_at.strftime(time_format)
    else:
        when = "-" if checked_at is None else str(checked_at)
    name = rec.get("device_name") or rec["device_key"]
    return (f"{name}（{rec['device_key']}）：{prev if prev is not None else '-'} → {new}"
            f"（{when}、{rec.get('detail') or '-'}）")


def _set_alive_metrics(states: Dict[str, Optional[str]], names: Dict[str, str], last_checked_at: Any) -> None:
    """
    機器ごとの状態から運用系メトリクス（台数・NG 台数・NG の機器・最後に確かめた時刻）を更新する
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（tri_s12_act_rdb_alive から移した）
    """
    ng_keys = [k for k, s in states.items() if s != "OK"]
    base.metrics_set_last(MODULE_NAME, "devices_total", len(states))
    base.metrics_set_last(MODULE_NAME, "ng_count", len(ng_keys))
    ng_list = ", ".join(names.get(k) or k for k in ng_keys)
    if len(ng_list) > 500:
        ng_list = ng_list[:500] + "..."
    base.metrics_set_last(MODULE_NAME, "ng_devices", ng_list if ng_list else "-")
    if isinstance(last_checked_at, dt):
        last_checked_at = last_checked_at.strftime("%Y-%m-%d %H:%M:%S")
    base.metrics_set_last(MODULE_NAME, "last_checked_at", "-" if last_checked_at is None else str(last_checked_at))


NOTIFY_DEFAULTS: Dict[str, Any] = {
    "notify_ok_to_ng"   : True,                  # NG の発生（OK → NG・初回の NG）を通知する
    "notify_ng_to_ok"   : True,                  # OK への復帰（NG → OK）を通知する
    "notify_time_format": "%Y-%m-%d %H:%M:%S",   # 通知の文の時刻の書式
}


def parse_notify_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    notify ブロック（notify_ok_to_ng / notify_ng_to_ok / notify_time_format）を確かめて返す（起動時に1回）
    ブロック・項目を省略したときは NOTIFY_DEFAULTS。型の誤りは ValueError
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（新規）
    """
    block = config.get("notify")
    if block is None:
        block = {}
    if not isinstance(block, dict):
        raise ValueError(f"config['notify'] は {{\"notify_ok_to_ng\": true, ...}} の形の辞書で指定してください: {block!r}")
    conf = dict(NOTIFY_DEFAULTS)
    for key in ("notify_ok_to_ng", "notify_ng_to_ok"):
        if key in block:
            if not isinstance(block[key], bool):
                raise ValueError(f"config['notify']['{key}'] は true / false で指定してください: {block[key]!r}")
            conf[key] = block[key]
    if "notify_time_format" in block:
        fmt = block["notify_time_format"]
        if not isinstance(fmt, str) or not fmt:
            raise ValueError(f"config['notify']['notify_time_format'] は書式の文字列で指定してください: {fmt!r}")
        dt.now().strftime(fmt)   # 書式の誤りを起動時に検出する
        conf["notify_time_format"] = fmt
    return conf


def notify_alive_changes(results: List[Dict[str, Any]], states: Dict[str, Optional[str]], names: Dict[str, str],
                         notify_conf: Dict[str, Any]) -> List[str]:
    """
    1周期の結果から状態の変化を調べ、前回の状態（states）を更新し、メトリクスを出し、
    notify_conf で選んだ種類の変化（NG の発生 / OK への復帰）があれば、1回の ondemand 通知にまとめて送る
    ログ（状態変化:）と state_changes は、選んだかどうかにかかわらず、すべての変化を記録する
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（変化の種類ごとに通知するかを選べるようにした）
    Returns: 通知の文のリスト（すべての変化）
    """
    messages: List[str] = []
    to_notify: List[str] = []
    for r in results:
        msg = alive_change_message(r, states.get(r["device_key"]), notify_conf["notify_time_format"])
        if msg:
            messages.append(msg)
            # NG になった（OK → NG・初回の NG）か、それ以外（NG → OK）か
            if notify_conf["notify_ok_to_ng" if r.get("status") == "NG" else "notify_ng_to_ok"]:
                to_notify.append(msg)
        states[r["device_key"]] = r["status"]
        if r.get("device_name"):
            names[r["device_key"]] = r["device_name"]
    # 運用系メトリクス（通知は送信時点の metrics を載せるため、通知の要求より先に更新）
    _set_alive_metrics(states, names, max((r["checked_at"] for r in results if isinstance(r.get("checked_at"), dt)), default=None))
    if messages:
        base.metrics_add(MODULE_NAME, "state_changes", len(messages))
        for m in messages:
            base.output_log(MODULE_NAME, f"状態変化: {m}", log_file)
    if to_notify:
        base.metrics_notify(MODULE_NAME, "\n\n".join(to_notify))
    return messages


########################################
# Find Trigger Functions
########################################

def f_check_alive_trigger(
    queue_out: queue.Queue,
    col_def: Dict[int, Any],
    config: Dict[str, Any],
    stop_event: threading.Event
) -> None:
    """
    設定した機器へ TCP 接続を試み、死活（OK/NG）を1機器1行で送る（1周期ごとに区切り行 '____'）
    Mod: 2026.11.14    By: IWATA,Y.'s Agent AI

    [動作の要点]（旧モジュール Docstring から移動）
        判定（method = "tcp"）:
            接続成功 → OK（detail="connected"）
            接続拒否（RST） → refused_is_ok が true なら OK、false なら NG（detail="refused"）
            タイムアウト・到達不可・名前解決失敗 → NG（detail="timeout" / "unreachable: ..." / "dns_error: ..." 等）
            NG のときは retry 回まで再試行し、1回でも OK なら OK とする
        送信: 結果を targets の設定順に1機器1行で送り、最後に区切り行（'____'）を送る（1周期 = 1セグメント）
              確認に周期より長くかかった場合は、終わり次第つぎの周期を始める
        画面表示: show_in_loop が true なら、周期ごとの要約（Alive Checked. OK=.. NG=..）を画面に出す。省略時は false
                  VERBOSE が true なら、機器ごとの結果も画面に出す（show_in_loop とは別に効く）
        状態の変化: OK と NG が入れ替わった機器（初回は NG のときだけ）をログに出し、notify ブロックで選んだ種類の変化を ondemand 通知する
                  notify.notify_ok_to_ng（NG の発生。省略時 true）/ notify.notify_ng_to_ok（OK への復帰。省略時 true）/
                  notify.notify_time_format（通知の時刻の書式。省略時 %Y-%m-%d %H:%M:%S）
        メトリクス: devices_total / ng_count / ng_devices / last_checked_at / state_changes（モジュール名 FIND_Alive）
    Mod: 2026.12.18    By: IWATA,Y.'s Agent AI（通知を notify ブロックで、NG の発生・OK への復帰ごとに選べるようにした）
    """
    TRIGGER_NAME = "f_check_alive_trigger"

    def _responsive_wait(seconds: float) -> None:
        """stop_event を見ながら細かく待つ（即座に停止へ反応できるように。tri_s11_find_socket.py 等と同様）"""
        _wait_end = time.time() + seconds
        while time.time() < _wait_end and not stop_event.is_set():
            time.sleep(min(0.05, max(0.0, _wait_end - time.time())))

    base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Start.", log_file)
    try:
        VERBOSE = config.get("VERBOSE", False)
        show_in_loop = bool(config.get("show_in_loop", False))   # true で周期ごとの要約を画面に出す

        """ Col Define """
        col_names = parse_alive_columns(col_def)
        n_col_def = len(col_names)

        """ Settings """
        targets = parse_alive_targets(config)
        method  = str(config.get("method", "tcp")).lower()
        if method not in ALIVE_METHODS:
            raise ValueError(f"config['method'] が対応していません: {method!r}  使える値: {list(ALIVE_METHODS)}")
        interval_sec  = float(config.get("interval_sec", 60))
        timeout_sec   = float(config.get("timeout_sec", 3))
        retry         = int(config.get("retry", 1))
        refused_is_ok = bool(config.get("refused_is_ok", True))
        max_workers   = int(config.get("max_workers", 16))
        notify_conf   = parse_notify_config(config)
        if interval_sec <= 0 or timeout_sec <= 0 or retry < 0 or max_workers < 1:
            raise ValueError(f"設定値が範囲外です: interval_sec={interval_sec}(>0)  timeout_sec={timeout_sec}(>0)"
                             f"  retry={retry}(>=0)  max_workers={max_workers}(>=1)")

        base.output_log(MODULE_NAME,
            f"targets={len(targets)}  method={method}  interval_sec={interval_sec}  timeout_sec={timeout_sec}"
            f"  retry={retry}  refused_is_ok={refused_is_ok}  max_workers={max_workers}  columns={col_names}"
            f"  show_in_loop={show_in_loop}  VERBOSE={VERBOSE}  notify={notify_conf}", log_file)
        for t in targets:
            base.output_log(MODULE_NAME, f"  target: key={t['key']}  name={t['name']}  {t['host']}:{t['port']}", log_file)

    except Exception as e:
        ErrorIF.report_exception(
            e,
            phase="startup",
            category="config",
            trigger_id=TRIGGER_NAME,
            log_file=log_file,
        )
        stop_event.set()
        return None

    """======== MAIN LOOP START ========"""
    states: Dict[str, Optional[str]] = {}   # 機器ごとの前回の状態（メモリにだけ持つ）
    names:  Dict[str, str] = {}
    base.metrics_add(MODULE_NAME, "state_changes", 0)
    _set_alive_metrics(states, names, None)
    executor = ThreadPoolExecutor(max_workers=min(max_workers, len(targets)), thread_name_prefix="AliveCheck")
    count = 0
    try:
        while not stop_event.is_set():
            cycle_start = time.time()
            try:
                # 1. 全機器を並列に確認（結果は targets の設定順）
                futures = [executor.submit(check_alive, t, method, timeout_sec, retry, refused_is_ok) for t in targets]
                results = [f.result() for f in futures]

                # 2. 1機器1行で送り、最後に区切り行を送る（1周期 = 1セグメント）
                for r in results:
                    queue_out.put((count, _make_row(r, col_names)))
                    count += 1
                queue_out.put((count, [SEPARATOR] * n_col_def))
                count += 1

                # 3. 状態の変化を調べ、メトリクスを出し、変化があれば通知する
                notify_alive_changes(results, states, names, notify_conf)

                n_ng = sum(1 for r in results if r["status"] != "OK")
                if show_in_loop:
                    base.output_log(MODULE_NAME, f"Alive Checked. OK={len(results) - n_ng}  NG={n_ng}")
                if VERBOSE:
                    for r in results:
                        sys.stdout.write(f"  {r['status']:<2} {r['device_key']} ({r['device_name']}) "
                                         f"{r['host']}:{r['port']}  rtt_ms={r['rtt_ms']}  {r['detail']}\n")
                    sys.stdout.flush()

            except Exception as e:
                _sig = ErrorIF.report_exception(
                    e,
                    phase="loop",
                    category="data",
                    trigger_id=TRIGGER_NAME,
                    log_file=log_file
                )
                if _sig == SIGNAL_STOP:
                    stop_event.set()
                    break

            # 4. 次の周期まで待つ（確認に周期より長くかかった場合は待たない）
            _responsive_wait(max(0.0, interval_sec - (time.time() - cycle_start)))

    finally:
        executor.shutdown(wait=True)
    """======== MAIN LOOP END ========"""
    base.output_log(MODULE_NAME, f"{TRIGGER_NAME} Stop.", log_file)
    return None
