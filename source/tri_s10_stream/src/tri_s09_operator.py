# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Operator Module
# Ver: 05.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 通知を送り先ごとのモジュール（tri_s09_notify_*）とスレッドに分けた。設定 notifiers に書いた送り先それぞれへ、
#      periodic（起動・定期・停止）と ondemand（トリガーからの要求）を別のスレッドで送る。Teams の部品は tri_s09_notify_teams へ移した。
#      オフライン・デバッグの監視を Teams から切り離した（t_mode_monitor_worker）。01_operator.json の知らないキーをエラーのログに出す
########################################
StreamCore を起動・監視し、止まっても自動で再起動して、稼働状況を外部へ知らせる運用役

主要関数:
main_loop                    # StreamCore を起動し、例外で終了したら再起動する。
t_metrics_collector_worker   # CPU・メモリ・ディスクの使用状況を定期的に計測する。
t_mode_monitor_worker        # オフライン・デバッグの切り替え（状態ファイル）を見て、base に知らせる。
start_notifiers              # 設定 notifiers の送り先を読み込み、periodic / ondemand ごとにスレッドを動かす。
t_periodic_notifier_worker   # 送り先1件の periodic：起動時・interval_sec ごと・停止時に notify_periodic を呼ぶ。
t_ondemand_notifier_worker   # 送り先1件の ondemand：トリガーからの要求ごとに notify_ondemand を呼ぶ（min_interval_sec でまとめる）。
t_ondemand_dispatcher_worker # トリガーからの要求（base.metrics_notify）を取り出し、ondemand を持つ送り先それぞれに配る。

位置づけ: プロセスの最上位で、StreamCore（tri_s10_stream_core）を同期呼び出しで動かす。停止ファイルの監視は StreamCore 側が行い、Operator は受け取った停止理由に従って終了・再起動を判断する。
設計意図: 計測・通知（送り先ごと）を別スレッドに分け、通知の遅れや失敗が、ほかの送り先や計測・StreamCore の監視に影響しないようにする。
          送り先は tri_s09_notify_<送り先>.py（notify_periodic / notify_ondemand を持つ）で、設定に module を書いたときだけ読み込む。
          外部ライブラリを使う送り先・機器ごとの送り先は、そのフォルダ（fa_slmp/ 等）に置く。
前提・制約: ハートビートによるハング（例外を出さずに止まる状態）の検知・再起動は未実装（T.B.D.。A-5）。log_retention.keep_days を設定すると、起動時と1日1回、更新日時の古いログファイルを削除する（未設定・0 は削除しない）。
"""
MODULE_NAME = "OPERATOR"

"""standard library"""
import ctypes
from   datetime import datetime as dt
import importlib       # 通知の送り先（notifiers）のモジュールを、設定に書いたときだけ読み込む
import os
from   pathlib import Path
import platform
import queue           # 送り先ごとの ondemand の要求のキュー
import shutil         # ディスク容量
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
import src.tri_s10_stream_core as stream
import src.tri_s01_error_if       as err
import src.tri_s09_notify_common  as nc

"""system dir, file"""
system_root = base.get_system_root()

log_dir  = base.get_log_dir()
log_file = base.get_log_path()
work_dir = base.get_work_dir()
work_db_dir    = base.get_work_sub_dirs().get("db"   , os.path.join(work_dir, "db"))
work_run_dir   = base.get_work_sub_dirs().get("run"  , os.path.join(work_dir, "run"))
work_spool_dir = base.get_work_sub_dirs().get("spool", os.path.join(work_dir, "spool"))
base.output_log(MODULE_NAME, f"system_root={system_root}", log_file)
base.output_log(MODULE_NAME, f"log_file={log_file}", log_file)
if __name__=='__main__':
    base.output_log(MODULE_NAME, f"work_dir={work_dir}", log_file)

"""device info"""
device_info = base.load_device_info()
base.output_log(MODULE_NAME, f"device_info={device_info}", log_file)

"""setting file"""
setting = base.load_operator_setting()
base.output_log(MODULE_NAME, f"setting={setting}", log_file)


########################################
# Operator Functions
########################################


# ======== CPU ========
_prev_cpu = None

def _read_cpu_times() -> dict:
    try:
        _os = platform.system()
        if _os == "Linux":
            with open("/proc/stat") as f:
                # user, nice, system, idle, iowait, irq, softirq
                v = list(map(int, f.readline().split()[1:8]))
            return {"idle": v[3], "total": sum(v)}
    
        elif _os == "Windows":
            class _FT(ctypes.Structure):
                _fields_ = [("lo", ctypes.c_ulong), ("hi", ctypes.c_ulong)]
            idle, kernel, user = _FT(), _FT(), _FT()
            ctypes.windll.kernel32.GetSystemTimes(
                ctypes.byref(idle),
                ctypes.byref(kernel),
                ctypes.byref(user)
            )   
            # kernel には idle が含まれる
            idle_t  = (idle.hi   << 32) | idle.lo
            total_t = ((kernel.hi << 32) | kernel.lo) + ((user.hi << 32) | user.lo)
            
            return {"idle": idle_t, "total": total_t}
    except Exception as e:
        return {"msg": str(e), "idle": 0, "total": 0}
    
    return {"msg": f"Unsupported OS: {_os}", "idle": 0, "total": 0}


def get_cpu_percent() -> str:
    global _prev_cpu
    
    curr = _read_cpu_times()
    if not curr or not _prev_cpu:
        _prev_cpu = curr
        return "-"   # 初回は差分なし
    
    d_idle  = curr["idle"]  - _prev_cpu["idle"]
    d_total = curr["total"] - _prev_cpu["total"]
    _prev_cpu = curr
    if d_total == 0:
        return f"-- ({curr.get('msg', 'no delta')})"
    
    return f"{round((1 - d_idle / d_total) * 100, 1)}%"


# ======== MEMORY ========
def get_mem_info() -> str:
    _os = platform.system()
    try:
        if _os == "Linux":
            info = {}
            with open("/proc/meminfo") as f:
                for line in f:
                    k, v = line.split(":")
                    info[k.strip()] = int(v.strip().split()[0]) * 1024
            total = info.get("MemTotal", 0)
            avail = info.get("MemAvailable", 0)
            used  = total - avail
            pct   = round(used / total * 100, 1) if total else 0.0

        elif _os == "Windows":
            class _MEM(ctypes.Structure):
                _fields_ = [("dwLength",     ctypes.c_ulong),
                             ("dwMemoryLoad", ctypes.c_ulong),
                             ("ullTotalPhys", ctypes.c_ulonglong),
                             ("ullAvailPhys", ctypes.c_ulonglong),
                             ("ullTotalPageFile", ctypes.c_ulonglong),
                             ("ullAvailPageFile", ctypes.c_ulonglong),
                             ("ullTotalVirtual",  ctypes.c_ulonglong),
                             ("ullAvailVirtual",  ctypes.c_ulonglong),
                             ("ullAvailExtVirtual",ctypes.c_ulonglong)]
            s = _MEM(dwLength=ctypes.sizeof(_MEM))
            ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(s))
            total = s.ullTotalPhys
            used  = total - s.ullAvailPhys
            pct   = round(used / total * 100, 1) if total else 0.0

        else:
            return "-"

        total_gb = round(total / (1024**3), 1)
        used_gb  = round(used  / (1024**3), 1)
        return f"{used_gb}GB / {total_gb}GB ({pct}%)"

    except Exception:
        return "-"


def get_dir_size_and_count(path: str, errors: "Optional[List[str]]" = None) -> "Tuple[int, int]":
    """
    指定ディレクトリ以下の合計サイズ（バイト）とファイル数を、まとめて再帰的に取得する。
    Mod: 2026.10.05    By: IWATA, Y.'s Agent AI（errors を渡すと、読み取れなかった箇所の理由を追記する。E-1）
    （旧 get_dir_size() はサイズのみ返していたが、ディレクトリごとのファイル数も
      Teams等へ報告したいとの要望があったため、1回の走査でまとめて集計するよう統合した）
    """
    total_size  = 0
    total_count = 0
    try:
        with os.scandir(path) as it:  # os.scandir は os.walk より高速でメモリ効率が良い
            for entry in it:
                if entry.is_file():
                    total_size  += entry.stat().st_size
                    total_count += 1
                elif entry.is_dir():
                    _s, _c = get_dir_size_and_count(entry.path, errors)
                    total_size  += _s
                    total_count += _c

    except Exception as e:
        # 権限エラー等は計測可能な範囲で返す（errors を渡された場合は理由を残す）
        if errors is not None:
            errors.append(f"{path}: {type(e).__name__}: {e}")

    return total_size, total_count


def get_dir_size(path: str) -> int:
    """指定ディレクトリ以下の合計サイズを再帰的に取得（後方互換のための薄いラッパー）"""
    size, _count = get_dir_size_and_count(path)
    return size


_DEFAULT_WATCH_DIRS = [
    {"name": "Log Dir",  "path": "log"},
    {"name": "Work Dir", "path": "work"},
]


def _resolve_watch_dir_path(path_: str) -> str:
    """
    watch_dirs の path を絶対パスへ変換する。
    "log"/"work" は base._LOG_DIR/_WORK_DIR（既存の(Log Dir)/(Work Dir)相当）に対応させ、
    それ以外は system_root からの相対パスとして解決する（base.get_absolute_path があれば使う。
    無ければ os.path.join でフォールバックする）。
    Mod: 2026.08.15    By: IWATA,Y.
    """
    if path_ == "log":
        return base._LOG_DIR
    if path_ == "work":
        return base._WORK_DIR
    if os.path.isabs(path_):
        return path_
    try:
        return base.get_absolute_path(path_)
    except AttributeError:
        return os.path.join(system_root, path_)


def get_system_metrics(watch_dirs: "Optional[List[Dict[str, str]]]" = None) -> dict:
    """
    システムリソース使用状況を計測して返す（副作用なし。registryへの登録は呼び出し側の責務）
    Mod: 2026.07.08    By: IWATA,Y.
    Mod: 2026.08.15    By: IWATA,Y.  watch_dirs（監視対象ディレクトリのリスト）を引数化し、
         各ディレクトリの「サイズ + ファイル数」を計測して metrics["dirs"] に格納するようにした。
         省略時は _DEFAULT_WATCH_DIRS（Log Dir / Work Dir）を使い、従来の (Log Dir)/(Work Dir)
         表示と後方互換にしている。
    Mod: 2026.10.05    By: IWATA, Y.'s Agent AI  存在しないディレクトリは "not found"、読み取れない箇所があれば
         "(read error N)" を付けて表示し理由をログに残す（従来はどちらも 0 MB / 0 files 等と区別がつかなかった。E-1）
    """
    if watch_dirs is None:
        watch_dirs = _DEFAULT_WATCH_DIRS

    metrics = {}
    try:
        # 1. CPU
        cpu_pct = get_cpu_percent()
        metrics["cpu"] = f"{cpu_pct}"
        
        # 2. Memory
        mem = get_mem_info()
        metrics["mem"] = mem
        
        # 3. Disk (Drive Info)
        total, used, free = shutil.disk_usage(system_root)
        disk_total_gb = round(total / (1024**3), 1)
        disk_used_gb  = round(used  / (1024**3), 1)
        disk_pct      = round((used / total) * 100, 1)
        metrics["disk"] = f"{disk_used_gb}GB / {disk_total_gb}GB ({disk_pct}%)"

        # 4. 監視対象ディレクトリ（サイズ + ファイル数）
        dirs_result: Dict[str, str] = {}
        for entry in watch_dirs:
            _name = entry.get("name", entry.get("path", "?"))
            _path = _resolve_watch_dir_path(entry.get("path", ""))
            if not os.path.isdir(_path):
                # 存在しないディレクトリを 0 MB / 0 files と誤って報告しない（E-1）
                dirs_result[_name] = "not found"
                continue
            _errors: List[str] = []
            _size, _count = get_dir_size_and_count(_path, _errors)
            dirs_result[_name] = f"{round(_size / (1024**2), 1)} MB / {_count} files"
            if _errors:
                dirs_result[_name] += f"  (read error {len(_errors)})"
                base.output_log(MODULE_NAME, f"Metrics Dir Read Error: {_name}  {_errors[:3]}", log_file)
        metrics["dirs"] = dirs_result
    
    except Exception as e:
        base.output_log(MODULE_NAME, f"Metrics Error: {e}")
        return {"cpu": "-", "mem": "-", "disk": "-", "dirs": {}}
    
    return metrics


def t_metrics_collector_worker(stop_event: threading.Event) -> None:
    """
    システムリソース（CPU/Mem/Disk）を定期計測し、metricsレジストリへ登録するスレッド
    Mod: 2026.07.08    By: IWATA,Y.
    ※ 通知（notifiers の各スレッド）とは、タイミング・処理（関数）ともに完全に分離する。
      このスレッドは「計測して登録する」だけで、通知や表示整形には一切関与しない。
    """
    THREAD_NAME = "MetricsCollector"
    base.output_log(MODULE_NAME, f"{THREAD_NAME} Started.")

    try:
        metrics_conf  = setting.get("metrics_collector", {})
        interval_sec  = float(metrics_conf.get("interval_sec", 60))  # デフォルト1分（通知の間隔とは独立）
        watch_dirs    = metrics_conf.get("watch_dirs", _DEFAULT_WATCH_DIRS)
        base.output_log(MODULE_NAME, f"{THREAD_NAME} interval_sec={interval_sec}  watch_dirs={watch_dirs}")

        # 古いログの削除（log_retention.keep_days 日。未設定・0 は削除しない。E-7）
        log_keep_days = float((setting.get("log_retention", {}) or {}).get("keep_days", 0) or 0)
        base.output_log(MODULE_NAME, f"{THREAD_NAME} log_retention keep_days={log_keep_days}  (0=disabled)", log_file)
    except Exception as e:
        base.output_log(MODULE_NAME, f"{THREAD_NAME} Init Error: {e}")
        return

    LOG_CLEANUP_INTERVAL_SEC = 24 * 60 * 60  # 1日1回（起動直後に1回目を実行）
    last_collect = 0.0
    last_log_cleanup = 0.0
    while not stop_event.is_set():
        if log_keep_days > 0 and time.time() - last_log_cleanup >= LOG_CLEANUP_INTERVAL_SEC:
            try:
                n_deleted, n_failed = base.cleanup_old_logs(log_keep_days)
                if n_deleted or n_failed:
                    base.output_log(MODULE_NAME,
                        f"{THREAD_NAME} Old Logs Cleaned. deleted={n_deleted}  failed={n_failed}  keep_days={log_keep_days}", log_file)
            except Exception as e:
                base.output_log(MODULE_NAME, f"{THREAD_NAME} Log Cleanup Error: {e}", log_file)
            last_log_cleanup = time.time()

        if time.time() - last_collect >= interval_sec:
            try:
                metrics = get_system_metrics(watch_dirs)
                for k, v in metrics.items():
                    base.metrics_set_last("SYSTEM", k, v)
            except Exception as e:
                base.output_log(MODULE_NAME, f"{THREAD_NAME} Collect Error: {e}")
            last_collect = time.time()

        time.sleep(1)

    base.output_log(MODULE_NAME, f"{THREAD_NAME} Stopped.")
    return None


MODE_CHECK_INTERVAL_SEC = 2.0
_mode_state = {"offline": None, "debug": None}


def check_mode() -> None:
    """状態ファイルを見て、オフライン・デバッグが変わっていれば base に知らせてログに残す（初回は今の状態を知らせる）"""
    for name, path, set_func, on_str, off_str in (
        ("offline", base.get_ctrl_state_offline_path(), base._set_mode_is_offline, "OFFLINE", "ONLINE"),
        ("debug"  , base.get_ctrl_state_debug_path()  , base._set_mode_is_debug  , "DEBUG"  , "ACTUAL"),
    ):
        now = Path(path).exists()
        if _mode_state[name] != now:
            first = _mode_state[name] is None
            _mode_state[name] = now
            set_func(now)
            if not first or now:
                base.output_log(MODULE_NAME, f"Mode Change Detected. Current Mode: {on_str if now else off_str}", log_file)


def t_mode_monitor_worker(stop_event: threading.Event) -> None:
    """
    オフライン・デバッグの切り替え（work/run の状態ファイルがあるか）を見て、base に知らせるスレッド
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（Teams の定期通知のスレッドから切り離した。Teams を使わなくても動く）
    """
    THREAD_NAME = "ModeMonitor"
    base.output_log(MODULE_NAME, f"{THREAD_NAME} Started.")
    while not stop_event.is_set():
        check_mode()
        stop_event.wait(MODE_CHECK_INTERVAL_SEC)
    base.output_log(MODULE_NAME, f"{THREAD_NAME} Stopped.", log_file)
    return None


########################################
# Notifiers（通知の送り先。tri_s09_notify_* を設定 notifiers に書いて使う）
########################################

# 01_operator.json の一番上の階層と、Operator が見る項目（"##" で始まるキーはコメントとして除く）
SETTING_KEYS            = {"notifiers", "metrics_collector", "log_retention"}
SETTING_SUB_KEYS        = {"metrics_collector": {"interval_sec", "watch_dirs"}, "log_retention": {"keep_days"}}
NOTIFIER_KEYS           = {"name", "module", "periodic", "ondemand"}
NOTIFIER_CHANNEL_KEYS   = {"periodic": {"interval_sec"}, "ondemand": {"min_interval_sec", "modules"}}
CHANNEL_FUNCS           = {"periodic": "notify_periodic", "ondemand": "notify_ondemand"}
SNAPSHOT_STATUS         = {nc.KIND_START: "Started", nc.KIND_PERIODIC: "Running", nc.KIND_STOP: "Stopped",
                           nc.KIND_ONDEMAND: "Running"}


def check_setting_keys(conf: Dict[str, Any]) -> List[str]:
    """01_operator.json の一番上の階層と metrics_collector / log_retention の、知らないキーを返す（"##" で始まるキーは除く）"""
    errors = [f"{k}" for k in nc.unknown_keys(conf, SETTING_KEYS)]
    for sec, allowed in SETTING_SUB_KEYS.items():
        if isinstance(conf.get(sec), dict):
            errors += [f"{sec}.{k}" for k in nc.unknown_keys(conf[sec], allowed)]
    return errors


def make_notifier_snapshot(start_time: float, status: str = "Running") -> Dict[str, Any]:
    """
    通知に渡す、今の稼働状況（計測はしない。metrics_collector とトリガーが登録した値を読むだけ）
        time / updated_at（ISO 形式・タイムゾーン付き）/ uptime_sec / uptime_hour / pid / system_root /
        status（Started / Running / Stopped）/ device_info / system（CPU・メモリ・ディスク等。SYSTEM）/
        metrics（SYSTEM 以外の全モジュール）/ metrics_text
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（status を引数にした）
    """
    now = dt.now()
    all_metrics = base.metrics_get_all()
    uptime_sec = max(0.0, time.time() - start_time)
    return {
        "time"        : now,
        "updated_at"  : now.astimezone().isoformat(timespec="seconds"),
        "uptime_sec"  : uptime_sec,
        "uptime_hour" : round(uptime_sec / 3600, 1),
        "pid"         : os.getpid(),
        "system_root" : system_root,
        "status"      : status,
        "device_info" : dict(device_info),
        "system"      : dict(all_metrics.get("SYSTEM", {})),
        "metrics"     : {m: v for m, v in all_metrics.items() if m != "SYSTEM"},
        "metrics_text": nc.make_metrics_text(all_metrics),
    }


def load_notifier(conf: Any, idx: int) -> Optional[Dict[str, Any]]:
    """
    notifiers の1件を確かめ、通知のモジュールを読み込む
    Returns: None（"name" が無い＝使わない。"##name" 等のコメントアウトを含む）/
             {"name", "module", "channels": {"periodic" / "ondemand": {"func", "config", "interval_sec" 等}}, "unknown": [...]}
    Raises : ValueError（設定の形が不正）/ ImportError・AttributeError（モジュール・関数が無い）
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（新規。load_periodic_notifier の代わり）
    """
    if not isinstance(conf, dict):
        raise ValueError(f"notifiers[{idx}] must be a dict")
    if "name" not in conf:
        return None
    name, module_name = conf.get("name"), conf.get("module")
    if not (isinstance(name, str) and name):
        raise ValueError(f"notifiers[{idx}].name must be a non-empty string")
    if not (isinstance(module_name, str) and module_name):
        raise ValueError(f"notifiers[{idx}] ({name}) needs 'module' (non-empty string)")
    blocks = {ch: conf[ch] for ch in CHANNEL_FUNCS if ch in conf}
    if not blocks:
        raise ValueError(f"notifiers[{idx}] ({name}) needs 'periodic' and/or 'ondemand'")
    for ch, blk in blocks.items():
        if not isinstance(blk, dict):
            raise ValueError(f"notifiers[{idx}] ({name}).{ch} must be a dict")

    module = importlib.import_module(module_name)
    mod_keys = getattr(module, "CONFIG_KEYS", None)
    common = {k: v for k, v in conf.items() if k not in NOTIFIER_KEYS}
    unknown: List[str] = []
    if isinstance(mod_keys, dict):
        unknown += nc.unknown_keys(conf, NOTIFIER_KEYS | set(mod_keys.get("common", ())))

    channels: Dict[str, Dict[str, Any]] = {}
    for ch, blk in blocks.items():
        func = getattr(module, CHANNEL_FUNCS[ch])
        if not callable(func):
            raise ValueError(f"notifiers[{idx}] ({name}): {module_name}.{CHANNEL_FUNCS[ch]} is not callable")
        if isinstance(mod_keys, dict):
            allowed = NOTIFIER_CHANNEL_KEYS[ch] | set(mod_keys.get("common", ())) | set(mod_keys.get(ch, ()))
            unknown += [f"{ch}.{k}" for k in nc.unknown_keys(blk, allowed)]
        info: Dict[str, Any] = {"func": func, "config": {**common, **blk}}
        if ch == "periodic":
            interval = blk.get("interval_sec", 3600)
            if isinstance(interval, bool) or not isinstance(interval, (int, float)) or interval <= 0:
                raise ValueError(f"notifiers[{idx}] ({name}).periodic.interval_sec must be a number > 0. Got: {interval!r}")
            info["interval_sec"] = float(interval)
        else:
            min_iv = blk.get("min_interval_sec", 5)
            if isinstance(min_iv, bool) or not isinstance(min_iv, (int, float)) or min_iv < 0:
                raise ValueError(f"notifiers[{idx}] ({name}).ondemand.min_interval_sec must be a number >= 0. Got: {min_iv!r}")
            modules = blk.get("modules")
            if modules is not None and not (isinstance(modules, list) and all(isinstance(m, str) for m in modules)):
                raise ValueError(f"notifiers[{idx}] ({name}).ondemand.modules must be a list of module names")
            info["min_interval_sec"] = float(min_iv)
            info["modules"] = None if modules is None else set(modules)
        channels[ch] = info
    return {"name": name, "module": module_name, "channels": channels, "unknown": unknown}


def load_notifiers(confs: Any) -> List[Dict[str, Any]]:
    """
    設定 notifiers の各件を読み込む。"name" の無い件は使わない。誤りのある件はエラーのログを出して使わない
    （設定の知らないキーはエラーのログを出す。その送り先は使う）
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（新規）
    """
    if confs is None:
        return []
    if not isinstance(confs, list):
        base.output_log(MODULE_NAME, f"ERROR  notifiers must be a list. Ignored: {confs!r}", log_file)
        return []
    loaded: List[Dict[str, Any]] = []
    names: set = set()
    for idx, conf in enumerate(confs):
        try:
            nf = load_notifier(conf, idx)
        except Exception as e:
            base.output_log(MODULE_NAME, f"ERROR  Notifier Disabled. notifiers[{idx}]  Load Error: {type(e).__name__}: {e}", log_file)
            continue
        if nf is None:
            continue
        if nf["name"] in names:
            base.output_log(MODULE_NAME, f"ERROR  Notifier Disabled. notifiers[{idx}]  name {nf['name']!r} is duplicated", log_file)
            continue
        names.add(nf["name"])
        if nf["unknown"]:
            base.output_log(MODULE_NAME, f"ERROR  Unknown Setting Keys in notifiers[{idx}] ({nf['name']}): {nf['unknown']}", log_file)
        base.output_log(MODULE_NAME, f"Notifier Loaded. {nf['name']}  module={nf['module']}  channels={list(nf['channels'])}", log_file)
        loaded.append(nf)
    return loaded


class _NotifierChannel:
    """
    送り先1件の periodic / ondemand の1つ（スレッド1本）。関数を呼び、結果をログに残す
    ・最初の呼び出し（start）が ValueError のときは、設定の誤りとして止める（ほかの送り先・チャンネルは動く）
    ・オフラインの間は呼ばずにログだけ残す
    """

    def __init__(self, nf: Dict[str, Any], channel: str, start_time: float):
        self.name       = f"Notifier[{nf['name']}:{channel}]"
        self.channel    = channel
        self.info       = nf["channels"][channel]
        self.start_time = start_time
        self.state: Dict[str, Any] = {}
        self.disabled   = False
        self.first_done = False

    def call(self, kind: str, module: Optional[str] = None, messages: Optional[List[str]] = None) -> None:
        if self.disabled:
            return
        if base.get_mode_is_offline():
            base.output_log(MODULE_NAME, f"{self.name} Skipped (OFFLINE): {kind} {module or ''}", log_file)
            return
        event: Dict[str, Any] = {"kind": kind, "snapshot": make_notifier_snapshot(self.start_time, SNAPSHOT_STATUS[kind])}
        if kind == nc.KIND_ONDEMAND:
            event["module"], event["messages"] = module, list(messages or [])
        try:
            ret = self.info["func"](self.info["config"], event, self.state)
            msg = f"{self.name} Done. {ret if isinstance(ret, str) else ''}"
            if kind == nc.KIND_PERIODIC and self.first_done:
                base.output_log(MODULE_NAME, msg)             # 定期の2回目からは画面のみ
            else:
                base.output_log(MODULE_NAME, msg, log_file)   # 起動・停止・随時と、定期の初回はログファイルにも残す
        except ValueError as e:
            if not self.first_done:
                self.disabled = True
                base.output_log(MODULE_NAME, f"ERROR  {self.name} Disabled. Config Error: {e}", log_file)
            else:
                base.output_log(MODULE_NAME, f"{self.name} Failed: {e}", log_file)
        except Exception as e:
            base.output_log(MODULE_NAME, f"{self.name} Failed: {e}\n{traceback.format_exc()}", log_file)
        if kind != nc.KIND_STOP:
            self.first_done = True


def t_periodic_notifier_worker(stop_event: threading.Event, ch: _NotifierChannel) -> None:
    """
    送り先1件の periodic のスレッド。起動時（start）、interval_sec ごと（periodic）、停止時（stop）に関数を呼ぶ
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（作り直し。起動時・停止時も呼ぶ。Teams の定期通知もこの形で動く）
    """
    base.output_log(MODULE_NAME, f"{ch.name} Started. interval_sec={ch.info['interval_sec']}", log_file)
    ch.call(nc.KIND_START)
    while not ch.disabled and not stop_event.wait(ch.info["interval_sec"]):
        ch.call(nc.KIND_PERIODIC)
    if not ch.disabled:
        ch.call(nc.KIND_STOP)
    base.output_log(MODULE_NAME, f"{ch.name} Stopped.", log_file)
    return None


def t_ondemand_notifier_worker(ch: _NotifierChannel, req_queue: "queue.Queue[Optional[Dict[str, Any]]]") -> None:
    """
    送り先1件の ondemand のスレッド。振り分けられた要求を受け、同じモジュールの要求は min_interval_sec 内に1回だけ、
    送る時点の最新の稼働状況で関数を呼ぶ（添える文は重複を除いてまとめる）。modules を書けば、そのモジュールの要求だけ受ける
    終わりの合図（None）を受けたら、保留中の要求を送ってから stop を呼んで終わる
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（t_ondemand_notify_worker を、送り先ごとのスレッドに作り直した）
    """
    base.output_log(MODULE_NAME, f"{ch.name} Started. min_interval_sec={ch.info['min_interval_sec']}  "
                                 f"modules={sorted(ch.info['modules']) if ch.info['modules'] is not None else 'all'}", log_file)
    ch.call(nc.KIND_START)
    min_iv  = ch.info["min_interval_sec"]
    modules = ch.info["modules"]
    pending: Dict[str, List[str]] = {}    # モジュール名 -> 添える message（送信待ち）
    last_sent: Dict[str, float]   = {}    # モジュール名 -> 前回送った時刻
    done = False
    while not done:
        wait_sec = 1.0
        if pending:
            now = time.time()
            wait_sec = min(wait_sec, max(0.0, min(last_sent.get(m, 0.0) + min_iv - now for m in pending)))
        try:
            req = req_queue.get(timeout=wait_sec) if wait_sec > 0 else req_queue.get_nowait()
            while True:
                if req is None:
                    done = True
                    break
                if modules is None or req["module"] in modules:
                    msgs = pending.setdefault(req["module"], [])
                    if req["message"] and req["message"] not in msgs:
                        msgs.append(req["message"])
                req = req_queue.get_nowait()
        except queue.Empty:
            pass
        now = time.time()
        for mod_name in list(pending):
            if done or now - last_sent.get(mod_name, 0.0) >= min_iv:
                ch.call(nc.KIND_ONDEMAND, mod_name, pending.pop(mod_name))
                last_sent[mod_name] = time.time()
    if not ch.disabled:
        ch.call(nc.KIND_STOP)
    base.output_log(MODULE_NAME, f"{ch.name} Stopped.", log_file)
    return None


def t_ondemand_dispatcher_worker(stop_event: threading.Event,
                                 queues: List["queue.Queue[Optional[Dict[str, Any]]]"]) -> None:
    """
    トリガーからの通知の要求（base.metrics_notify）を1回だけ取り出し、ondemand を持つ送り先それぞれのキューへ配るスレッド
    停止時は残りの要求を配ってから、終わりの合図（None）を送る
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（新規）
    """
    THREAD_NAME = "OnDemandDispatcher"
    base.output_log(MODULE_NAME, f"{THREAD_NAME} Started. notifiers={len(queues)}")

    def _dispatch() -> None:
        reqs, dropped = base.notify_pop_all()
        if dropped:
            base.output_log(MODULE_NAME, f"{THREAD_NAME} Request Queue Overflow. dropped={dropped}", log_file)
        for r in reqs:
            for q in queues:
                q.put({"module": r["module"], "message": r["message"]})

    try:
        while not stop_event.is_set():
            base.notify_wait(1.0)
            try:
                _dispatch()
            except Exception as e:
                base.output_log(MODULE_NAME, f"{THREAD_NAME} Error: {e}", log_file)
        try:
            _dispatch()   # 停止時：残りの要求（StreamCore 停止時の集計等）を配る
        except Exception as e:
            base.output_log(MODULE_NAME, f"{THREAD_NAME} Error: {e}", log_file)
    finally:
        for q in queues:
            q.put(None)
        base.output_log(MODULE_NAME, f"{THREAD_NAME} Stopped.", log_file)
    return None


def start_notifiers(stop_event: threading.Event, start_time: float) -> List[threading.Thread]:
    """
    設定 notifiers の送り先を読み込み、periodic / ondemand ごとに1本ずつスレッドを動かす（設定が無ければ何もしない）
    ondemand が1つ以上あれば、要求を配るスレッドも動かす
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（新規。start_periodic_notifiers の代わり）
    """
    threads: List[threading.Thread] = []
    queues: List["queue.Queue[Optional[Dict[str, Any]]]"] = []
    for nf in load_notifiers(setting.get("notifiers")):
        for channel in nf["channels"]:
            ch = _NotifierChannel(nf, channel, start_time)
            if channel == "periodic":
                t = threading.Thread(target=t_periodic_notifier_worker, args=(stop_event, ch), name=ch.name, daemon=True)
            else:
                q: "queue.Queue[Optional[Dict[str, Any]]]" = queue.Queue()
                queues.append(q)
                t = threading.Thread(target=t_ondemand_notifier_worker, args=(ch, q), name=ch.name, daemon=True)
            t.start()
            threads.append(t)
    if queues:
        t = threading.Thread(target=t_ondemand_dispatcher_worker, args=(stop_event, queues), name="OnDemandDispatcher", daemon=True)
        t.start()
        threads.append(t)
    if not threads:
        base.output_log(MODULE_NAME, "No Notifier. (notifiers is empty or not set)", log_file)
    return threads


NOTIFIER_STOP_WAIT_SEC = 20.0   # 停止時に、通知のスレッドの終わりを待つ秒数（送り先すべてで合わせて）


def main_loop():
    """
    Stream Coreの稼働監視・自動再起動ループ
    Mod: 2026.12.17    By: IWATA,Y.'s Agent AI（通知を送り先ごとのスレッド（start_notifiers）にした。モードの監視を別のスレッドにした）
    """
    operator_start_time = time.time()
    base.output_log(MODULE_NAME, f"Operator Started. pid={os.getpid()}")
    
    """Settings"""
    RAPID_BORDER_SEC   = 15
    MAX_RAPID_RETRIES  =  3
    
    """==== Check Setting ===="""
    _unknown = check_setting_keys(setting)
    if _unknown:
        base.output_log(MODULE_NAME, f"ERROR  Unknown Setting Keys in Operator Setting: {_unknown}", log_file)

    """==== Start Threads ===="""
    stop_event = threading.Event()
    check_mode()   # 通知を始める前に、今のオフライン・デバッグを知らせる
    t_mode = threading.Thread(target=t_mode_monitor_worker, args=(stop_event,), daemon=True)
    t_mode.start()

    t_metrics = threading.Thread(target=t_metrics_collector_worker, args=(stop_event,), daemon=True)
    t_metrics.start()

    t_notifiers = start_notifiers(stop_event, operator_start_time)   # 設定が無ければ空（何も読み込まない）
    
    """======== loop init ========"""
    last_crash_time    = None
    retry_count        = 0
    rapid_crash_count  = 0
    """======== loop start ========"""
    try:
        while True:
            """==== Start StreamCore ===="""
            try:
                base.output_log(MODULE_NAME, "Launching Stream Core...")
                stream.main()
                
                base.output_log(MODULE_NAME, "Stream Core Stopped Normally.")
                break # 正常終了

            except KeyboardInterrupt as ki:
                ki_msg = str(ki)
                if "ErrorIF escalation" in ki_msg:
                    base.output_log(MODULE_NAME, f"Stream Core Stopped by ErrorIF Escalation: {ki_msg}", log_file)
                elif "Already Running" in ki_msg:
                    base.output_log(MODULE_NAME, "Stream Core Already Running. Skip Boot.", log_file)
                elif "Stopped by Control File" in ki_msg:
                    base.output_log(MODULE_NAME, "Stream Core Stopped by Control File.", log_file)                
                else:
                    base.output_log(MODULE_NAME, "Stream Core Stopped by User.", log_file)
                
                break
            
            ## === 異常終了時は再起動 (ReBoot) ===
            except Exception as e:
                current_time  = dt.now()
                retry_count  += 1
                
                if last_crash_time is not None:
                    elapsed_sec = (current_time - last_crash_time).total_seconds()
                    
                    if elapsed_sec < RAPID_BORDER_SEC:
                        rapid_crash_count += 1
                        base.output_log(MODULE_NAME, f"Rapid Crash Detected! ({rapid_crash_count}/{MAX_RAPID_RETRIES}) Interval={elapsed_sec:.1f}s")
                        
                    else:
                        rapid_crash_count  = 0
                        base.output_log(MODULE_NAME, f"Rapid Crash Counter Reset. Interval={elapsed_sec:.1f}s")
                
                last_crash_time = current_time
                
                """too many rapid crash"""
                if rapid_crash_count >= MAX_RAPID_RETRIES:
                    base.output_log(MODULE_NAME, f"FATAL: Too Many Rapid Crashes ({rapid_crash_count} times). System Giving Up.")
                    base.output_log(MODULE_NAME, f"Last Error: {e}")
                    #### TBD #### ここでTeamsに通知してもいいかも！
                    break
                
                base.output_log(MODULE_NAME, f"Stream Core Anomaly Crashed! Try to Reboot. (Retry: {retry_count}) Error: {e}")
                base.output_log(MODULE_NAME, traceback.format_exc())
                #### TBD #### ここでTeamsに通知してもいいかも！
                
                time.sleep(5) # 負荷抑制
                continue
        """======== loop end ========"""
    finally:
        base.output_log(MODULE_NAME, "Operator initiating shutdown sequence...")

        # 0. ErrorIF セーフティネット（StreamCore側でshutdown済みのはずだが、異常終了時の保険）
        try:
            err.ErrorIF.shutdown()
        except Exception:
            pass
        
        # 1. 各スレッドのループを抜けるようにフラグを立てる
        stop_event.set()
        
        try:
            # 2. 通知のスレッドが終わるのを待つ（停止の通知・保留中の随時の通知を送る。Teams は Entra ID のトークン取得と
            #    投稿の2回の通信を伴い、社内プロキシ経由だと数秒では終わらない場合がある。daemon thread は main_loop() が
            #    抜けると強制終了されるため、送り先すべてで合わせて NOTIFIER_STOP_WAIT_SEC 秒まで待つ）
            base.output_log(MODULE_NAME, "Waiting for Notifiers to stop...")
            deadline = time.time() + NOTIFIER_STOP_WAIT_SEC
            for t in t_notifiers:
                t.join(timeout=max(0.0, deadline - time.time()))
            alive = [t.name for t in t_notifiers if t.is_alive()]
            if alive:
                base.output_log(MODULE_NAME, f"Warning: Notifiers did not stop in time. Stop / pending notices may not have been sent. {alive}", log_file)

            t_metrics.join(timeout=5.0)
            t_mode.join(timeout=5.0)
            
        except Exception as e:
            base.output_log(MODULE_NAME, f"Warning: Worker join error: {e}")
    
    base.output_log(MODULE_NAME, "Operator Stopped Completely.")


########################################
# Entry Point (for Debug)
########################################
if __name__ == "__main__":
    print(f"{MODULE_NAME} Run Standalone.")
    main_loop()