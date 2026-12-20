# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Notify Common [Operator の通知の共通部品]
# Ver: 01.b.20261220    By: IWATA,Y.'s Agent AI
# Mod: pair_bracket_lines で、"名前[グループ].項目" と "名前.項目" の形のキーを、名前（とグループ）ごとに1行にまとめる
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（値の出どころの確かめ・読み取りは SQLite と SPO の通知で、メトリクスの並べ方は Operator で重複していたもの）
########################################
Operator が呼ぶ通知のモジュール（tri_s09_notify_*）が共通で使う部品集

主要関数:
check_source / resolve_source   # 設定に書いた「値の出どころ」を確かめる・今の値を取り出す。
match_key_patterns              # メトリクスのキーが、"*" だけをワイルドカードにしたパターンのどれかに一致するか。
pair_bracket_lines              # 1モジュールのメトリクスを、表示する行（キー, 表示文字列）に並べる。
make_metrics_text               # 全モジュールのメトリクスを、Teams の定期通知と同じ並びの文にする。
unknown_keys                    # 設定の辞書のうち、知らないキー（"##" で始まるものは除く）を返す。

位置づけ: tri_s09_operator と、tri_s09_notify_teams / tri_s09_notify_sqlite / SPO の通知から呼ばれる。
設計意図: 標準ライブラリだけを使い、base に頼らない（別のフォルダの通知のモジュールからも読み込めるように）。

[通知のモジュールの形]（Operator の notifiers に module を書いて使う）
    notify_periodic(config, event, state) / notify_ondemand(config, event, state)
        config : notifiers の1件の共通の項目に、periodic / ondemand のブロックの項目を重ねたもの
        event  : {"kind": "start" / "periodic" / "stop" / "ondemand", "snapshot": 稼働状況,
                  "module": モジュール名（ondemand）, "messages": [添える文, ...]（ondemand）}
        state  : 呼び出しをまたいで使える辞書（送り先・periodic / ondemand ごとに別）
        戻り値 : 文字列ならログに出す
        例外   : 設定の誤りは ValueError（最初の呼び出し＝start なら、その送り先のその通知だけを止める）
    CONFIG_KEYS = {"common": {...}, "periodic": {...}, "ondemand": {...}}（任意。設定の知らないキーを見つけるのに使う）
"""
MODULE_NAME = "NOTIFY_COMMON"

"""standard library"""
import re
from   typing import Any, Dict, Iterable, List, Tuple


# event の kind
KIND_START    = "start"
KIND_PERIODIC = "periodic"
KIND_STOP     = "stop"
KIND_ONDEMAND = "ondemand"

# 値の出どころ（そのまま使える値の名前）。ほかに device.<key> / system.<key> / metrics.<モジュール>.<キー>
SOURCES = ("status", "updated_at", "uptime_hour", "uptime_sec", "pid", "metrics_text")


def check_source(spec: Any, where: str) -> str:
    """値の出どころの書き方を確かめて返す。合わなければ ValueError"""
    if not isinstance(spec, str) or not spec:
        raise ValueError(f"{where}: {spec!r} must be a string")
    if spec in SOURCES:
        return spec
    head, _, rest = spec.partition(".")
    if head in ("device", "system") and rest:
        return spec
    if head == "metrics" and "." in rest and all(rest.split(".", 1)):
        return spec
    raise ValueError(f"{where}: {spec!r} must be one of {list(SOURCES)}, "
                     f"device.<key>, system.<key> or metrics.<module>.<key>")


def resolve_source(spec: str, snapshot: Dict[str, Any]) -> Any:
    """値の出どころから、今の値を取り出す（無ければ None）"""
    if spec in SOURCES:
        return snapshot.get(spec)
    head, _, rest = spec.partition(".")
    if head == "device":
        return (snapshot.get("device_info") or {}).get(rest)
    if head == "system":
        return (snapshot.get("system") or {}).get(rest)
    module, key = rest.split(".", 1)   # キーに "." を含んでもよい（例 upload_period[...].successes）
    return ((snapshot.get("metrics") or {}).get(module) or {}).get(key)


def match_key_patterns(patterns: Iterable[str], key: str) -> bool:
    """
    キーがパターンのいずれかに一致するか（diff_keys / notify_keys 用）
    "*" だけをワイルドカード（任意の文字列）とし、ほかの文字（"[" "]" 等）はそのまま比べる
    （標準の fnmatch は "[" "]" を文字クラスとして扱うため、items[site/list] のようなキーと相性が悪い）
    """
    for pat in patterns:
        regex = "^" + "(?:.*)".join(re.escape(p) for p in pat.split("*")) + "$"
        if re.match(regex, key):
            return True
    return False


def pair_bracket_lines(mod_metrics: Dict[str, Any], val_str: Dict[str, str]) -> List[Tuple[str, str]]:
    """
    1モジュールのメトリクスを、表示する行（キー, 表示文字列）のリストにする
    "prefix[識別子]" 形式のキー（items[site/list] 等）は識別子ごとにまとめ、items と latest_item_date は1行にする
    "名前[グループ].項目" / "名前.項目" 形式のキー（upload_period["A"].successes 等）は、名前（とグループ）ごとに
    1行にまとめ、"項目=値" を2つの空白で並べる（例 upload_period["A"]: successes=5  failures=0）
    Mod: 2026.12.20    By: IWATA,Y.'s Agent AI（"名前[グループ].項目" / "名前.項目" のまとめを追加）
    """
    groups: Dict[str, Dict[str, str]] = {}   # 識別子 -> {prefix: 表示文字列}
    order: List[str] = []                    # 識別子の初出順（表示順の安定化のため）
    items_by_name: Dict[str, List[str]] = {} # "名前[グループ]" / "名前" -> ["項目=値", ...]（初出順）
    lines: List[Tuple[str, str]] = []
    for k in mod_metrics:
        d = re.match(r'^(\w+(?:\[.+\])?)\.(\w+)$', k)
        if d:
            items_by_name.setdefault(d.group(1), []).append(f"{d.group(2)}={val_str[k]}")
            continue
        m = re.match(r'^(\w+)\[(.+)\]$', k)
        if m:
            prefix, ident = m.group(1), m.group(2)
            if ident not in groups:
                groups[ident] = {}
                order.append(ident)
            groups[ident][prefix] = val_str[k]
        else:
            lines.append((k, val_str[k]))
    for ident in order:
        parts = groups[ident]
        items_part = parts.get("items")
        date_part  = parts.get("latest_item_date")
        if items_part is not None and date_part is not None:
            lines.append((f"items[{ident}]", f"{items_part}　,　{date_part}"))
        else:
            for prefix, val in parts.items():   # ペアの片方しか無い場合は、キーごとに個別の行として出す
                lines.append((f"{prefix}[{ident}]", val))
    for name, items in items_by_name.items():
        lines.append((name, "  ".join(items)))
    return lines


def make_metrics_text(all_metrics: Dict[str, Dict[str, Any]]) -> str:
    """全モジュールのメトリクスを、モジュール名の見出し + "- キー: 値" の文にする（SYSTEM は除く。値は累計のまま）"""
    lines: List[str] = []
    for mod_name, mod_metrics in sorted(all_metrics.items()):
        if mod_name == "SYSTEM":
            continue
        lines.append(mod_name)
        for name, value in pair_bracket_lines(mod_metrics, {k: f"{v}" for k, v in mod_metrics.items()}):
            lines.append(f"- {name}: {value}")
    return "\n".join(lines)


def unknown_keys(conf: Dict[str, Any], allowed: Iterable[str]) -> List[str]:
    """設定の辞書のうち、allowed に無いキーを返す（"##" で始まるキー＝コメントは除く）"""
    allowed_set = set(allowed)
    return [k for k in conf if not str(k).startswith("##") and k not in allowed_set]
