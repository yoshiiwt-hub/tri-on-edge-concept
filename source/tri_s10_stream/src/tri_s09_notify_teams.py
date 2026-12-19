# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Notify Module [Teams]
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（Operator の Teams の定期通知・オンデマンド通知を移した。カードの内容は変えない）
########################################
Operator の通知（notifiers）の送り先のうち、Teams（Webhook）にカードを送るもの

主要関数:
notify_periodic   # 起動・定期（稼働状況とメトリクス）・停止のカードを送る。
notify_ondemand   # トリガーからの通知の要求（base.metrics_notify）を、そのモジュールのメトリクスと一緒に送る。
send_teams_card   # Webhook に MessageCard を送る（プロキシ・Entra ID の認証・証明書の検証を省く設定に対応）。
make_payload      # MessageCard を作る。

位置づけ: tri_s09_operator が、設定 notifiers に module: "src.tri_s09_notify_teams" と書いたときに読み込んで呼ぶ。
設計意図: 標準ライブラリ（urllib）だけで送り、プロキシや Entra ID の認証が必要な環境でも追加のライブラリなしで動くようにする。
前提・制約: Webhook の URL と認証情報は環境変数で渡す（設定には書かない）。
    定期  : WEBHOOK_URL / WEBHOOK_TENANT_ID / WEBHOOK_CLIENT_ID / WEBHOOK_CLIENT_SECRET
    随時  : WEBHOOK_URL_ONDEMAND / WEBHOOK_ONDEMAND_TENANT_ID / ..._CLIENT_ID / ..._CLIENT_SECRET
            （随時の認証情報が1つも無ければ、定期と同じものを使う）。PROXY_URL（任意）

[設定]（01_operator.json の notifiers の1件）
    共通     : title_pfx（タイトルの前に付ける文字）/ skip_ssl_verify（証明書の検証を省く。既定 false）/
               device_info_keys（"Device Info" に出す端末情報のキー）/ links（control_panel / release_note の URL）
    periodic : interval_sec（Operator が使う）/ diff_keys（{モジュール名: [キーのパターン]}。前回送ったときからの差を出す）
    ondemand : min_interval_sec / modules（Operator が使う）/ notify_keys（{モジュール名: [キーのパターン]}。送るキーを絞る）
    共通の項目は periodic / ondemand のブロックに書くと、そちらが優先される
"""
MODULE_NAME = "NOTIFY_TEAMS"

"""standard library"""
from   datetime import datetime as dt
import json
import os
import ssl             # Webhook（自己署名証明書環境向け、検証スキップオプション用）
import sys
import threading
import time
import traceback
from   typing   import Any, Dict, List, Optional, Sequence, Tuple
import urllib.error    # Webhook
import urllib.parse    # Webhook OAuth token取得
import urllib.request  # Webhook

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

"""system dir, file"""
log_file = base.get_log_path()


# 設定の知らないキーを見つけるのに使う（Operator が見る）
CONFIG_KEYS = {
    "common"  : {"title_pfx", "skip_ssl_verify", "device_info_keys", "links"},
    "periodic": {"diff_keys"},
    "ondemand": {"notify_keys"},
}


########################################
# Webhook OAuth (Entra ID Client Credentials)
########################################
# IT部門からの案内: incoming webhook廃止に伴い、Power Automateの Microsoft Teams Webhookコネクタへ切替。
# あわせて発行されたクライアントID・シークレットを使い、Entra IDのクライアントクレデンシャルズフローで
# アクセストークンを取得し、Webhook呼び出し時にBearerトークンとして付与する。
# 秘匿情報（tenant_id, client_id, client_secret）は環境変数で管理する（WEBHOOK_URLと同じ方針。設定ファイルには書かない）。
# トークン有効期限は通常1時間。高頻度送信でも毎回取り直さないよう、有効期限内はキャッシュを使い回す。
# 定期通知とオンデマンド通知で別の認証情報を使えるよう、キャッシュは (tenant_id, client_id) ごとに持つ。
_webhook_token_lock = threading.Lock()
_webhook_token_cache: Dict[Tuple[str, str], Dict[str, Any]] = {}

# 自己署名証明書環境（社内プロキシによるSSLインスペクション等）向けの、検証スキップ用コンテキスト。
# 設定の skip_ssl_verify が true の場合のみ使用する（requests の verify=False と同じ位置づけの、環境対応オプション）。
_INSECURE_SSL_CONTEXT = ssl.create_default_context()
_INSECURE_SSL_CONTEXT.check_hostname = False
_INSECURE_SSL_CONTEXT.verify_mode = ssl.CERT_NONE


def _build_webhook_opener(proxy_url: str = "", skip_ssl_verify: bool = False) -> "urllib.request.OpenerDirector":
    """Webhook呼び出し用のurllib openerを組み立てる（プロキシ・SSL検証スキップの両対応）"""
    handlers = []
    if proxy_url:
        handlers.append(urllib.request.ProxyHandler({'http': proxy_url, 'https': proxy_url}))
    if skip_ssl_verify:
        handlers.append(urllib.request.HTTPSHandler(context=_INSECURE_SSL_CONTEXT))
    return urllib.request.build_opener(*handlers)


def get_webhook_token(tenant_id: str, client_id: str, client_secret: str, proxy_url: str = "",
                       skip_ssl_verify: bool = False) -> str:
    """
    Entra IDからWebhook呼び出し用アクセストークンを取得する（キャッシュ有効期限内は再取得しない）
    Mod: 2026.10.01    By: IWATA, Y.'s Agent AI（キャッシュを (tenant_id, client_id) ごとに分けた）
    Args:
        tenant_id, client_id, client_secret: Entra IDアプリ登録の情報（環境変数から渡す想定）
        proxy_url: 社内プロキシ（省略可）
        skip_ssl_verify: True の場合、SSL証明書検証をスキップする（社内プロキシのSSLインスペクションで
                          自己署名証明書エラーになる環境向けの一時的な回避策。既定は False＝通常通り検証する）
    Returns:
        str: アクセストークン（取得失敗時は空文字）
    """
    with _webhook_token_lock:
        cache = _webhook_token_cache.get((tenant_id, client_id), {})
        if cache.get("access_token") and time.time() < cache.get("expires_at", 0.0):
            return cache["access_token"]

        if not (tenant_id and client_id and client_secret):
            return ""

        try:
            token_url = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
            body = urllib.parse.urlencode({
                "grant_type"   : "client_credentials",
                "client_id"    : client_id,
                "client_secret": client_secret,
                "scope"        : "https://service.flow.microsoft.com//.default",  # スラッシュ2連続が正（ドキュメント通り）
            }).encode("utf-8")

            opener = _build_webhook_opener(proxy_url, skip_ssl_verify)

            req = urllib.request.Request(
                token_url, data=body,
                headers={"Content-Type": "application/x-www-form-urlencoded"}
            )
            with opener.open(req, timeout=10) as res:
                token_res = json.loads(res.read().decode("utf-8"))

            access_token = token_res.get("access_token", "")
            expires_in   = float(token_res.get("expires_in", 3600))
            if access_token:
                _webhook_token_cache[(tenant_id, client_id)] = {
                    "access_token": access_token,
                    "expires_at"  : time.time() + expires_in - 60,  # 60秒の安全マージン
                }
            return access_token

        except Exception as e:
            base.output_log(MODULE_NAME, f"Webhook Token Error: {e}")
            return ""


def send_teams_card(webhook_url: str, proxy_url: str, card_data: dict,
                     webhook_token: str = "", skip_ssl_verify: bool = False) -> bool:
    """Teams Webhook にMessageCardを送信する（Requestsライブラリを使わず、urllibのみでProxy対応）
    webhook_token指定時は Authorization: Bearer ヘッダーを付与する（Entra ID認証必須の環境向け）
    skip_ssl_verify: True の場合、SSL証明書検証をスキップする（get_webhook_tokenと同じ位置づけ）
    Mod: 2026.10.01    By: IWATA, Y.'s Agent AI（複数スレッドから送るため、install_opener（プロセス全体の設定）を
         やめて opener.open() で送るよう変更。送信できたかを bool で返す）
    """
    if not webhook_url:
        return False

    try:
        opener = _build_webhook_opener(proxy_url, skip_ssl_verify)
        json_data = json.dumps(card_data).encode("utf-8")  # BOM無し（BOM付きだとAPI Management等のゲートウェイでリクエストが拒否される場合がある）
        headers = {"Content-Type": "application/json"}
        if webhook_token:
            headers["Authorization"] = f"Bearer {webhook_token}"
        req = urllib.request.Request(
            webhook_url,
            data=json_data,
            headers=headers
        )
        with opener.open(req, timeout=10): pass

    except Exception as e:
        base.output_log(MODULE_NAME, f"Teams Send Error: {e}")
        return False
    return True


########################################
# Card
########################################

def _join_fact_sections(*sections: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """
    セクション（factリスト）同士を、空行代わりのスペーサー行を挟んで結合する。
    通常の空文字factは高さ0で潰れてしまい見た目に空行として現れなかったため、
    半角スペースを1つだけ入れたfactをスペーサーとして使っている。
    空のセクション（device_info_keys未設定時のDevice Info等）はスペーサーごと省略する。
    """
    _spacer = {"name": " ", "value": " "}
    non_empty = [s for s in sections if s]
    result: List[Dict[str, str]] = []
    for i, sec in enumerate(non_empty):
        if i > 0:
            result.append(_spacer)
        result.extend(sec)
    return result


def _device_info_facts(device_info: Dict[str, Any], device_info_keys: Sequence[str]) -> List[Dict[str, str]]:
    """"Device Info" セクションの facts を作る（device_info_keys が空ならセクションごと省略＝空リスト）"""
    facts: List[Dict[str, str]] = []
    if device_info_keys:
        facts.append({"name": "Device Info", "value": ""})
        for _k in device_info_keys:
            facts.append({"name": f"- {_k}", "value": str(device_info.get(_k, "-"))})
    return facts


def make_payload(title: str, text: str, color: str = "0076D7",
                 facts: Optional[List[Dict[str, str]]] = None,
                 links: Optional[Dict[str, str]] = None) -> dict:
    """Teams 用の MessageCard を作る"""
    links = links or {}
    return {
        "@type": "MessageCard",
        "@context": "http://schema.org/extensions",
        "themeColor": color,
        "summary": title,
        "sections": [{
            "activityTitle": title,
            "activitySubtitle": f"{dt.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}",
            "text": text,
            "facts": facts or [],
            "markdown": True
        }],
        "potentialAction": [
            {
                "@type": "OpenUri",
                "name": "管理画面",
                "targets": [{"os": "default", "uri": links.get("control_panel", "#")}]
            },
            {
                "@type": "OpenUri",
                "name": "リリースノート",
                "targets": [{"os": "default", "uri": links.get("release_note", "#")}]
            }
        ]
    }


def _start_card(conf: Dict[str, Any], device_info: Dict[str, Any]) -> dict:
    """起動のカード"""
    return make_payload(
        f"{conf['title_pfx']} TriEdge System Started",
        "Operator Module has Started.",
        "00FF00",
        [
            {"name": "Host"   , "value": os.environ.get('COMPUTERNAME', 'Unknown')},
            {"name": "端末"   , "value": f"{device_info.get('dev_id')}  {device_info.get('dev_name')}  {device_info.get('dev_ip')}"},
            {"name": "設備", "value": f"{device_info.get('setsubi_id')}  {device_info.get('setsubi_name')}"},
            {"name": "工程"  , "value": f"{device_info.get('kotei_id')}  {device_info.get('kotei_name')}"},
            {"name": "建屋" , "value": f"{device_info.get('tateya_id')}  {device_info.get('tateya_name')}"},
            {"name": "最寄り柱", "value": f"{device_info.get('hashira_id')}  {device_info.get('hashira_name')}"},
        ],
        conf["links"]
    )


def _monitor_card(conf: Dict[str, Any], snapshot: Dict[str, Any], prev_metrics: Dict[str, Dict[str, Any]]) -> dict:
    """定期のカード（Device Info / Resource Monitor / Trigger Metrics）。diff_keys のキーは前回送ったときからの差を出す"""
    device_info = snapshot.get("device_info") or {}
    res = snapshot.get("system") or {"cpu": "-", "mem": "-", "disk": "-", "dirs": {}}

    # ---- "Resource Monitor" セクション（dirs は metrics_collector.watch_dirs の各フォルダの「サイズ + ファイル数」）----
    resource_facts = [
        {"name": "Resource Monitor", "value": ""},
        {"name": "- CPU", "value": res.get("cpu", "-")},
        {"name": "- Memory", "value": res.get("mem", "-")},
        {"name": "- Storage (Drive)", "value": res.get("disk", "-")},
    ]
    for _dir_name, _dir_value in (res.get("dirs") or {}).items():
        resource_facts.append({"name": f"- ({_dir_name})", "value": _dir_value})

    # ---- "Trigger Metrics" セクション ----
    # facts の value の中の改行や Markdown は Teams で表示されないため、1行 = 1つの fact にする。
    # name の先頭の半角スペースは Teams で消えるため、インデント代わりに "- " を付ける
    metrics_facts = [{"name": "Trigger Metrics", "value": ""}]
    for mod_name, mod_metrics in sorted((snapshot.get("metrics") or {}).items()):
        prev_mod_metrics = prev_metrics.get(mod_name, {})
        patterns = conf["diff_keys"].get(mod_name, [])
        _val_str: Dict[str, str] = {}
        for k, v in mod_metrics.items():
            if nc.match_key_patterns(patterns, k):
                # diff_keys のキーは、前回送ったときからの差を出す（累計値は base 側に残り続ける）
                try:
                    _val_str[k] = f"+{v - prev_mod_metrics.get(k, 0)}"
                except TypeError:
                    _val_str[k] = f"{v}(差分不可)"   # 数値でないキーを diff_keys に指定した場合（設定ミスに気付けるよう明示）
            else:
                _val_str[k] = f"{v}"
        metrics_facts.append({"name": mod_name, "value": ""})
        for _line_name, _line_value in nc.pair_bracket_lines(mod_metrics, _val_str):
            metrics_facts.append({"name": f"- {_line_name}", "value": _line_value})

    return make_payload(
        f"{conf['title_pfx']} TriEdge Resource Monitor [{device_info.get('dev_name')} / {device_info.get('dev_ip')}]",
        f"System Running Normally. (pid={snapshot.get('pid')}  uptime={snapshot.get('uptime_hour')} hours)",
        "0076D7",
        _join_fact_sections(_device_info_facts(device_info, conf["device_info_keys"]), resource_facts, metrics_facts),
        conf["links"]
    )


def _stop_card(conf: Dict[str, Any]) -> dict:
    """停止のカード"""
    return make_payload(
        f"{conf['title_pfx']} TriEdge System Stopped",
        "Operator Module has Stopped.",
        "FFA500",
        links=conf["links"]
    )


def _ondemand_card(conf: Dict[str, Any], snapshot: Dict[str, Any], mod_name: str,
                   messages: List[str]) -> Tuple[dict, Dict[str, Any]]:
    """随時のカード（そのモジュールのメトリクスを notify_keys で絞って載せる）。戻り値: (カード, 載せた値)"""
    device_info = snapshot.get("device_info") or {}
    mod_metrics = (snapshot.get("metrics") or {}).get(mod_name, {})
    patterns = conf["notify_keys"].get(mod_name)
    values = {k: v for k, v in mod_metrics.items() if patterns is None or nc.match_key_patterns(patterns, k)}

    metrics_facts = [{"name": mod_name, "value": ""}]
    for k, v in values.items():
        metrics_facts.append({"name": f"- {k}", "value": str(v)})

    text = "\n\n".join(messages) if messages else f"On-Demand Notice from {mod_name}."
    card = make_payload(
        f"{conf['title_pfx']} TriEdge Notice [{device_info.get('dev_name', '-')}] {mod_name}",
        text,
        "0076D7",
        _join_fact_sections(_device_info_facts(device_info, conf["device_info_keys"]), metrics_facts),
        conf["links"]
    )
    return card, values


########################################
# Notify Functions（Operator から呼ばれる）
########################################

def _load_conf(config: Dict[str, Any], channel: str) -> Dict[str, Any]:
    """設定と環境変数を確かめて返す（最初の呼び出しで1回）。Webhook の URL が無ければ ValueError"""
    if channel == "periodic":
        url_env = "WEBHOOK_URL"
        cred = [os.environ.get(k, "") for k in ("WEBHOOK_TENANT_ID", "WEBHOOK_CLIENT_ID", "WEBHOOK_CLIENT_SECRET")]
    else:
        url_env = "WEBHOOK_URL_ONDEMAND"
        cred = [os.environ.get(k, "") for k in ("WEBHOOK_ONDEMAND_TENANT_ID", "WEBHOOK_ONDEMAND_CLIENT_ID",
                                                 "WEBHOOK_ONDEMAND_CLIENT_SECRET")]
        if not any(cred):   # 随時の認証情報が1つも無ければ、定期と同じものを使う
            cred = [os.environ.get(k, "") for k in ("WEBHOOK_TENANT_ID", "WEBHOOK_CLIENT_ID", "WEBHOOK_CLIENT_SECRET")]
    webhook_url = os.environ.get(url_env, "")
    if not webhook_url:
        raise ValueError(f"environment variable {url_env} is not set")

    keys_key = "diff_keys" if channel == "periodic" else "notify_keys"
    def _get(key: str, default: Any) -> Any:   # 書いていない・null なら既定（空のリスト等の型の誤りは下で知らせる）
        value = config.get(key)
        return default if value is None else value
    pattern_map      = _get(keys_key, {})
    device_info_keys = _get("device_info_keys", [])
    links            = _get("links", {})
    if not isinstance(pattern_map, dict):
        raise ValueError(f"{keys_key} must be a dict {{module: [pattern, ...]}}")
    if not isinstance(device_info_keys, list):
        raise ValueError("device_info_keys must be a list")
    if not isinstance(links, dict):
        raise ValueError("links must be a dict")
    return {
        "webhook_url"     : webhook_url,
        "cred"            : cred,
        "use_oauth"       : all(cred),
        "proxy_url"       : os.environ.get("PROXY_URL", ""),
        "title_pfx"       : str(config.get("title_pfx", "") or ""),
        "skip_ssl_verify" : bool(config.get("skip_ssl_verify", False)),
        "device_info_keys": device_info_keys,
        "links"           : links,
        keys_key          : pattern_map,
    }


def _send(conf: Dict[str, Any], card: dict) -> bool:
    tok = get_webhook_token(*conf["cred"], conf["proxy_url"], conf["skip_ssl_verify"]) if conf["use_oauth"] else ""
    return send_teams_card(conf["webhook_url"], conf["proxy_url"], card, webhook_token=tok,
                           skip_ssl_verify=conf["skip_ssl_verify"])


def notify_periodic(config: Dict[str, Any], event: Dict[str, Any], state: Dict[str, Any]) -> str:
    """
    起動・定期・停止のカードを Teams に送る（環境変数 WEBHOOK_URL）
        start   : 起動のカード（設定を確かめる。WEBHOOK_URL が無ければ ValueError）
        periodic: 稼働状況とメトリクスのカード。diff_keys のキーは前回送ったときからの差
        stop    : 停止のカード
    """
    if "conf" not in state:
        state["conf"] = _load_conf(config, "periodic")
        state["prev_metrics"] = {}
        base.output_log(MODULE_NAME, f"periodic use_webhook_oauth={state['conf']['use_oauth']}  "
                                     f"skip_ssl_verify={state['conf']['skip_ssl_verify']}  "
                                     f"diff_keys={state['conf']['diff_keys']}", log_file)
    conf = state["conf"]
    kind = event.get("kind")
    snapshot = event.get("snapshot") or {}

    if kind == nc.KIND_START:
        card = _start_card(conf, snapshot.get("device_info") or {})
        ok = _send(conf, card)
        base.output_log(MODULE_NAME, f"System Started  {card}", log_file)
    elif kind == nc.KIND_STOP:
        ok = _send(conf, _stop_card(conf))
    else:
        card = _monitor_card(conf, snapshot, state["prev_metrics"])
        ok = _send(conf, card)
        state["prev_metrics"] = dict(snapshot.get("metrics") or {})   # 次回の差分計算のため、今回送った時点の値を残す
        res = snapshot.get("system") or {}
        base.output_log(MODULE_NAME, f"Resource Monitor (CPU:{res.get('cpu', '-')} Mem:{res.get('mem', '-')} "
                                     f"Disk:{res.get('disk', '-')})", log_file)
        all_metrics = {"SYSTEM": res, **(snapshot.get("metrics") or {})}
        base.output_log(MODULE_NAME, f"Trigger Metrics: {all_metrics}", log_file)
    return f"{kind} card {'sent' if ok else 'send failed'}"


def notify_ondemand(config: Dict[str, Any], event: Dict[str, Any], state: Dict[str, Any]) -> str:
    """
    トリガーからの通知の要求を Teams に送る（環境変数 WEBHOOK_URL_ONDEMAND）
        start   : 設定を確かめるだけ（WEBHOOK_URL_ONDEMAND が無ければ ValueError）
        ondemand: そのモジュールのメトリクス（notify_keys で絞る）と、添える文を送る
        stop    : 何もしない
    """
    if "conf" not in state:
        state["conf"] = _load_conf(config, "ondemand")
        base.output_log(MODULE_NAME, f"ondemand use_webhook_oauth={state['conf']['use_oauth']}  "
                                     f"skip_ssl_verify={state['conf']['skip_ssl_verify']}  "
                                     f"notify_keys={state['conf']['notify_keys']}", log_file)
    conf = state["conf"]
    if event.get("kind") != nc.KIND_ONDEMAND:
        return f"{event.get('kind')}: nothing to send"
    mod_name = str(event.get("module"))
    card, values = _ondemand_card(conf, event.get("snapshot") or {}, mod_name, list(event.get("messages") or []))
    if _send(conf, card):
        return f"Sent: {mod_name} {values}"
    return f"Send Failed: {mod_name} {values}"
