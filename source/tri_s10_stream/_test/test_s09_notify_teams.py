# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [Notify: Teams]
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（Operator から移した Teams のカード）
########################################
tri_s09_notify_teams を、送信をモックにして確かめるテスト

    確認すること
      1. periodic：start / periodic / stop のカード（タイトル・facts・Device Info・Resource Monitor・Trigger Metrics）
         diff_keys のキーは前回送ったときからの差（数値でなければ「差分不可」）。items と latest_item_date は1行
      2. ondemand：そのモジュールのメトリクス（notify_keys で絞る）と添える文。start / stop では送らない
      3. 環境変数：定期は WEBHOOK_URL、随時は WEBHOOK_URL_ONDEMAND。無ければ ValueError（Operator がその送り先を止める）
         随時の認証情報が1つも無ければ、定期と同じものを使う
      4. 送れなかったときは戻り値で知らせる（例外にしない）

実行: tri_s10_stream/ で  python -m unittest _test.test_s09_notify_teams -v
"""
import os
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src import tri_s00_supervise_base as base
from src import tri_s09_notify_teams as nt

DEV = {"dev_id": "D1", "dev_name": "Dev", "dev_ip": "1.2.3.4", "setsubi_id": "S", "setsubi_name": "SS",
       "kotei_id": "K", "kotei_name": "KK", "tateya_id": "T", "tateya_name": "TT", "hashira_id": "H", "hashira_name": "HH"}


def snap(metrics, system=None):
    return {"device_info": DEV, "pid": 7, "uptime_hour": 1.5, "status": "Running",
            "system": system if system is not None else {"cpu": "5 %", "mem": "1G", "disk": "2G", "dirs": {"Log Dir": "1 MB"}},
            "metrics": metrics}


def facts(card):
    return [(f["name"], f["value"]) for f in card["sections"][0]["facts"]]


class TestTeams(unittest.TestCase):
    def setUp(self):
        self.sent = []
        self.ok = True
        p = mock.patch.object(nt, "send_teams_card", side_effect=self._send)
        p.start()
        self.addCleanup(p.stop)
        p = mock.patch.object(base, "output_log")
        p.start()
        self.addCleanup(p.stop)
        self.env = {"WEBHOOK_URL": "http://p", "WEBHOOK_URL_ONDEMAND": "http://o", "COMPUTERNAME": "HOST1"}
        for k in ("WEBHOOK_TENANT_ID", "WEBHOOK_CLIENT_ID", "WEBHOOK_CLIENT_SECRET", "WEBHOOK_ONDEMAND_TENANT_ID",
                  "WEBHOOK_ONDEMAND_CLIENT_ID", "WEBHOOK_ONDEMAND_CLIENT_SECRET", "PROXY_URL"):
            self.env[k] = ""
        p = mock.patch.dict(os.environ, self.env)
        p.start()
        self.addCleanup(p.stop)
        self.conf = {"title_pfx": "[T]", "device_info_keys": ["dev_id"], "links": {"release_note": "http://r"},
                     "diff_keys": {"STREAM": ["total_*"], "FIND_SPO": ["items[*]"]}}

    def _send(self, url, proxy, card, webhook_token="", skip_ssl_verify=False):
        self.sent.append({"url": url, "card": card, "token": webhook_token, "skip": skip_ssl_verify})
        return self.ok

    def test_periodic_cards(self):
        st = {}
        self.assertEqual(nt.notify_periodic(self.conf, {"kind": "start", "snapshot": snap({})}, st), "start card sent")
        start = self.sent[0]["card"]
        self.assertEqual(self.sent[0]["url"], "http://p")
        self.assertEqual(start["sections"][0]["activityTitle"], "[T] TriEdge System Started")
        self.assertEqual(facts(start)[:2], [("Host", "HOST1"), ("端末", "D1  Dev  1.2.3.4")])
        self.assertEqual(start["potentialAction"][1]["targets"][0]["uri"], "http://r")

        m1 = {"STREAM": {"total_segments": 10, "last": "a"},
              "FIND_SPO": {"items[s/l]": 3, "latest_item_date[s/l]": "d", "x[q]": 1}}
        nt.notify_periodic(self.conf, {"kind": "periodic", "snapshot": snap(m1)}, st)
        m2 = {"STREAM": {"total_segments": 15, "last": "b", "total_text": "x"},
              "FIND_SPO": {"items[s/l]": 4, "latest_item_date[s/l]": "e", "x[q]": 2}}
        nt.notify_periodic(self.conf, {"kind": "periodic", "snapshot": snap(m2)}, st)
        card = self.sent[2]["card"]
        self.assertEqual(card["sections"][0]["activityTitle"], "[T] TriEdge Resource Monitor [Dev / 1.2.3.4]")
        self.assertEqual(card["sections"][0]["text"], "System Running Normally. (pid=7  uptime=1.5 hours)")
        self.assertEqual(facts(card), [
            ("Device Info", ""), ("- dev_id", "D1"), (" ", " "),
            ("Resource Monitor", ""), ("- CPU", "5 %"), ("- Memory", "1G"), ("- Storage (Drive)", "2G"), ("- (Log Dir)", "1 MB"),
            (" ", " "),
            ("Trigger Metrics", ""),
            ("FIND_SPO", ""), ("- items[s/l]", "+1　,　e"), ("- x[q]", "2"),
            ("STREAM", ""), ("- total_segments", "+5"), ("- last", "b"), ("- total_text", "x(差分不可)"),
        ])
        nt.notify_periodic(self.conf, {"kind": "stop", "snapshot": snap({})}, st)
        self.assertEqual(self.sent[3]["card"]["sections"][0]["activityTitle"], "[T] TriEdge System Stopped")

    def test_no_system_yet(self):
        nt.notify_periodic(self.conf, {"kind": "periodic", "snapshot": snap({}, system={})}, {})
        self.assertIn(("- CPU", "-"), facts(self.sent[0]["card"]))

    def test_ondemand_card(self):
        st = {}
        conf = dict(self.conf, notify_keys={"STREAM": ["last*"]})
        self.assertEqual(nt.notify_ondemand(conf, {"kind": "start", "snapshot": snap({})}, st), "start: nothing to send")
        self.assertEqual(self.sent, [])
        m = {"STREAM": {"total_segments": 1, "last_a": 2, "last_b": 3}, "ACT_S3": {"k": 1}}
        ret = nt.notify_ondemand(conf, {"kind": "ondemand", "module": "STREAM", "messages": ["m1", "m2"], "snapshot": snap(m)}, st)
        self.assertEqual(ret, "Sent: STREAM {'last_a': 2, 'last_b': 3}")
        card = self.sent[0]["card"]
        self.assertEqual(self.sent[0]["url"], "http://o")
        self.assertEqual(card["sections"][0]["activityTitle"], "[T] TriEdge Notice [Dev] STREAM")
        self.assertEqual(card["sections"][0]["text"], "m1\n\nm2")
        self.assertEqual(facts(card), [("Device Info", ""), ("- dev_id", "D1"), (" ", " "),
                                       ("STREAM", ""), ("- last_a", "2"), ("- last_b", "3")])
        nt.notify_ondemand(conf, {"kind": "ondemand", "module": "ACT_S3", "messages": [], "snapshot": snap(m)}, st)
        self.assertEqual(self.sent[1]["card"]["sections"][0]["text"], "On-Demand Notice from ACT_S3.")
        self.assertIn(("- k", "1"), facts(self.sent[1]["card"]))   # notify_keys の無いモジュールは全キー

    def test_missing_url_is_config_error(self):
        with mock.patch.dict(os.environ, {"WEBHOOK_URL": "", "WEBHOOK_URL_ONDEMAND": ""}):
            with self.assertRaises(ValueError):
                nt.notify_periodic(self.conf, {"kind": "start", "snapshot": snap({})}, {})
            with self.assertRaises(ValueError):
                nt.notify_ondemand(self.conf, {"kind": "start", "snapshot": snap({})}, {})
        for bad in ({"diff_keys": []}, {"device_info_keys": "dev_id"}, {"links": []}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                nt.notify_periodic(dict(self.conf, **bad), {"kind": "start", "snapshot": snap({})}, {})

    def test_oauth_credentials(self):
        with mock.patch.dict(os.environ, {"WEBHOOK_TENANT_ID": "t", "WEBHOOK_CLIENT_ID": "c", "WEBHOOK_CLIENT_SECRET": "s"}), \
             mock.patch.object(nt, "get_webhook_token", side_effect=lambda t, c, s, p, k: f"tok-{t}-{c}") as gt:
            nt.notify_ondemand(self.conf, {"kind": "ondemand", "module": "M", "messages": [], "snapshot": snap({})}, {})
            self.assertEqual(self.sent[-1]["token"], "tok-t-c")   # 随時の認証情報が無ければ定期と同じもの
            with mock.patch.dict(os.environ, {"WEBHOOK_ONDEMAND_TENANT_ID": "ot", "WEBHOOK_ONDEMAND_CLIENT_ID": "oc",
                                              "WEBHOOK_ONDEMAND_CLIENT_SECRET": "os"}):
                nt.notify_ondemand(self.conf, {"kind": "ondemand", "module": "M", "messages": [], "snapshot": snap({})}, {})
                self.assertEqual(self.sent[-1]["token"], "tok-ot-oc")
            self.assertEqual(gt.call_count, 2)

    def test_send_failed_returns_text(self):
        self.ok = False
        self.assertEqual(nt.notify_periodic(self.conf, {"kind": "stop", "snapshot": snap({})}, {}), "stop card send failed")
        self.assertTrue(nt.notify_ondemand(self.conf, {"kind": "ondemand", "module": "M", "snapshot": snap({})}, {})
                        .startswith("Send Failed: M"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
