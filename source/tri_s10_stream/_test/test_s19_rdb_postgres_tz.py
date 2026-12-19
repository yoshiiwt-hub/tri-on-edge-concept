# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
"""
########################################
# Unit Test [PostgreSQL の時刻（タイムゾーン）]
# Ver: 01.b.20261218    By: IWATA,Y.'s Agent AI
# Mod: tri_s12_act_rdb_alive の削除に合わせ、alive の表の列の型の確認を外した（time 列の確認は test_ddl_time_is_timestamptz）
########################################
Run from tri_s10_stream: python -m unittest _test.test_s19_rdb_postgres_tz -v

前半（TestPgTimezoneUnit）は PostgreSQL 無しで動く（pg8000 の接続はモック）。
後半（TestPgTimezoneReal）は、環境変数 TRIEDGE_TEST_PG に接続先を書いたときだけ動く（無ければスキップ）。
    TRIEDGE_TEST_PG=host,port,dbname,user,password
    テスト用の DB を使うこと（public スキーマに triedge_tz_test_* の表を作って消す）。
    サーバのタイムゾーンを UTC にしておくと、ずれが起きる条件で確かめられる。
"""
from datetime import datetime, timedelta, timezone
import importlib.util
import os
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
JST  = timezone(timedelta(hours=9))


def load_rdb():
    """tri_s19_rdb_postgres を、base をモックにして読み込む（pg8000 は本物）"""
    base = Mock()
    base.get_work_sub_dirs.return_value = {}
    for _f in ("get_system_root", "get_log_dir", "get_log_path", "get_work_dir"):
        getattr(base, _f).return_value = ""
    src = types.ModuleType("src")
    src.__path__ = [str(ROOT / "src")]
    src.tri_s00_supervise_base = base
    with patch.dict(sys.modules, {"src": src, "src.tri_s00_supervise_base": base}):
        spec = importlib.util.spec_from_file_location(
            "tri_s19_rdb_postgres_tz_test", ROOT / "src" / "it_rdb" / "tri_s19_rdb_postgres.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    return mod


class FakeConn:
    """接続のタイムゾーンを持たせるだけの接続（属性を自由に付けられる）"""


class TestPgTimezoneUnit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rdb = load_rdb()

    def _conn(self, tz):
        c = FakeConn()
        setattr(c, self.rdb._CONN_TZ_ATTR, tz)
        return c

    def test_ddl_time_is_timestamptz(self):
        """新しく作る表の time 列は TIMESTAMPTZ。型の確認は両方を通す"""
        self.assertEqual(self.rdb.COLDEF_TO_PG_DDL["time"], "TIMESTAMPTZ")
        self.assertIn("timestamp without time zone", self.rdb.COLDEF_TO_PG_INFO["time"])
        self.assertIn("timestamp with time zone", self.rdb.COLDEF_TO_PG_INFO["time"])

    def test_aware_to_naive_in_conn_tz(self):
        """tz 付きの時刻は、接続のタイムゾーンの tz なしの時刻になる"""
        conn = self._conn(JST)
        v = datetime(2026, 12, 17, 0, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(self.rdb.pg_from_db_value(conn, v), datetime(2026, 12, 17, 9, 0, 0))
        self.assertEqual(self.rdb.pg_from_db_value(conn, datetime(2026, 12, 17, 9, 0, tzinfo=JST)),
                         datetime(2026, 12, 17, 9, 0))
        conn_utc = self._conn(timezone.utc)
        self.assertEqual(self.rdb.pg_from_db_value(conn_utc, datetime(2026, 12, 17, 9, 0, tzinfo=JST)),
                         datetime(2026, 12, 17, 0, 0))

    def test_other_values_unchanged(self):
        """tz なしの時刻・文字・数・None はそのまま"""
        conn = self._conn(JST)
        naive = datetime(2026, 12, 17, 9, 0, 0)
        for v in (naive, "2026-12-17 09:00:00", 1, 1.5, None, b"x"):
            self.assertIs(self.rdb.pg_from_db_value(conn, v), v)

    def test_to_db_params(self):
        """execute に渡す並び（list / generator）を tuple にし、tz 付きの時刻だけ直す"""
        conn = self._conn(JST)
        aware = datetime(2026, 12, 17, 9, 0, tzinfo=JST)
        out = self.rdb.pg_to_db_params(conn, [1, "a", aware, None])
        self.assertEqual(out, (1, "a", datetime(2026, 12, 17, 9, 0), None))
        self.assertEqual(self.rdb.pg_to_db_params(conn, (x for x in [aware])), (datetime(2026, 12, 17, 9, 0),))

    def test_no_conn_tz_uses_local(self):
        """接続にタイムゾーンが無い（モック等）ときは、この PC のタイムゾーンにする"""
        aware = datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc)
        expect = aware.astimezone().replace(tzinfo=None)
        self.assertEqual(self.rdb.pg_from_db_value(Mock(), aware), expect)
        self.assertEqual(self.rdb.pg_from_db_value(FakeConn(), aware), expect)

    def test_resolve_timezone(self):
        """pg_timezone → PG_TIMEZONE → Asia/Tokyo。設定に空を書けば空（SET しない）"""
        r = self.rdb._resolve_pg_timezone
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PG_TIMEZONE", None)
            self.assertEqual(r({}), "Asia/Tokyo")
            self.assertEqual(r(), "Asia/Tokyo")
            self.assertEqual(r({"pg_timezone": "UTC"}), "UTC")
            self.assertEqual(r({"pg_timezone": ""}), "")
            os.environ["PG_TIMEZONE"] = "Europe/Berlin"
            self.assertEqual(r({}), "Europe/Berlin")
            self.assertEqual(r(), "Europe/Berlin")
            self.assertEqual(r({"pg_timezone": "UTC"}), "UTC")

    def _mock_connect(self, name="Asia/Tokyo", offset=32400):
        conn = FakeConn()
        cur = Mock()
        cur.fetchone.return_value = (name, offset)
        conn.cursor = Mock(return_value=cur)
        conn.close = Mock()
        return conn, cur

    def test_pg_connect_sets_timezone(self):
        """pg_connect は TimeZone を startup_params で渡し、接続にタイムゾーンを持たせる"""
        conn, cur = self._mock_connect()
        with patch.object(self.rdb.pg_dbapi, "connect", return_value=conn) as m:
            got = self.rdb.pg_connect({"pg_host": "h", "pg_user": "u"})
        self.assertIs(got, conn)
        self.assertEqual(m.call_args.kwargs["startup_params"], {"TimeZone": "Asia/Tokyo"})
        self.assertEqual(self.rdb._conn_tz(conn).utcoffset(datetime(2026, 12, 17)), timedelta(hours=9))

    def test_pg_connect_empty_timezone(self):
        """pg_timezone が空なら startup_params を渡さない（サーバの設定のまま）。タイムゾーンはサーバに聞く"""
        conn, cur = self._mock_connect("UTC", 0)
        with patch.object(self.rdb.pg_dbapi, "connect", return_value=conn) as m:
            self.rdb.pg_connect({"pg_timezone": ""})
        self.assertNotIn("startup_params", m.call_args.kwargs)
        self.assertEqual(self.rdb._conn_tz(conn).utcoffset(datetime(2026, 12, 17)), timedelta(0))

    def test_get_connection_sets_timezone(self):
        """get_connection（単発用）も PG_TIMEZONE を使う"""
        conn, cur = self._mock_connect()
        with patch.dict(os.environ, {"PG_TIMEZONE": "Asia/Tokyo"}), \
             patch.object(self.rdb.pg_dbapi, "connect", return_value=conn) as m:
            self.rdb.get_connection()
        self.assertEqual(m.call_args.kwargs["startup_params"], {"TimeZone": "Asia/Tokyo"})

    def test_unknown_zone_name_falls_back_to_offset(self):
        """名前で引けないとき（zoneinfo のデータが無い等）は、サーバに聞いたオフセットの固定のタイムゾーン"""
        conn, cur = self._mock_connect("No/Such_Zone", 32400)
        tz = self.rdb._query_session_tz(conn)
        self.assertEqual(tz.utcoffset(None), timedelta(hours=9))

    def test_query_failure_closes_conn(self):
        """接続後のタイムゾーンの問い合わせに失敗したら、接続を閉じて例外を返す"""
        conn, cur = self._mock_connect()
        cur.execute.side_effect = RuntimeError("boom")
        with patch.object(self.rdb.pg_dbapi, "connect", return_value=conn):
            with self.assertRaises(RuntimeError):
                self.rdb.pg_connect({})
        conn.close.assert_called_once()

    def test_fetch_diff_normalizes(self):
        """pg_fetch_diff（Find の差分取得）は、読んだ tz 付きの時刻を tz なしにそろえる"""
        conn = self._conn(JST)
        cur = Mock()
        cur.description = [("ts",), ("v",)]
        cur.fetchall.return_value = [(datetime(2026, 12, 17, 0, 0, tzinfo=timezone.utc), 1)]
        conn.cursor = Mock(return_value=cur)
        rows = self.rdb.pg_fetch_diff(conn, '"s"."t"', '"ts"', "2026-12-17 08:00:00", 10)
        self.assertEqual(rows, [{"ts": datetime(2026, 12, 17, 9, 0), "v": 1}])


def _real_config():
    v = os.getenv("TRIEDGE_TEST_PG", "")
    if not v:
        return None
    host, port, db, user, pw = (v.split(",") + [""] * 5)[:5]
    return {"pg_host": host, "pg_port": int(port or 5432), "pg_dbname": db, "pg_user": user, "pg_password": pw}


@unittest.skipUnless(_real_config(), "TRIEDGE_TEST_PG が無いのでスキップ（PostgreSQL の実機テスト）")
class TestPgTimezoneReal(unittest.TestCase):
    T_TS  = "triedge_tz_test_ts"     # TIMESTAMP（既存の表を想定）
    T_TZ  = "triedge_tz_test_tz"     # TIMESTAMPTZ（新しく作る表）

    @classmethod
    def setUpClass(cls):
        cls.rdb = load_rdb()
        cls.cfg = _real_config()
        conn = cls.rdb.pg_connect(dict(cls.cfg, pg_timezone="UTC"))
        cur = conn.cursor()
        cur.execute("SHOW TimeZone")
        cls.server_tz_note = cur.fetchone()[0]
        for t in (cls.T_TS, cls.T_TZ):
            cur.execute(f'DROP TABLE IF EXISTS "public"."{t}"')
        conn.commit()
        cls.rdb.pg_ensure_table(conn, "public", cls.T_TZ, {0: ["k", "int"], 1: ["ts", "time"]}, "")
        cur.execute(f'CREATE TABLE "public"."{cls.T_TS}" ("k" INT, "ts" TIMESTAMP)')
        conn.commit()
        conn.close()

    @classmethod
    def tearDownClass(cls):
        conn = cls.rdb.pg_connect(cls.cfg)
        cur = conn.cursor()
        for t in (cls.T_TS, cls.T_TZ):
            cur.execute(f'DROP TABLE IF EXISTS "public"."{t}"')
        conn.commit()
        conn.close()

    def setUp(self):
        conn = self.rdb.pg_connect(self.cfg)
        cur = conn.cursor()
        for t in (self.T_TS, self.T_TZ):
            cur.execute(f'DELETE FROM "public"."{t}"')
        conn.commit()
        conn.close()

    def _write(self, cfg, value):
        conn = self.rdb.pg_connect(cfg)
        cur = conn.cursor()
        for t in (self.T_TS, self.T_TZ):
            cur.execute(f'INSERT INTO "public"."{t}" ("k", "ts") VALUES (%s, %s)',
                        self.rdb.pg_to_db_params(conn, [1, value]))
        conn.commit()
        conn.close()

    def _read_jst(self):
        """どちらの表も、JST の壁時計の文字列で読む（TIMESTAMP はそのまま、TIMESTAMPTZ は JST に直す）"""
        conn = self.rdb.pg_connect(dict(self.cfg, pg_timezone="UTC"))
        cur = conn.cursor()
        cur.execute(f'SELECT to_char("ts", \'YYYY-MM-DD HH24:MI:SS\') FROM "public"."{self.T_TS}"')
        ts = cur.fetchone()[0]
        cur.execute(f'SELECT to_char("ts" AT TIME ZONE \'Asia/Tokyo\', \'YYYY-MM-DD HH24:MI:SS\') FROM "public"."{self.T_TZ}"')
        tz = cur.fetchone()[0]
        conn.close()
        return ts, tz

    def test_new_table_is_timestamptz(self):
        """pg_ensure_table が作った表の time 列は timestamp with time zone"""
        conn = self.rdb.pg_connect(self.cfg)
        self.assertEqual(self.rdb.pg_check_schema(conn, "public", self.T_TZ, {0: ["k", "int"], 1: ["ts", "time"]}, ""), [])
        cur = conn.cursor()
        cur.execute("SELECT data_type FROM information_schema.columns WHERE table_name=%s AND column_name='ts'", (self.T_TZ,))
        self.assertEqual(cur.fetchone()[0], "timestamp with time zone")
        conn.close()

    def test_aware_jst_both_columns(self):
        """dt.now(JST) のような tz 付きの時刻は、どちらの列にも JST の時刻で入る（サーバの TZ によらない）"""
        self._write(self.cfg, datetime(2026, 12, 17, 9, 0, 0, tzinfo=JST))
        self.assertEqual(self._read_jst(), ("2026-12-17 09:00:00", "2026-12-17 09:00:00"))

    def test_naive_both_columns(self):
        """tz なしの時刻（Find から流れる時刻）も、どちらの列にも同じ時刻で入る"""
        self._write(self.cfg, datetime(2026, 12, 17, 9, 0, 0))
        self.assertEqual(self._read_jst(), ("2026-12-17 09:00:00", "2026-12-17 09:00:00"))

    def test_aware_utc_value(self):
        """UTC の tz 付きの時刻も、JST の時刻に直して入る"""
        self._write(self.cfg, datetime(2026, 12, 17, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(self._read_jst(), ("2026-12-17 09:00:00", "2026-12-17 09:00:00"))

    def test_without_fix_timestamp_shifts(self):
        """（直す前の動き）tz 付きのまま送ると、TIMESTAMP 列は UTC の時刻（9 時間前）になる"""
        conn = self.rdb.pg_connect(self.cfg)
        cur = conn.cursor()
        cur.execute(f'INSERT INTO "public"."{self.T_TS}" ("k", "ts") VALUES (%s, %s)',
                    (1, datetime(2026, 12, 17, 9, 0, 0, tzinfo=JST)))
        cur.execute(f'INSERT INTO "public"."{self.T_TZ}" ("k", "ts") VALUES (%s, %s)', (1, datetime(2026, 12, 17, 9, 0, 0)))
        conn.commit()
        conn.close()
        self.assertEqual(self._read_jst()[0], "2026-12-17 00:00:00")

    def test_fetch_diff_reads_naive_jst(self):
        """Find の差分取得：TIMESTAMPTZ を読むと JST の tz なしの時刻。取得位置を文字にして次の取得に使える"""
        self._write(self.cfg, datetime(2026, 12, 17, 9, 0, 0, tzinfo=JST))
        self._write(self.cfg, datetime(2026, 12, 17, 9, 0, 1, tzinfo=JST))
        conn = self.rdb.pg_connect(self.cfg)
        rows = self.rdb.pg_fetch_diff(conn, f'"public"."{self.T_TZ}"', '"ts"', "2000-01-01 00:00:00", 1)
        self.assertEqual(rows[0]["ts"], datetime(2026, 12, 17, 9, 0, 0))
        last = str(rows[0]["ts"])
        rows2 = self.rdb.pg_fetch_diff(conn, f'"public"."{self.T_TZ}"', '"ts"', last, 10)
        self.assertEqual([r["ts"] for r in rows2], [datetime(2026, 12, 17, 9, 0, 1)])
        conn.close()

    def test_empty_timezone_uses_server(self):
        """pg_timezone が空ならサーバのタイムゾーンを使い、書く時刻もそれにそろえる（TIMESTAMPTZ は正しい時刻）"""
        self._write(dict(self.cfg, pg_timezone=""), datetime(2026, 12, 17, 9, 0, 0, tzinfo=JST))
        self.assertEqual(self._read_jst()[1], "2026-12-17 09:00:00")

    def test_unknown_timezone_fails_to_connect(self):
        """サーバが知らない名前は、接続の失敗になる"""
        with self.assertRaises(Exception):
            self.rdb.pg_connect(dict(self.cfg, pg_timezone="No/Such_Zone"))


if __name__ == "__main__":
    unittest.main()
