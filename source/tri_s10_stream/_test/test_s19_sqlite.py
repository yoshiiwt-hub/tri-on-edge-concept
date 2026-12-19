# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# Unit Test [SQLite の共通部品]
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成
########################################
tri_s19_sqlite を、一時フォルダの SQLite で確かめるテスト

    確認すること
      1. 名前・journal_mode の確かめ
      2. 開く（フォルダを作る。journal_mode を書けば使う）
      3. 表が無ければ作る（複合主キー・型を宣言しない列）。足りない列を足す（大文字・小文字は区別しない）
      4. キーの一意性（主キー・UNIQUE。部分インデックスは使えない）
      5. INSERT / INSERT OR REPLACE / UPSERT（DO UPDATE / DO NOTHING）の文が動く

実行: tri_s10_stream/ で  python -m unittest _test.test_s19_sqlite -v
"""
import os
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src import tri_s19_sqlite as sqlu


class TestSqliteUtil(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = os.path.join(self.tmp.name, "a", "b.db")

    def test_names(self):
        self.assertEqual(sqlu.check_name(" t_1 ", "x"), "t_1")
        for bad in ("", None, "1a", "a-b", "a b"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                sqlu.check_name(bad, "x")
        self.assertIsNone(sqlu.check_journal_mode(None))
        self.assertEqual(sqlu.check_journal_mode("wal"), "WAL")
        for bad in ("fast", 1):
            with self.assertRaises(ValueError):
                sqlu.check_journal_mode(bad)

    def test_open_and_journal_mode(self):
        conn = sqlu.open_db(self.db)
        self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "delete")
        conn.close()
        conn = sqlu.open_db(self.db, journal_mode="WAL", check_same_thread=False)
        self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "wal")
        conn.close()
        with self.assertRaises(ValueError):
            sqlu.open_db(self.db, journal_mode="bad")

    def test_tables_columns_and_keys(self):
        conn = sqlu.open_db(self.db)
        self.assertTrue(sqlu.create_table_if_missing(conn, "t", [("a", "TEXT"), ("b", "INTEGER"), ("c", "")], ["a", "b"]))
        self.assertFalse(sqlu.create_table_if_missing(conn, "t", [("a", "TEXT")], ["a"]))
        self.assertEqual(sqlu.table_columns(conn, "t"), {"a": "TEXT", "b": "INTEGER", "c": ""})
        self.assertTrue(sqlu.has_unique_key(conn, "t", ["A", "b"]))
        self.assertFalse(sqlu.has_unique_key(conn, "t", ["a"]))
        self.assertEqual(sqlu.add_missing_columns(conn, "t", [("A", "TEXT"), ("d", "REAL"), ("e", "")]), ["d", "e"])
        self.assertEqual(sqlu.table_columns(conn, "t")["d"], "REAL")
        conn.execute('CREATE TABLE "u" (k TEXT, v TEXT)')
        self.assertFalse(sqlu.has_unique_key(conn, "u", ["k"]))
        conn.execute('CREATE UNIQUE INDEX up ON "u" (k) WHERE k IS NOT NULL')   # 部分インデックスは使えない
        self.assertFalse(sqlu.has_unique_key(conn, "u", ["k"]))
        conn.execute('CREATE UNIQUE INDEX uk ON "u" (k)')
        self.assertTrue(sqlu.has_unique_key(conn, "u", ["K"]))
        self.assertEqual(sqlu.table_columns(conn, "none"), {})
        conn.close()

    def test_sql(self):
        conn = sqlu.open_db(self.db)
        sqlu.create_table_if_missing(conn, "s", [("k", "TEXT"), ("v", ""), ("w", "")], ["k"])
        conn.execute(sqlu.insert_sql("s", ["k", "v"]), ["a", 1])
        conn.execute(sqlu.insert_sql("s", ["k", "v"], replace=True), ["a", 2])
        conn.execute(sqlu.upsert_sql("s", ["k", "w"], ["k"]), ["a", "x"])                 # v は残る
        conn.execute(sqlu.upsert_sql("s", ["k"], ["k"]), ["a"])                            # DO NOTHING
        conn.execute(sqlu.upsert_sql("s", ["k", "v", "w"], ["k"], update_cols=["v"]), ["a", 3, "y"])
        self.assertEqual(conn.execute('SELECT k, v, w FROM "s"').fetchall(), [("a", 3, "x")])
        self.assertEqual(sqlu.upsert_sql("s", ["k"], ["k"]), 'INSERT INTO "s" ("k") VALUES (?) ON CONFLICT("k") DO NOTHING')
        self.assertEqual(sqlu.to_sqlite_val([1]), "[1]")
        self.assertEqual(sqlu.to_sqlite_val(b"x"), b"x")
        conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
