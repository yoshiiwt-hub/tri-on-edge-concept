# SPDX-License-Identifier: MIT
# Copyright (c) 2026 IWATA,Yoshitaka
# https://github.com/yoshiiwt-hub/tri-on-edge-concept
"""
########################################
# SQLite の共通部品
# Ver: 01.a.20261217    By: IWATA,Y.'s Agent AI
# Mod: 新規作成（tri_s12_act_sqlite と tri_s09_notify_sqlite で重複していた処理をまとめた）
########################################
SQLite を使う Act・通知が共通で使う、開く・表の確かめ・SQL の組み立ての部品集

主要関数:
open_db                               # DB を開く（フォルダを作り、timeout・journal_mode を決める）。
check_name / check_journal_mode       # 表・列の名前、journal_mode の書き方を確かめる。
create_table_if_missing / add_missing_columns  # 表が無ければ作る。足りない列を足す（列は消さない）。
table_columns / has_unique_key        # 既存の表の列と型、キーの列の一意性（主キー・UNIQUE）を調べる。
insert_sql / upsert_sql               # INSERT（OR REPLACE）・UPSERT（ON CONFLICT）の文を作る。
to_sqlite_val                         # SQLite で扱える型（int / float / str / bytes / None）にする。

位置づけ: tri_s12_act_sqlite（蓄積・死活監視）と tri_s09_notify_sqlite（Operator の通知）から呼ばれる。
設計意図: 標準ライブラリ（sqlite3）だけを使い、base に頼らない（パスの解決・ログは呼び出し側が行う）。
前提・制約: 表・列の名前は英字・数字・_ だけ（先頭は英字か _）。文の中では "" で囲む。
            tri_s19_util の SQLite の部品（処理済みの記録・一時保存のキュー用）は、まだここに移していない。
"""
MODULE_NAME = "UTIL_SQLITE"

"""standard library"""
import os
import re
import sqlite3
from   typing import Any, Dict, List, Optional, Sequence, Tuple


SQL_NAME      = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')
JOURNAL_MODES = ("DELETE", "TRUNCATE", "PERSIST", "MEMORY", "WAL", "OFF")


def check_name(name: Any, what: str) -> str:
    """表・列の名前を確かめて返す（英字・数字・_ だけ。先頭は英字か _）。合わなければ ValueError"""
    s = "" if name is None else str(name).strip()
    if not SQL_NAME.fullmatch(s):
        raise ValueError(f"{what} must match [A-Za-z_][A-Za-z0-9_]*. Got: {name!r}")
    return s


def check_journal_mode(value: Any, what: str = "journal_mode") -> Optional[str]:
    """journal_mode を確かめて大文字で返す（None は変えない＝None）。合わなければ ValueError"""
    if value is None:
        return None
    if not isinstance(value, str) or value.upper() not in JOURNAL_MODES:
        raise ValueError(f"{what} must be one of {list(JOURNAL_MODES)}. Got: {value!r}")
    return value.upper()


def open_db(db_path: str, timeout: float = 5.0, journal_mode: Optional[str] = None,
            check_same_thread: bool = True) -> sqlite3.Connection:
    """
    DB を開いて返す（フォルダが無ければ作る）
        timeout          : ほかが書いている間に待つ秒数（sqlite3.connect の既定と同じ 5.0）
        journal_mode     : 書けば PRAGMA journal_mode に使う（check_journal_mode で確かめた値）。None は変えない
        check_same_thread: 別のスレッドからも使うなら False
    """
    db_dir = os.path.dirname(db_path)
    if db_dir:
        os.makedirs(db_dir, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=timeout, check_same_thread=check_same_thread)
    if journal_mode:
        try:
            conn.execute(f"PRAGMA journal_mode={check_journal_mode(journal_mode)}")
        except Exception:
            conn.close()
            raise
    return conn


def to_sqlite_val(v: Any) -> Any:
    """SQLite で扱える型（int / float / str / bytes / None）以外は str にする"""
    if v is None or isinstance(v, (int, float, str, bytes)):
        return v
    return str(v)


def _q(name: str) -> str:
    return f'"{name}"'


def create_table_if_missing(conn: sqlite3.Connection, table: str, columns: Sequence[Tuple[str, str]],
                            pk_cols: Sequence[str] = ()) -> bool:
    """
    表が無ければ作る（コミットは呼び出し側）
        columns: [(列名, 型), ...]。型が空文字なら型を宣言しない（値をそのままの型で入れる）
        pk_cols: 主キーの列（複数なら複合主キー）
    Returns: True: 新しく作った / False: すでにあった
    """
    if conn.execute(f'PRAGMA table_info({_q(table)})').fetchall():
        return False
    defs = [f'{_q(c)} {t}'.rstrip() for c, t in columns]
    if pk_cols:
        defs.append("PRIMARY KEY (" + ", ".join(_q(c) for c in pk_cols) + ")")
    conn.execute(f'CREATE TABLE IF NOT EXISTS {_q(table)} ({", ".join(defs)})')
    return True


def table_columns(conn: sqlite3.Connection, table: str) -> Dict[str, str]:
    """既存の表の列 {列名: 型（大文字）}。表が無ければ空"""
    return {str(r[1]): str(r[2]).upper() for r in conn.execute(f'PRAGMA table_info({_q(table)})').fetchall()}


def add_missing_columns(conn: sqlite3.Connection, table: str, columns: Sequence[Tuple[str, str]]) -> List[str]:
    """
    表に無い列を足す（列は消さない。SQLite の列名は大文字・小文字を区別しない）。コミットは呼び出し側
    Returns: 足した列名のリスト
    """
    have = {c.lower() for c in table_columns(conn, table)}
    added: List[str] = []
    for c, t in columns:
        if c.lower() not in have:
            conn.execute(f'ALTER TABLE {_q(table)} ADD COLUMN {_q(c)} {t}'.rstrip())
            have.add(c.lower())
            added.append(c)
    return added


def has_unique_key(conn: sqlite3.Connection, table: str, key_cols: Sequence[str]) -> bool:
    """
    key_cols（この順・この組合せだけ）に主キーまたは UNIQUE（部分インデックスでない）があるか（UPSERT に必要）
    列名は大文字・小文字を区別しない
    """
    want = [c.lower() for c in key_cols]
    info = conn.execute(f'PRAGMA table_info({_q(table)})').fetchall()
    pk = [str(r[1]).lower() for r in sorted((r for r in info if int(r[5]) > 0), key=lambda r: int(r[5]))]
    if pk == want:
        return True
    for idx in conn.execute(f'PRAGMA index_list({_q(table)})').fetchall():
        if int(idx[2]) == 1 and (len(idx) < 5 or int(idx[4]) == 0):   # unique かつ部分インデックスでない
            idx_cols = [str(r[2]).lower() for r in conn.execute(f'PRAGMA index_info({_q(str(idx[1]))})').fetchall()]
            if idx_cols == want:
                return True
    return False


def insert_sql(table: str, columns: Sequence[str], replace: bool = False) -> str:
    """INSERT（replace=True なら INSERT OR REPLACE）の文。値は ? で渡す"""
    head = "INSERT OR REPLACE INTO" if replace else "INSERT INTO"
    return (f'{head} {_q(table)} ({", ".join(_q(c) for c in columns)})'
            f' VALUES ({", ".join("?" * len(columns))})')


def upsert_sql(table: str, columns: Sequence[str], key_cols: Sequence[str],
               update_cols: Optional[Sequence[str]] = None) -> str:
    """
    UPSERT の文（INSERT ... ON CONFLICT(キー) DO UPDATE SET）。値は columns の順に ? で渡す
        update_cols: 重なったときに書き換える列（省略時はキー以外の全列）。空なら DO NOTHING
    """
    keys_l = {k.lower() for k in key_cols}
    if update_cols is None:
        update_cols = [c for c in columns if c.lower() not in keys_l]
    if update_cols:
        conflict = "DO UPDATE SET " + ", ".join(f'{_q(c)} = excluded.{_q(c)}' for c in update_cols)
    else:
        conflict = "DO NOTHING"
    return (insert_sql(table, columns)
            + f' ON CONFLICT({", ".join(_q(k) for k in key_cols)}) {conflict}')
