"""PostgreSQL 连接与按会话 WAL 计量的底层封装。"""
from __future__ import annotations

import os
import time

import psycopg2


def db_config() -> dict:
    return {
        "host": os.environ.get("PGHOST", "127.0.0.1"),
        "port": int(os.environ.get("PGPORT", "5432")),
        "user": os.environ.get("PGUSER", "app"),
        "password": os.environ.get("PGPASSWORD", "app"),
        "dbname": os.environ.get("PGDATABASE", "appdb"),
        "connect_timeout": 5,
    }


def connect(application_name: str | None = None, retries: int = 30, delay: float = 1.0):
    """新建连接；容器启动期数据库可能尚未就绪，做有限重试。"""
    cfg = db_config()
    if application_name:
        # libpq 标准连接参数，会显示在 pg_stat_activity.application_name 中
        cfg["application_name"] = application_name
    last_err: Exception | None = None
    for _ in range(retries):
        try:
            return psycopg2.connect(**cfg)
        except psycopg2.OperationalError as exc:
            last_err = exc
            time.sleep(delay)
    raise RuntimeError(f"无法连接 PostgreSQL: {last_err}")


def server_num_version(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SHOW server_version_num")
        return int(cur.fetchone()[0])


def ensure_supported_version(conn) -> None:
    """pg_current_wal_insert_lsn / pg_wal_lsn_diff 在 PG 10+ 均可用，这里要求 PG 12+。"""
    version = server_num_version(conn)
    if version < 120000:
        raise RuntimeError(
            "本工具依赖 pg_current_wal_insert_lsn/pg_wal_lsn_diff（PG 10+），"
            f"当前服务器版本号为 {version}，建议使用 PostgreSQL 16 及以上。"
        )


def current_wal_lsn(conn) -> str:
    """取当前 WAL **插入位置**（文本形式，便于跨语句传递）。

    必须用 insert LSN 而非 pg_current_wal_lsn()：后者返回已刷盘点，
    在 fsync=off 或 WAL 缓冲未刷盘时会滞后于本后端刚写入的记录，
    导致 UPDATE 后立刻读到的差值为 0。insert LSN 在记录写入 WAL 缓冲
    的瞬间即前进，因此能精确反映每条 UPDATE 实际产生的 WAL 字节。
    """
    with conn.cursor() as cur:
        cur.execute("SELECT pg_current_wal_insert_lsn()::text")
        return cur.fetchone()[0]


def wal_lsn_diff(conn, start_lsn: str, end_lsn: str) -> int:
    """两个 LSN 之间的字节差；ROLLBACK 不回收 WAL，因此回滚后仍可计量。"""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT pg_wal_lsn_diff(%s::pg_lsn, %s::pg_lsn)", (end_lsn, start_lsn)
        )
        return int(cur.fetchone()[0])
