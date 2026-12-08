"""批次（试跑）管理：每个批次独占一个数据库连接，事务保持打开直到人工提交/回滚。"""
from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import psycopg2
from psycopg2 import sql

from db import connect, current_wal_lsn, wal_lsn_diff

# 计量锁：pg_current_wal_insert_lsn() 是实例级全局值，两条 UPDATE 的计量区间若
# 交错，后写者的 LSN 增量会包含前者的 WAL。该锁把“取前 LSN → 执行 UPDATE → 取后 LSN”
# 串行化，使每个批次测到的字节数只包含自己这条语句。
# 锁只在单条 UPDATE 的毫秒级计量窗口内持有，不影响各批次事务交错地保持打开。
METER_LOCK = threading.RLock()

VALID_STATES = ("OPEN", "COMMITTED", "ROLLED_BACK", "ERROR")


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


@dataclass
class HeartbeatLine:
    device_id: str
    heartbeat_at: str
    sql_text: str


@dataclass
class Batch:
    id: str
    note: str
    conn: Any
    created_at: str = field(default_factory=now_iso)
    state: str = "OPEN"
    lines: list[HeartbeatLine] = field(default_factory=list)
    wal_bytes: int = 0            # UPDATE 语句实测到的 WAL（不含建表/BEGIN/COMMIT/查询）
    wal_detail: list[dict] = field(default_factory=list)
    finished_at: str | None = None
    error: str | None = None
    xid: str | None = None
    _lock: threading.RLock = field(default_factory=threading.RLock)

    # ---- 状态刷新：连接可能被数据库或网络中断 -----------------------------
    def refresh_state(self) -> None:
        if self.state != "OPEN":
            return
        if self.conn.closed:
            self._mark_error("数据库连接已关闭，事务无法继续（可能被数据库终止）")
            return
        try:
            with self.conn.cursor() as cur:
                cur.execute("SELECT 1")
        except psycopg2.Error as exc:
            self._mark_error(f"连接探活失败: {exc.diag.message_primary or str(exc)}")

    def _mark_error(self, msg: str) -> None:
        self.state = "ERROR"
        self.error = msg
        self.finished_at = now_iso()
        try:
            if not self.conn.closed:
                self.conn.close()
        except Exception:
            pass

    # ---- 执行心跳更新 ------------------------------------------------------
    def apply_updates(self, rows: list[tuple[str, str]]) -> None:
        """在本批次已打开的事务内执行一批 UPDATE，仅统计 UPDATE 的 LSN 增量。"""
        with self._lock:
            self.refresh_state()
            if self.state != "OPEN":
                raise RuntimeError(f"批次 {self.id} 当前状态为 {self.state}，不能再更新")
            if not rows:
                raise ValueError("没有可更新的设备行")

            try:
                with self.conn.cursor() as cur:
                    cur.execute("SELECT txid_current()::text")
                    self.xid = cur.fetchone()[0]

                    for device_id, heartbeat_at in rows:
                        stmt = sql.SQL(
                            "UPDATE device_heartbeat "
                            "SET heartbeat_at = {ts}, updated_at = now() "
                            "WHERE device_id = {dev}"
                        ).format(ts=sql.Literal(heartbeat_at), dev=sql.Literal(device_id))
                        rendered = stmt.as_string(self.conn)

                        # 计量区间只包住 UPDATE：BEGIN、SELECT、COMMIT/ROLLBACK 均不计入。
                        # METER_LOCK 保证区间内不会混入其他批次的 WAL。
                        with METER_LOCK:
                            start_lsn = current_wal_lsn(self.conn)
                            cur.execute(stmt)
                            rowcount = cur.rowcount
                            end_lsn = current_wal_lsn(self.conn)
                        delta = max(0, wal_lsn_diff(self.conn, start_lsn, end_lsn))

                        self.wal_bytes += delta
                        self.wal_detail.append(
                            {
                                "device_id": device_id,
                                "heartbeat_at": heartbeat_at,
                                "sql_text": rendered,
                                "rowcount": rowcount,
                                "wal_delta": delta,
                                "start_lsn": start_lsn,
                                "end_lsn": end_lsn,
                            }
                        )
                        self.lines.append(
                            HeartbeatLine(
                                device_id=device_id,
                                heartbeat_at=heartbeat_at,
                                sql_text=rendered,
                            )
                        )
            except psycopg2.Error as exc:
                self.conn.rollback()  # 释放失败语句持有的锁，连接仍保留以便后续人工回滚
                self._mark_error(
                    f"UPDATE 失败，事务已置为错误态: {exc.diag.message_primary or str(exc)}"
                )
                raise RuntimeError(self.error or str(exc))

    # ---- 提交 / 回滚 -------------------------------------------------------
    def commit(self) -> None:
        with self._lock:
            self.refresh_state()
            if self.state != "OPEN":
                raise RuntimeError(f"批次 {self.id} 已结束（{self.state}）")
            try:
                self.conn.commit()
                self.state = "COMMITTED"
                self.finished_at = now_iso()
            except psycopg2.Error as exc:
                self._mark_error(exc.diag.message_primary or str(exc))
                raise RuntimeError(self.error or str(exc))
            finally:
                self._close_quietly()

    def rollback(self) -> None:
        with self._lock:
            if self.state in ("COMMITTED", "ROLLED_BACK"):
                raise RuntimeError(f"批次 {self.id} 已结束（{self.state}）")
            try:
                if not self.conn.closed:
                    self.conn.rollback()
            except psycopg2.Error as exc:
                self._mark_error(exc.diag.message_primary or str(exc))
                raise RuntimeError(self.error or str(exc))
            finally:
                # WAL 一经写入即持久存在，ROLLBACK 不会撤销，wal_bytes 原样保留
                self.state = "ROLLED_BACK"
                self.finished_at = now_iso()
                self._close_quietly()

    def _close_quietly(self) -> None:
        try:
            if not self.conn.closed:
                self.conn.close()
        except Exception:
            pass

    def public_view(self) -> dict:
        return {
            "id": self.id,
            "note": self.note,
            "state": self.state,
            "created_at": self.created_at,
            "finished_at": self.finished_at,
            "xid": self.xid,
            "wal_bytes": self.wal_bytes,
            "wal_detail": self.wal_detail,
            "error": self.error,
            "line_count": len(self.lines),
        }


class BatchRegistry:
    """进程内批次登记表（Flask 单进程多线程，足够本试跑工具使用）。"""

    def __init__(self) -> None:
        self._batches: dict[str, Batch] = {}
        self._lock = threading.RLock()

    def create(self, note: str) -> Batch:
        batch_id = uuid.uuid4().hex[:12]
        conn = connect(application_name=f"wal-lab-batch-{batch_id}")
        conn.autocommit = False
        with conn.cursor() as cur:
            cur.execute("BEGIN")  # 显式开启并保持事务，等待页面提交/回滚
        batch = Batch(id=batch_id, note=note.strip() or "未命名批次", conn=conn)
        with self._lock:
            self._batches[batch.id] = batch
        return batch

    def get(self, batch_id: str) -> Batch:
        with self._lock:
            batch = self._batches.get(batch_id)
        if batch is None:
            raise KeyError(batch_id)
        batch.refresh_state()
        return batch

    def all(self) -> list[Batch]:
        with self._lock:
            batches = list(self._batches.values())
        for batch in batches:
            batch.refresh_state()
        batches.sort(key=lambda b: b.created_at, reverse=True)
        return batches
