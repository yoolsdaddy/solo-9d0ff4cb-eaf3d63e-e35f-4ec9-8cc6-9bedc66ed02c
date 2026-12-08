"""WAL 试跑页 Flask 入口。

页面/JSON 两种入口共用一套逻辑：
- 每批次一个长连接，UPDATE 在保持打开的事务中执行，等待人工提交/回滚；
- WAL 字节数取自本会话 pg_current_wal_insert_lsn() 在每条 UPDATE 前后的差值，
  计量区间由进程锁串行化，只统计 UPDATE 本身；
- 心跳查询走独立只读连接，因此只返回已提交数据（读已提交默认隔离级）。
"""
from __future__ import annotations

import os
from datetime import datetime

from flask import Flask, jsonify, redirect, render_template, request, url_for

from batches import BatchRegistry
from db import connect, ensure_supported_version

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET", "dev-secret")

registry = BatchRegistry()

TS_FORMATS = ("%Y-%m-%d %H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%z",
              "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S")


def normalize_tz(ts_text: str) -> str:
    """把紧凑时区（+08 / -0530）归一化为 %z 可解析的形式（+0800）。"""
    import re
    return re.sub(r"([+-])(\d{2})$", r"\1\g<2>00", ts_text)


def parse_heartbeats(raw: str) -> list[tuple[str, str]]:
    """解析录入文本：每行“设备ID,心跳时间”，空白行忽略；时间统一转 ISO8601。"""
    rows: list[tuple[str, str]] = []
    seen: set[str] = set()
    for line_no, raw_line in enumerate(raw.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(",")]
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise ValueError(f"第 {line_no} 行格式错误，应为：设备ID,心跳时间")
        device_id, ts_text = parts
        dt = None
        for candidate in (ts_text, normalize_tz(ts_text)):
            for fmt in TS_FORMATS:
                try:
                    dt = datetime.strptime(candidate, fmt)
                    break
                except ValueError:
                    continue
            if dt is not None:
                break
        if dt is None:
            raise ValueError(f"第 {line_no} 行时间无法解析: {ts_text}")
        if device_id in seen:
            raise ValueError(f"设备 {device_id} 在同一批次中重复出现")
        seen.add(device_id)
        rows.append((device_id, dt.isoformat(sep=" ")))
    if not rows:
        raise ValueError("录入内容为空")
    return rows


# ---------- 只读查询（独立连接，保证只看到已提交数据） ----------------------

def query_heartbeats() -> list[dict]:
    conn = connect(application_name="wal-lab-readonly", retries=5)
    try:
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT device_id, heartbeat_at, updated_at "
                "FROM device_heartbeat ORDER BY device_id"
            )
            result = [
                {"device_id": r[0], "heartbeat_at": r[1].isoformat(sep=" "),
                 "updated_at": r[2].isoformat(sep=" ")}
                for r in cur.fetchall()
            ]
    finally:
        conn.close()
    return result


def query_open_transactions() -> list[dict]:
    conn = connect(application_name="wal-lab-monitor", retries=5)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pid, application_name, state, xact_start::text,
                       now() - xact_start AS xact_age
                FROM pg_stat_activity
                WHERE xact_start IS NOT NULL
                  AND application_name LIKE 'wal-lab-batch-%'
                ORDER BY xact_start
                """
            )
            return [
                {"pid": r[0], "application_name": r[1], "state": r[2],
                 "xact_start": r[3], "xact_age": str(r[4])}
                for r in cur.fetchall()
            ]
    finally:
        conn.close()


# ---------- 页面路由 --------------------------------------------------------

@app.get("/")
def index():
    batches = [b.public_view() for b in registry.all()]
    heartbeats = query_heartbeats()
    open_txns = query_open_transactions()
    return render_template(
        "index.html", batches=batches, heartbeats=heartbeats, open_txns=open_txns
    )


def _back() -> str:
    return request.form.get("next") or url_for("index")


@app.post("/batches")
def create_batch():
    note = request.form.get("note", "")
    batch = registry.create(note)
    if request.accept_mimetypes.best == "application/json" or request.is_json:
        return jsonify(batch.public_view()), 201
    return redirect(_back(), code=303)


@app.post("/batches/<batch_id>/updates")
def submit_updates(batch_id: str):
    try:
        rows = parse_heartbeats(request.form.get("heartbeats", ""))
        batch = registry.get(batch_id)
        batch.apply_updates(rows)
    except (ValueError, KeyError, RuntimeError) as exc:
        if request.accept_mimetypes.best == "application/json" or request.is_json:
            return jsonify({"error": str(exc)}), 400
        return render_template("error.html", message=str(exc)), 400
    if request.accept_mimetypes.best == "application/json" or request.is_json:
        return jsonify(batch.public_view())
    return redirect(_back(), code=303)


@app.post("/batches/<batch_id>/commit")
def commit_batch(batch_id: str):
    try:
        batch = registry.get(batch_id)
        batch.commit()
    except (KeyError, RuntimeError) as exc:
        if request.accept_mimetypes.best == "application/json" or request.is_json:
            return jsonify({"error": str(exc)}), 400
        return render_template("error.html", message=str(exc)), 400
    if request.accept_mimetypes.best == "application/json" or request.is_json:
        return jsonify(batch.public_view())
    return redirect(_back(), code=303)


@app.post("/batches/<batch_id>/rollback")
def rollback_batch(batch_id: str):
    try:
        batch = registry.get(batch_id)
        batch.rollback()
    except (KeyError, RuntimeError) as exc:
        if request.accept_mimetypes.best == "application/json" or request.is_json:
            return jsonify({"error": str(exc)}), 400
        return render_template("error.html", message=str(exc)), 400
    if request.accept_mimetypes.best == "application/json" or request.is_json:
        return jsonify(batch.public_view())
    return redirect(_back(), code=303)


@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok"})


if __name__ == "__main__":
    # 启动即核对 PG 版本（LSN 函数不可用时快速失败，避免页面报错难排查）
    probe = connect(application_name="wal-lab-startup", retries=60)
    try:
        ensure_supported_version(probe)
    finally:
        probe.close()

    if os.environ.get("FLASK_DEBUG") == "1":
        app.run(host="0.0.0.0", port=8000, threaded=True, debug=False)
    else:
        from waitress import serve

        serve(app, host="0.0.0.0", port=8000, threads=16)
