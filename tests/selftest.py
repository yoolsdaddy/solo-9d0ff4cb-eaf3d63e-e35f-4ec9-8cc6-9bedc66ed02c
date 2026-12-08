"""端到端自测：不依赖 pytest，直接调用 app 内的批次管理逻辑。

覆盖场景：
  1. 单批次回滚：WAL 计数 > 0，回滚后仍可查；只读连接看不到未提交/已回滚数据。
  2. 两个批次事务交错（不同设备）：一个 COMMIT 一个 ROLLBACK，
     心跳查询只反映已提交批次；回滚批次的 WAL 字节数保留。
  3. 多线程并发交错：验证计量窗口严格串行、各批次计数互不串扰，
     且各批次计数之和与全局 LSN 增量吻合（仅含 UPDATE，不含 BEGIN/COMMIT）。
  4. 边界：匹配 0 行的 UPDATE 不产生 WAL；录入解析报错路径。
  5. 可选：用 pg_waldump 证明回滚事务的 WAL 记录确实落盘。
"""
from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.environ.get("PYLIBS", "/workspace/localtest/pylibs"))
sys.path.insert(0, os.environ.get("APP_DIR", "/workspace/app"))

import batches  # noqa: E402
from batches import BatchRegistry  # noqa: E402
from db import connect, current_wal_lsn, wal_lsn_diff  # noqa: E402
from server import parse_heartbeats, query_heartbeats  # noqa: E402

TZ = timezone(timedelta(hours=8))
PASS = []
FAIL = []


def check(name: str, cond: bool, detail: str = "") -> None:
    tag = "PASS" if cond else "FAIL"
    (PASS if cond else FAIL).append(name)
    print(f"[{tag}] {name}" + (f" — {detail}" if detail else ""))


def ts(minute: int) -> str:
    return datetime(2026, 12, 7, 10, minute, 0, tzinfo=TZ).isoformat()


def hb_map() -> dict[str, str]:
    return {r["device_id"]: r["heartbeat_at"] for r in query_heartbeats()}


def setup_extra_devices() -> None:
    conn = connect(application_name="selftest-setup")
    conn.autocommit = True
    with conn.cursor() as cur:
        for i in range(10, 30):
            cur.execute(
                "INSERT INTO device_heartbeat(device_id, heartbeat_at) "
                "VALUES (%s, %s) ON CONFLICT DO NOTHING",
                (f"dev-{i}", "2026-12-07 08:00:00+08"),
            )
    conn.close()


def main() -> int:
    setup_extra_devices()
    registry = BatchRegistry()
    baseline = hb_map()
    check("基线数据可读", len(baseline) >= 5, f"{len(baseline)} 台设备")

    # ---------- 场景 1：单批次回滚，计数保留、数据不可见 ----------
    b1 = registry.create("S1-回滚批次")
    b1.apply_updates(parse_heartbeats(f"dev-01,{ts(1)}\ndev-02,{ts(1)}"))
    check("S1 回滚前 WAL>0", b1.wal_bytes > 0, f"{b1.wal_bytes} 字节")
    check("S1 每条命中 UPDATE 都有 WAL",
          all(d["wal_delta"] > 0 and d["rowcount"] == 1 for d in b1.wal_detail))
    check("S1 事务打开时只读连接看不到新值",
          hb_map()["dev-01"] == baseline["dev-01"])
    xid_rollback = b1.xid
    wal_before_rollback = b1.wal_bytes
    b1.rollback()
    check("S1 回滚后状态=ROLLED_BACK", b1.state == "ROLLED_BACK")
    check("S1 回滚后 WAL 字节数仍可查且不变",
          b1.wal_bytes == wal_before_rollback and b1.wal_bytes > 0,
          f"{b1.wal_bytes} 字节")
    check("S1 回滚后连接已关闭", b1.conn.closed)
    check("S1 回滚后心跳表仍是旧值", hb_map()["dev-01"] == baseline["dev-01"])

    # ---------- 场景 2：两批次交错，一提交一回滚 ----------
    bA = registry.create("S2-批次A-将提交")
    bB = registry.create("S2-批次B-将回滚")
    bA.apply_updates(parse_heartbeats(f"dev-03,{ts(2)}"))
    bB.apply_updates(parse_heartbeats(f"dev-04,{ts(2)}"))
    bA.apply_updates(parse_heartbeats(f"dev-03,{ts(3)}"))  # 同一打开事务再次录入
    check("S2 交错期间两批次均 OPEN", bA.state == "OPEN" and bB.state == "OPEN")
    check("S2 交错期间只读连接仍只看到旧值",
          hb_map()["dev-03"] == baseline["dev-03"]
          and hb_map()["dev-04"] == baseline["dev-04"])
    check("S2 两批次 WAL 独立累计且均 >0",
          bA.wal_bytes > 0 and bB.wal_bytes > 0 and bA.wal_bytes != bB.wal_bytes,
          f"A={bA.wal_bytes}, B={bB.wal_bytes}")
    bA.commit()
    after_commit = hb_map()
    # 数据库以 UTC 返回，10:03+08 == 02:03+00
    check("S2 提交 A 后 dev-03 可见新值",
          after_commit["dev-03"].startswith("2026-12-07 02:03"),
          after_commit["dev-03"])
    check("S2 提交 A 不影响 B 的设备",
          after_commit["dev-04"] == baseline["dev-04"])
    bB_wal = bB.wal_bytes
    bB.rollback()
    check("S2 回滚 B 后 dev-04 仍是旧值", hb_map()["dev-04"] == baseline["dev-04"])
    check("S2 回滚 B 的 WAL 计数保留", bB.wal_bytes == bB_wal and bB.wal_bytes > 0,
          f"{bB.wal_bytes} 字节")

    # ---------- 场景 3：多线程并发交错，计量窗口串行 + 总量对账 ----------
    # 包装 LSN 函数：标记“计量窗口内”，断言任意时刻只有一个线程在窗口里
    orig_lsn = batches.current_wal_lsn
    depth = threading.local()
    guard = {"inside": 0, "max_concurrent": 0, "lock": threading.Lock()}

    def wrapped_lsn(conn):
        d = depth.__dict__.get("d", 0)
        if d == 0:  # 窗口起点
            with guard["lock"]:
                guard["max_concurrent"] = max(guard["max_concurrent"],
                                               guard["inside"] + 1)
                guard["inside"] += 1
            depth.d = 1
            time.sleep(0.002)  # 放大竞态窗口
        else:       # 窗口终点
            with guard["lock"]:
                guard["inside"] -= 1
            depth.d = 0
        return orig_lsn(conn)

    batches.current_wal_lsn = wrapped_lsn
    try:
        K, DEV_PER, ROUNDS = 4, 5, 3
        worker_batches = []
        for i in range(K):
            worker_batches.append(registry.create(f"S3-并发批次-{i}"))
        monitor = connect(application_name="selftest-lsn-monitor")
        monitor.autocommit = True
        # 所有 BEGIN 已在上面完成，L0 之后的 WAL 理论上只有这批 UPDATE
        l0 = current_wal_lsn(monitor)
        barrier = threading.Barrier(K)
        errors: list[str] = []

        def worker(idx: int) -> None:
            try:
                b = worker_batches[idx]
                devices = [f"dev-{10 + idx * DEV_PER + j}" for j in range(DEV_PER)]
                for r in range(ROUNDS):
                    lines = "\n".join(f"{d},{ts(10 + r * 10 + idx)}" for d in devices)
                    barrier.wait()
                    b.apply_updates(parse_heartbeats(lines))
                    time.sleep(0.003)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"worker{idx}: {exc!r}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(K)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        l1 = current_wal_lsn(monitor)
        monitor.close()
    finally:
        batches.current_wal_lsn = orig_lsn

    check("S3 并发工作线程无异常", not errors, "; ".join(errors))
    check("S3 计量窗口任意时刻最多 1 个线程（锁有效）",
          guard["max_concurrent"] == 1, f"max_concurrent={guard['max_concurrent']}")
    total_measured = sum(b.wal_bytes for b in worker_batches)
    global_delta = wal_lsn_diff(connect(application_name="x"), l0, l1)
    check("S3 各批次计数之和 >0", total_measured > 0, f"{total_measured} 字节")
    check("S3 各批次计数之和不超过全局 LSN 增量",
          total_measured <= global_delta,
          f"measured={total_measured}, global_delta={global_delta}")
    check("S3 全局增量与计数之和吻合（无其他批次/建表写入混入，余量<1MB）",
          0 <= global_delta - total_measured < 1024 * 1024,
          f"余量={global_delta - total_measured}")
    detail_count = sum(len(b.wal_detail) for b in worker_batches)
    check("S3 明细条数=批次数×设备数×轮次",
          detail_count == K * DEV_PER * ROUNDS, f"{detail_count}")
    for b in worker_batches:
        b.commit()
    time.sleep(0.2)
    final_map = hb_map()
    # 最后一轮 r=2 → 10:30+08（分钟 10+r*10+idx，idx∈[0,3] → 30~33），UTC 为 02:3x
    def utc_hhmm(device: str) -> str:
        return final_map[device][11:16]
    ok_visibility = all(
        utc_hhmm(f"dev-{10 + i * DEV_PER + j}") in {f"02:{30 + i:02d}"}
        for i in range(K) for j in range(DEV_PER)
    )
    check("S3 全部提交后设备值均为各批次最后一轮时间", ok_visibility,
          "; ".join(f"{d}={final_map[d]}" for d in list(final_map)[:3]))

    # ---------- 场景 4：边界与错误路径 ----------
    b4 = registry.create("S4-边界")
    b4.apply_updates(parse_heartbeats(f"dev-GHOST,{ts(5)}"))
    ghost = b4.wal_detail[-1]
    check("S4 匹配 0 行的 UPDATE 不产生 WAL",
          ghost["rowcount"] == 0 and ghost["wal_delta"] == 0,
          f"rowcount={ghost['rowcount']}, wal={ghost['wal_delta']}")
    b4.rollback()
    parse_ok = True
    try:
        parse_heartbeats("dev-01,不是时间\n")
        parse_ok = False
    except ValueError:
        pass
    check("S4 非法时间录入被拒绝", parse_ok)
    try:
        registry.get("不存在的批次ID")
        missing_ok = False
    except KeyError:
        missing_ok = True
    check("S4 未知批次 ID 抛 KeyError", missing_ok)

    # ---------- 场景 5：pg_waldump 证明回滚 WAL 落盘（可选） ----------
    waldump = os.environ.get("PG_WALDUMP")
    pgdata = os.environ.get("PGDATA")
    if waldump and pgdata and os.path.exists(waldump):
        wal_dir = os.path.join(pgdata, "pg_wal")
        segments = sorted(
            f for f in os.listdir(wal_dir)
            if len(f) == 24 and all(ch in "0123456789ABCDEF" for ch in f)
        )
        env = dict(os.environ)
        rec_lines: list[str] = []
        import re
        tx_pattern = re.compile(r"tx:\s*" + str(xid_rollback) + r"\b")
        for seg in segments:  # PG16 的 pg_waldump 不支持 -x，全量解析后按 xid 过滤
            out = subprocess.run(
                [waldump, os.path.join(wal_dir, seg)],
                capture_output=True, text=True, env=env, timeout=60,
            )
            rec_lines += [ln for ln in out.stdout.splitlines() if tx_pattern.search(ln)]
        check("S5 pg_waldump 能读到回滚事务的 WAL 记录",
              len(rec_lines) > 0, f"{len(rec_lines)} 条记录，XID={xid_rollback}")
        if rec_lines:
            kinds = {ln.split("rmgr:")[1].split()[0] for ln in rec_lines}
            has_abort = any("desc: ABORT" in ln for ln in rec_lines)
            print("      回滚事务 WAL 资源管理器类型:", ", ".join(sorted(kinds)),
                  "| 含 ABORT 记录:", has_abort)
            check("S5b 回滚事务在 WAL 中含 ABORT 记录", has_abort)
    else:
        print("[SKIP] S5 未设置 PG_WALDUMP/PGDATA，跳过 WAL 物理校验")

    print(f"\n==== 结果：{len(PASS)} 通过 / {len(FAIL)} 失败 ====")
    for name in FAIL:
        print("  失败项:", name)
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
