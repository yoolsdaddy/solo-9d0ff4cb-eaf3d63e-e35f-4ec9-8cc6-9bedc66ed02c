"""HTTP 层端到端验证：用 Flask test client 模拟页面表单的完整操作流。"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.environ.get("PYLIBS", "/workspace/localtest/pylibs"))
sys.path.insert(0, os.environ.get("APP_DIR", "/workspace/app"))

from server import app  # noqa: E402

PASS, FAIL = [], []


def check(name, cond, detail=""):
    (PASS if cond else FAIL).append(name)
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))


client = app.test_client()

# 首页可渲染
r = client.get("/")
check("GET / 返回 200", r.status_code == 200)
check("首页含批次区与心跳表", "批次列表".encode() in r.data and "device_heartbeat".encode() in r.data)

# 创建批次 A、B（交错）
r = client.post("/batches", data={"note": "HTTP批次A"}, follow_redirects=False)
check("创建批次 A 重定向 303", r.status_code == 303)
r = client.post("/batches", data={"note": "HTTP批次B"}, follow_redirects=False)
check("创建批次 B 重定向 303", r.status_code == 303)

home = client.get("/").get_data(as_text=True)
import re
ids = re.findall(r"批次 ([0-9a-f]{12})", home)
check("页面列出两个批次", len(ids) == 2, str(ids))
id_a, id_b = ids[1], ids[0]  # 列表按创建时间倒序

# 各批次录入不同设备
r = client.post(f"/batches/{id_a}/updates",
                data={"heartbeats": "dev-01,2026-12-07 22:00:00+08"})
check("批次 A 录入成功", r.status_code == 303)
r = client.post(f"/batches/{id_b}/updates",
                data={"heartbeats": "dev-02,2026-12-07 22:00:00+08"})
check("批次 B 录入成功", r.status_code == 303)

home = client.get("/").get_data(as_text=True)
check("页面展示实测 WAL 字节数", "WAL 合计：" in home and "字节" in home)
m = re.findall(r"WAL 合计：<span class=\"wal\">(\d+)</span>", home)
check("两批次 WAL 均为正数", len(m) == 2 and all(int(x) > 0 for x in m), str(m))

# 交错期间只读视图看不到新值
hb = client.get("/").get_data(as_text=True)
check("提交前 dev-01/dev-02 仍为旧值", "2026-12-07 00:00:00" in hb)

# A 提交，B 回滚
check("提交 A", client.post(f"/batches/{id_a}/commit").status_code == 303)
check("回滚 B", client.post(f"/batches/{id_b}/rollback").status_code == 303)

home = client.get("/").get_data(as_text=True)
check("A 状态显示 COMMITTED", "COMMITTED" in home)
check("B 状态显示 ROLLED_BACK", "ROLLED_BACK" in home)
check("dev-01 新值已可见", "2026-12-07 14:00:00" in home)   # 22:00+08 == 14:00 UTC
check("dev-02 回滚后仍是旧值", "2026-12-07 00:00:00" in home)
# 回滚批次的 WAL 仍显示
wal_after = re.findall(r"WAL 合计：<span class=\"wal\">(\d+)</span>", home)
check("回滚后两批次 WAL 数字仍保留展示",
      len(wal_after) == 2 and all(int(x) > 0 for x in wal_after), str(wal_after))

# 已结束批次不能再操作
r = client.post(f"/batches/{id_a}/updates",
                data={"heartbeats": "dev-03,2026-12-07 23:00:00+08"})
check("已提交批次拒绝再更新(400)", r.status_code == 400)
r = client.post(f"/batches/{id_b}/commit")
check("已回滚批次拒绝提交(400)", r.status_code == 400)

# 错误录入返回错误页
r = client.post(f"/batches/{id_a}/updates", data={"heartbeats": "dev-03,坏时间"})
check("非法录入返回 400 错误页", r.status_code == 400 and "操作失败".encode() in r.data)

# JSON API 路径
r = client.post("/batches", json={}, headers={"Accept": "application/json"})
check("JSON 创建批次返回 201", r.status_code == 201 and r.get_json()["state"] == "OPEN")
new_id = r.get_json()["id"]
r = client.post(f"/batches/{new_id}/updates",
                headers={"Accept": "application/json"},
                data={"heartbeats": "dev-03,2026-12-07 23:30:00+08"})
check("JSON 录入返回 wal_bytes 字段", r.status_code == 200 and r.get_json()["wal_bytes"] > 0)
r = client.post(f"/batches/{new_id}/rollback", headers={"Accept": "application/json"})
check("JSON 回滚返回 ROLLED_BACK", r.get_json()["state"] == "ROLLED_BACK")

# 健康检查
check("GET /healthz", client.get("/healthz").get_json() == {"status": "ok"})

print(f"\n==== HTTP 测试：{len(PASS)} 通过 / {len(FAIL)} 失败 ====")
for n in FAIL:
    print("  失败项:", n)
sys.exit(1 if FAIL else 0)
