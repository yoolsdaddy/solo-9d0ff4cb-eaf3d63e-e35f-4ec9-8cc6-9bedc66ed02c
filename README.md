# 心跳更新 WAL 试跑台

值班 DBA 在对设备心跳做补写 / 回滚演练时，用来**按批次观测每条 UPDATE 实际产生多少 WAL 字节**的 Flask 小工具。
用 Docker Compose 一键拉起网页 + PostgreSQL。

## 它解决什么问题

- 网页录入一批设备的心跳时间并执行 `UPDATE`，**事务保持打开**，等值班员手动 **提交（COMMIT）或回滚（ROLLBACK）**。
- 涉及不同设备的多个批次可以**交错进行**（每个批次独占一个数据库连接 / 事务）。
- 页面**逐批**显示事务状态、每条更新语句实测到的 WAL 字节数与合计。
- 计量只覆盖 `UPDATE` 语句本身，**不含建表、其他批次、BEGIN/COMMIT/ROLLBACK 等事务控制语句**。
- **回滚后本批的 WAL 字节数仍然可查**（WAL 一经写入即持久存在，ROLLBACK 不会回收），但心跳表里查不到未提交数据。

## 快速开始

```bash
docker compose up --build
# 打开 http://127.0.0.1:8080
```

- 网页：http://127.0.0.1:8080 （仅绑定本机回环地址）
- PostgreSQL：`127.0.0.1:55434`，库 `appdb`，用户/密码 `app/app`，供 DBA 直接连库核对。
- 首次启动时 `db/init/01_schema.sql` 自动建普通堆表 `device_heartbeat` 并插入 5 台样例设备。

## 操作流程

1. **新建批次**：填写备注，点击“创建（打开事务）”。后端为该批次建立独占连接并 `BEGIN`。
2. **录入心跳**：在批次卡片里每行写一条 `设备ID,心跳时间`，例如
   `dev-01,2026-12-07 09:30:00+08`，点击“执行更新（事务保持打开）”。可对同一打开批次多次录入。
3. 观察每条语句的 WAL 增量、影响行数、实际执行的 SQL 与 LSN 区间。
4. 重复 1–3 建立多个批次，交错操作不同设备。
5. 对每个批次点 **COMMIT** 或 **ROLLBACK**。页面底部“当前数据”区域用独立只读连接查询，
   因此始终只反映**已提交**的数据。

## WAL 字节数是怎么测出来的（实现要点）

1. 每个批次独占一条连接，`autocommit=False`，创建即 `BEGIN`，事务一直保持到人工提交/回滚。
2. 对每条 UPDATE，在**批次自己的会话内**测量：
   ```sql
   SELECT pg_current_wal_insert_lsn();          -- 语句前
   UPDATE device_heartbeat SET ... WHERE ...;   -- 实际更新
   SELECT pg_current_wal_insert_lsn();          -- 语句后
   SELECT pg_wal_lsn_diff(:after, :before);     -- 差值即本条 UPDATE 的 WAL 字节
   ```
3. **为什么用 `pg_current_wal_insert_lsn()` 而不是 `pg_current_wal_lsn()`**：
   后者返回的是已**刷盘（flush）**位置，在 `fsync=off` 或 WAL 缓冲尚未刷盘时会滞后于本后端
   刚写入的记录，导致 UPDATE 后立刻读到差值为 0。insert LSN 在记录进入 WAL 缓冲的瞬间即前进，
   能即时、真实地反映每条 UPDATE 产生的 WAL。
4. **为什么还要一把进程内计量锁（`METER_LOCK`）**：insert LSN 是实例级全局值。若两个批次的
   “取前 LSN → UPDATE → 取后 LSN”区间在时间上交错，后完成者的差值会把对方的 WAL 也算进去。
   该锁把计量区间串行化，使各批次数字互不串扰；它只在单条 UPDATE 的毫秒级窗口内持有，
   **不影响各批次事务交错地保持打开**。
5. 计量区间只包住 UPDATE，因此建表 DDL、其他批次、`BEGIN`/`COMMIT`/`ROLLBACK`、页面查询都不计入。
6. ROLLBACK 不删除已写入的 WAL（自测中可用 `pg_waldump` 看到回滚事务的 `Heap HOT_UPDATE`
   与 `Transaction ABORT` 记录），所以批次的 WAL 合计在回滚后原样保留。

## 目录结构

```
docker-compose.yml          # db(postgres:16) + web(Flask/waitress)
db/init/01_schema.sql       # 首次启动自动建表 + 样例数据（普通堆表）
app/
  Dockerfile
  requirements.txt
  server.py                 # Flask 路由、录入解析、只读查询
  batches.py                # 批次/事务管理、METER_LOCK、WAL 计量
  db.py                     # 连接、LSN 工具函数
  templates/                # 试跑台页面与错误页
tests/
  selftest.py               # 核心逻辑自测（交错提交/回滚、并发对账、pg_waldump 校验）
  http_test.py              # Flask HTTP 层端到端测试
```

## 本地自测（不依赖 Docker）

仓库在无 Docker 环境下也能用用户态 PostgreSQL 验证，步骤见 `tests/README.md`。
两套测试当前结果：**核心自测 27/27 通过，HTTP 测试 24/24 通过**。

## 边界与注意

- 匹配 **0 行**的 UPDATE（设备不存在）不产生 WAL，页面显示增量 0、影响行 0。
- 批次状态机：`OPEN → COMMITTED / ROLLED_BACK / ERROR`；已结束批次不能再更新或提交。
- 批次登记表保存在 Web 进程内存中，重启网页会清空页面上的批次卡片（不影响数据库内已提交数据）。
- 生产部署请修改 `FLASK_SECRET`，并按需收紧端口绑定。
