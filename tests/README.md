# 自测说明

本目录包含两套不依赖 pytest 的测试，直接调用应用代码 / Flask test client。

## 测试内容

### selftest.py —— 核心事务与 WAL 计量逻辑

| 场景 | 验证点 |
| --- | --- |
| S1 单批次回滚 | UPDATE 产生 WAL；事务打开时只读连接看不到新值；回滚后状态正确、**WAL 字节数保留不变**、表数据回退 |
| S2 两批次交错 | 不同设备的两个打开事务互不阻塞；只读视图全程只见旧值；一个 COMMIT 一个 ROLLBACK 后数据与各自 WAL 计数正确 |
| S3 4 线程并发交错 | 计量窗口任意时刻最多 1 个线程（锁有效）；各批次计数之和与实例全局 insert-LSN 增量**精确相等**，证明无其他批次/建表写入混入 |
| S4 边界 | 匹配 0 行的 UPDATE 不产生 WAL；非法时间录入被拒；未知批次 ID 抛 KeyError |
| S5 pg_waldump | 回滚事务的 WAL 记录确实落盘，含 `Heap HOT_UPDATE` 与 `Transaction ABORT` |

### http_test.py —— Flask HTTP 层

表单 303 重定向流、页面 WAL 渲染、交错提交/回滚后的可见性、已结束批次的 400 拦截、
JSON API（201/200）、`/healthz`。

## 在无 Docker 环境下运行（本仓库实际采用的方式）

环境没有 Docker / root，因此用下载并解包的用户态 PostgreSQL 16 验证（与 compose 中的
`postgres:16-bookworm` 同主版本、同 Debian 发行版）：

```bash
# 1) 准备用户态 PG16（解包 deb，无需 root）
mkdir -p localtest/debs && cd localtest/debs
BASE=http://apt.postgresql.org/pub/repos/apt/pool/main/p/postgresql-16
curl -O "$BASE/postgresql-16_16.16-1.pgdg12%2B1_amd64.deb" \
     -O "$BASE/postgresql-client-16_16.16-1.pgdg12%2B1_amd64.deb"
cd .. && mkdir pgroot && for d in debs/*.deb; do dpkg-deb -x "$d" pgroot; done

# 2) initdb / 启动（容器外若 /etc/passwd 无当前用户，需要 nss 垫片，见下）
export PGBIN=$PWD/pgroot/usr/lib/postgresql/16/bin
export LD_LIBRARY_PATH=$PWD/pgroot/usr/lib/x86_64-linux-gnu
$PGBIN/initdb -D pgdata -U app --auth=trust --no-locale -E UTF8
echo "port=55432" >> pgdata/postgresql.conf
$PGBIN/pg_ctl -D pgdata -l pgdata/server.log start
$PGBIN/psql -h 127.0.0.1 -p 55432 -U app -d postgres -c "CREATE DATABASE appdb;"
$PGBIN/psql -h 127.0.0.1 -p 55432 -U app -d appdb -f ../db/init/01_schema.sql

# 3) Python 依赖安装到独立目录（系统无 ensurepip 时先用 get-pip.py）
python3 get-pip.py --target=$PWD/pylibs
PYTHONPATH=$PWD/pylibs python3 -m pip install --target=$PWD/pylibs \
    flask psycopg2-binary waitress pyyaml

# 4) 跑测试
cd ..
ENV="PYTHONPATH=localtest/pylibs:app PGHOST=127.0.0.1 PGPORT=55432 \
PGUSER=app PGPASSWORD=app PGDATABASE=appdb \
PG_WALDUMP=$PWD/localtest/pgroot/usr/lib/postgresql/16/bin/pg_waldump \
PGDATA=$PWD/localtest/pgdata LD_LIBRARY_PATH=$PWD/localtest/pgroot/usr/lib/x86_64-linux-gnu"
env $ENV python3 tests/selftest.py
env $ENV python3 tests/http_test.py
```

> 注：本沙箱 `/etc/passwd` 没有当前 uid，initdb 报 `could not look up effective user ID`。
> 用一个 `LD_PRELOAD` 的 `getpwuid` 垫片（`localtest/nss_shim.c`，gcc 一行编译）即可，
> 属容器外环境的特殊处理，与交付的 Docker 工程无关。

## 实测结果（PostgreSQL 16.16，2026-12-07）

- 单条命中 UPDATE 的 WAL：约 **80–88 字节/条**（HOT_UPDATE，随记录头长度略有差异）。
- S1 两条 UPDATE 的回滚批次合计 **160 字节**，ROLLBACK 后数字不变，`pg_waldump` 可见 ABORT 记录。
- S3 并发 4 批次 × 5 设备 × 3 轮 = 60 条 UPDATE：各批次计数之和 **4824 字节**，
  与实例全局 insert-LSN 增量 **4824 字节完全相等（余量 0）**。
- 0 行匹配 UPDATE：WAL = 0。
- 全部断言：selftest **27/27**，http_test **24/24**。
