# 交付报告：Redis Cluster 扩槽迁槽双节点演练

- 交付日期：2026-12-03；**第二轮迭代：2026-12-04（整槽复制并发优化，见第 6 节）**
- 分支：`main`（工作区新增文件，未提交 git commit；见文末“交付核对”）
- 形态：FastAPI 单服务 + Docker Compose；进程内模拟两个逻辑节点，各持一个 SQLite 库存
- 入口：`docker compose up --build` 后访问 <http://localhost:8000/docs>

---

## 1. 需求对照与实现概览

| 需求（原话要点） | 实现位置 | 状态 |
|---|---|---|
| FastAPI 双节点演练，两节点各一个 SQLite 库存放已归槽样例键 | `app/storage.py::NodeStore`（`node-a.sqlite3` / `node-b.sqlite3`，表 `keys`）；`app/seed.py` 21 个样例键、17 个槽 | 已完成 |
| 复制与删源可分步操作 | `POST /api/migration/replicate`、`POST /api/migration/delete-source`；另有整槽批量端点 | 已完成 |
| 目标端有键才能删源 | `Drill.delete_source_key` 守卫：目标缺失 → `409 target_key_missing`，源键不动并记审计；可选 `require_value_match` 校验 sha256 | 已完成并测试 |
| 清点每槽“只在源 / 只在目标 / 两边都有”三份名单，须同一时点 | `GET /api/inventory`、`GET /api/inventory/slots/{slot}`；`Drill.inventory` + `PairSnapshot`（全局锁 + ATTACH 双库单读事务 + `snapshot_id/cluster_version`） | 已完成并并发测试 |
| 没法核实的槽标待查，其余槽照常返回 | 故障注入 `POST /api/drill/faults`（单槽/整节点）；待查槽 `status=pending_check`、名单 `null`、带 `reason`；逐槽 catch，其他槽正常 | 已完成并测试 |
| Docker Compose 启动，/docs 试跑 | `Dockerfile`、`docker-compose.yml`（端口 8000、命名卷、healthcheck）；`/docs` 实测 200 | 已完成（本沙箱无 Docker 守护进程，未实际构建，见第 4 节） |
| 自测“复制后未删源” | `tests/test_flow.py::test_replicate_without_delete_leaves_key_on_source` + smoke 第 3 组 | 已自测通过 |
| 清点与迁槽交错 | `tests/test_interleaving.py`（真实 uvicorn + 多线程读者 + 迁移者）、`tests/test_inventory.py::test_snapshot_is_linearizable_against_mutation` | 已自测通过 |
| 写清实现、实测结果、未完成项 | 本文件 + `README.md` | 已完成 |

### 1.1 代码结构

```
/workspace
├── Dockerfile                 # python:3.12-slim，装 requirements，uvicorn:8000，healthcheck
├── docker-compose.yml         # 单服务 slot-migration-drill + 命名卷 drill-data
├── requirements.txt           # fastapi 0.115.6 / uvicorn[standard] 0.34.0 / pydantic 2.10.4
├── requirements-dev.txt       # 再加 pytest / httpx / PyYAML
├── pytest.ini / ruff.toml / .gitignore / .dockerignore
├── README.md                  # 使用指南与 curl 流程
├── DELIVERY.md                # 本报告
├── app/
│   ├── config.py              # 数据目录（DRILL_DATA_DIR）、节点角色常量
│   ├── redis_slots.py         # Redis CRC16 + hash tag + key_slot（与 Redis 算法对齐）
│   ├── storage.py             # NodeStore（节点库存）、PairSnapshot（跨库同点读事务）、
│   │                          # ControlStore（版本号/槽登记/事件台账）、StoreUnavailable
│   ├── seed.py                 # 21 个样例键（hash-tag 键组 + 普通业务键 + 运维键）
│   ├── models.py               # Pydantic 模型与 OpenAPI  schema（含中文说明）
│   ├── services.py           # Drill 编排门面：复制/守卫删源/整槽/清点/故障/总览
│   └── main.py                # create_app 工厂、lifespan 播种、16 个路由、/ 清点面板
├── scripts/
│   ├── smoke.py               # 纯标准库端到端冒烟（27 项断言，可独立运行）
│   └── smoke.sh               # 等健康检查后调用 smoke.py
└── tests/                     # 27 个 pytest 用例（含真实 uvicorn 并发交错、smoke 子进程）
```

### 1.2 槽位与样例数据

- `app/redis_slots.py` 实现 Redis `src/crc16.c` 同款 CRC16（多项式 `0x1021`、初值 0），
  支持 `{hash tag}`：`CRC16(tag或整key) % 16384`。
- 算法向量核对：`crc16(b"123456789") == 0x31C3`；公开键位 `KEYSLOT foo=12182`、
  `hello=866`、`bar=5061` 均一致。
- 种子 21 键分布在 **17 个槽**。其中 `order:{batch-001}:{meta,items,payment,shipping}`
  4 键共享 tag，全部落在槽 **4877**，是整槽演练的主线；
  `order:{batch-002}:*` 落另一槽；其余购物车/会话/缓存/限流/排行榜/锁/配置/队列/统计键散列多槽。
- 初始状态：21 键全部只在源节点 `node-a.sqlite3`；`node-b.sqlite3` 为空；
  `control.sqlite3` 记录槽登记（`source_owned`）与单调版本 `cluster_version=0`。

### 1.3 迁槽操作语义

- **复制** `replicate_key`：从 node-a 读键 → 原样写入 node-b（值字符串 + sha256），
  源端一行不动；目标已存在且校验和相同则返回 `already_replicated`（幂等）；
  首次复制把槽台账置为 `migrating` 并递增 `cluster_version`、写事件。
- **删源** `delete_source_key`：
  1. 源键不存在 → `404 source_key_missing`；
  2. 目标无键 → **`409 target_key_missing`**，不删除、写 `blocked_target_missing` 事件；
  3. `require_value_match=true` 且两端 sha256 不一致 → `409 target_value_mismatch`；
  4. 通过守卫后删源、版本 +1；若该槽源端已无键，台账置 `target_owned` 并记 `cutover_at`。
- **整槽**端点逐键复用上述单键逻辑（RLock 可重入）：整槽删源把被守卫拦下的键
  汇总到 `blocked:[{key,reason,message}]`，已删的进 `succeeded`，不会因一个键未复制而中断。
  **（第二轮）整槽复制改为逐键提交、键间释放全局锁**，不再全程持锁；带收敛校验与
  复位中断，详见第 6 节。
- 每次操作都写 `events` 流水（动作、结果、版本、槽、键、明细 JSON），
  `GET /api/audit/events` 可按槽/键回看，供值班审计。

### 1.4 “三份名单同一时点”的保证

这是本演练的核心正确性点，采用三层机制：

1. **单一进程内的全局线性化锁** `Drill.lock`（`threading.RLock`）：
   所有写步骤（复制/删源/整槽/复位/补键/故障切换）与每一次清点都持同一把锁。
   清点从读取两边数据到分类出三份名单全程持锁，迁槽步骤不可能在中途插入，
   因此一份快照内的三份名单必然对应同一个已提交时点。
2. **跨库单读事务** `PairSnapshot`：清点时新开一条 SQLite 连接，
   `ATTACH DATABASE node-a.sqlite3 AS main`（主库）与 `node-b.sqlite3 AS node_b`，
   `isolation_level=None` 下显式 `BEGIN`，在同一读事务内读取同槽两边的 `keys` 表，
   读完 `COMMIT`；节点库启用 WAL、`busy_timeout=15s`。
3. **时点元数据**：信封返回 `snapshot_id`（uuid）、`taken_at`（UTC 毫秒）、
   `cluster_version`（仅随键数据变更单调递增）与 `consistency` 说明，可在日志/测试中核对。

分类规则按键集合运算：`source_only = A - B`、`target_only = B - A`、`both = A ∩ B`，
并回传计数与每条键的值/sha256/更新时间。阶段 `phase` 由两边实际存在数推导
（`source_owned / migrating / target_owned / empty`），不依赖可能滞后的台账状态。

并发正确性另有专门的确定性测试：在快照构建中注入 0.4s 延时，验证持锁快照期间
复制线程被阻塞、且快照看到的是复制前的 `source_only` 时点；真实 HTTP 交错压测见第 3 节。

### 1.5 “待查”槽语义

- 演练控制台可注入两类不可核实故障：
  - `POST /api/drill/faults {"scope":"slot","slot":N,"node":"node-b","mode":"block_read"}`：
    某节点某槽读被模拟阻断；
  - `{"scope":"node","node":"node-a","mode":"block_read"}`：整节点读故障。
- 清点构建每个槽前检查故障开关；读库抛出 `sqlite3.Error` 也会被逐槽捕获。
- 命中不可核实的槽：`status="pending_check"`、`reason` 说明来源、
  `counts/source_only/target_only/both` 一律为 **`null`**（区分“核实为空 `[]`”与“无法核实”）。
- 故障按槽/按节点隔离，`/api/inventory` 一次响应中其余槽仍是 `ok` 且名单完整；
  `GET /api/inventory/slots/{N}` 同样返回待查。`DELETE /api/drill/faults` 全量解除。
- 故障注入与解除也进审计流水；故障状态仅存于运行进程（复位会清除），不污染库存数据。

### 1.6 容器与试用面

- `Dockerfile`：`python:3.12-slim`，先拷 `requirements.txt` 装依赖以利用层缓存，
  再拷 `app/`、`scripts/`；`ENV DRILL_DATA_DIR=/app/data`；
  `HEALTHCHECK` 用标准库 urllib 打 `/health`；CMD 为单 worker uvicorn 监听 8000。
- `docker-compose.yml`：服务 `slot-migration-drill`，端口 `8000:8000`，
  命名卷 `redis-slot-drill-data:/app/data`，`restart: unless-stopped`。
- `/docs` 为 FastAPI 自带 Swagger UI（16 个路径、4 个中文标签分组、请求体 schema 齐全）；
  `/` 是一个零外部依赖的原生 JS 清点面板：卡片显示双节点键数/版本/故障数，
  每槽三列展示三份名单，待查槽红色卡片，并有“整槽复制/整槽删源/注入待查/解除/复位”按钮，
  每 15s 静默刷新。

---

## 2. 如何复现

```bash
# 方式 A：Docker Compose（交付目标方式；本报告环境未装 Docker，见第 4 节）
docker compose up --build
# 浏览器打开 http://localhost:8000/docs

# 方式 B：本地虚拟环境（本次实测使用的方式，Python 3.11.2）
python3 -m venv /tmp/drill-venv                 # 本机 ensurepip 缺失，
/tmp/drill-venv/bin/python /tmp/pip-bootstrap/get-pip.py   # 先用 get-pip 引导 pip
/tmp/drill-venv/bin/python -m pip install -r requirements-dev.txt
DRILL_DATA_DIR=/tmp/drill-final-data \
  /tmp/drill-venv/bin/python -m uvicorn app.main:app --host 0.0.0.0 --port 8000

# 另开终端：
bash scripts/smoke.sh                           # 27 项端到端断言
/tmp/drill-venv/bin/python -m pytest tests/ -v    # 27 个测试
/tmp/drill-venv/bin/ruff check app tests scripts/smoke.py
```

---

## 3. 实测结果（均为本机真实执行输出）

> 注：本节为第一轮（2026-12-03）记录。第二轮整槽复制并发优化后的最新实测
> （34/34 pytest、三场景演示 14/14、409 实测）见 **6.3 节**。

### 3.1 自动化测试：27/27 通过，且多轮稳定

命令：`/tmp/drill-venv/bin/python -m pytest tests/ -v`（工作目录 `/workspace`）

```
tests/test_redis_slots.py ........                                       7 passed
tests/test_flow.py ...........                                           11 passed
tests/test_inventory.py ......                                            6 passed
tests/test_interleaving.py ..                                             2 passed
tests/test_smoke_script.py .                                              1 passed
======================= 27 passed, 3 warnings in 10.18s ========================
```

- 3 个 warning 均为 starlette/websockets 在 TestClient 与 uvicorn 测试线程下的
  弃用提示（anyio BlockingPortal、websockets.legacy），与本应用逻辑无关。
- 全套件在清理前后共运行 **4 次**，结果均为 `27 passed`（耗时 9.6s–11.4s），
  并发/时序测试未出现抖动。
- 覆盖点名场景的用例：
  - `test_replicate_without_delete_leaves_key_on_source`：复制后断言
    `node_a.get_key(key)` 仍在、HTTP `/api/keys?node=node-a` 可见、清点中键在 `both`
    且不在 `source_only`，阶段 `migrating`。
  - `test_delete_source_blocked_when_target_missing`：未复制删源 → 409
    `target_key_missing`，源键仍在，审计有 `blocked_target_missing`。
  - `test_bulk_slot_flow_with_per_key_guard`：槽 4877 先复制 1 键再整槽删源 →
    1 成功 / 3 blocked 且三键仍在源端；随后整槽复制（3 个 both）→ 整槽删源 →
    4 键全部 `target_only`、`target_owned`。
  - `test_pending_slot_marked_others_returned_normally` 与
    `test_node_wide_fault_marks_all_slots_pending`：单槽/整节点待查语义。
  - `test_snapshot_is_linearizable_against_mutation`：延时快照期间复制线程被锁阻塞，
    快照内容为复制前时点。
  - `test_replicated_not_deleted_observed_during_interleaving`：
    后台真实 uvicorn（127.0.0.1 随机端口）+ 4 个读者线程持续 GET 清点，
    迁移者对槽 4877 整槽复制后停留 0.6s 再逐键删源；断言每份快照内部
    三名单不交、计数自洽，并**确实捕获到 `both==4` 的“已复制未删源”窗口**，
    最终 4 键 `target_only`。
  - `test_randomized_inventory_migration_stress`：6 读者 + 固定随机种子迁移全部 17 槽
    21 键（复制/删源随机交错、随机单点清点），收集 50+ 快照全部自洽、无 5xx、
    最终 node-a 键数 0、node-b 键数 21。
  - `test_smoke_script_end_to_end`：以子进程运行 `scripts/smoke.py` 打真实 uvicorn，
    断言退出码 0 且关键中文检查行出现。

### 3.2 端到端冒烟脚本对真实 uvicorn 进程：27/27 PASS

以最终代码启动 `uvicorn app.main:app --host 0.0.0.0 --port 8000`
（`DRILL_DATA_DIR=/tmp/drill-final-data`，模块级 `app` + lifespan 自动播种，
与容器 CMD 同构），执行 `BASE_URL=http://127.0.0.1:8000 bash scripts/smoke.sh`：

```
[smoke] service is up after 1 tries
== 冒烟演练目标: http://127.0.0.1:8000 ==
  PASS  GET /health -> 200
  PASS  GET /docs -> 200 且为 Swagger 页面
  PASS  GET /openapi.json -> 200
  PASS  POST /api/drill/reset -> 200
  PASS  总览：源节点有种子键、目标节点为空
  PASS  初始 4 个订单键都在 source_only            （槽 4877）
  PASS  复制 -> 200 replicated
  PASS  复制后源节点库存仍有该键（未删源）
  PASS  复制后未删源：meta 出现在 both
  PASS  目标无键删源 -> 409 target_key_missing
  PASS  被拒绝后源键仍然存在
  PASS  删源 -> 200 deleted 且 source_present=False
  PASS  源节点已无 meta 键
  PASS  删源后 meta 进入 target_only
  PASS  整槽复制 -> 源端剩余 3 键全部复制成功（meta 已先行迁走）
  PASS  整槽复制后、删源前：剩余 3 键在 both（meta 已在 target_only）
  PASS  整槽删源 -> 3 删除、0 拦截
  PASS  整槽迁完：4 键全部 target_only，阶段 target_owned
  PASS  审计包含 replicate / delete_source 事件
  PASS  种子数据覆盖多个槽
  PASS  注入故障 -> 200
  PASS  槽 1425 标记 pending_check 且名单为 null
  PASS  其余槽仍正常返回三份名单
  PASS  单槽清点同样返回待查
  PASS  解除故障后该槽恢复 ok
  PASS  审计包含 drill_fault 注入/解除事件
== 全部 27 项检查通过：http://127.0.0.1:8000 ==
（进程退出码 0；`grep -c '^  PASS'` = 27）
```

运行后数据目录确认为三个独立 SQLite 库（WAL 模式）：
`node-a.sqlite3`、`node-b.sqlite3`、`control.sqlite3`（各带 `-wal/-shm`）。

### 3.3 手工 curl 关键真实响应（节选）

```jsonc
// POST /api/drill/reset
{"reset":true,"seeded_keys":21,"tracked_slots":17,"cluster_version":0}

// POST /api/migration/replicate  {"key":"order:{batch-001}:meta"}
{
  "slot": 4877, "key": "order:{batch-001}:meta", "action": "replicate",
  "outcome": "replicated", "source_present": true, "target_present": true,
  "value_match": true, "cluster_version": 1,
  "inventory_url": "/api/inventory/slots/4877"
}

// GET /api/inventory/slots/4877 （复制后、删源前）
snapshot snap-72ef7ab9e6b6 version 1
counts {'source_only': 3, 'target_only': 0, 'both': 1, 'source_total': 4, 'target_total': 1}
source_only ['order:{batch-001}:items', 'order:{batch-001}:payment', 'order:{batch-001}:shipping']
both        ['order:{batch-001}:meta']
target_only []

// POST /api/migration/delete-source  {"key":"order:{batch-001}:items"}  -> HTTP 409
{"error":"target_key_missing","message":"目标节点 node-b 尚无键 'order:{batch-001}:items'：
  按演练规则“目标端有键才能删源”，本次删源被拒绝，源键保持不变。请先调用复制步骤。",
 "key":"order:{batch-001}:items","slot":4877,"code":"target_key_missing"}

// 注入槽 1425 故障后 GET /api/inventory
pending slot: 1425 pending_check lists= None None None
  reason= slot_read_fault:node-b（演练注入：目标端该槽库存无法核实）
normal slot example: 2007 source_owned {'source_only': 1, 'target_only': 0, 'both': 0, ...}
```

`GET /docs` 实测 `HTTP 200`（HTML 含 Swagger UI 标识）；`GET /` 实测
`HTTP 200, 11952 bytes`，内联脚本经 `node --check` 语法通过；
`/openapi.json` 列出 16 个路径。

### 3.4 静态核对

- `ruff check app tests scripts/smoke.py` → **All checks passed!**（配置见 `ruff.toml`，
  忽略 FastAPI 路由默认值 `Depends()` 的 B008 惯用法）。
- `python -m py_compile` 覆盖 `app/*.py`、`tests/*.py`、`scripts/smoke.py` 全部通过。
- `docker-compose.yml` 经 PyYAML 解析：服务 `['slot-migration-drill']`、
  卷 `['drill-data']`；`bash -n scripts/smoke.sh` 通过；两个脚本均已加可执行位。
- 依赖在全新 venv 中按 `requirements.txt` / `requirements-dev.txt` 安装成功
  （fastapi 0.115.6、uvicorn 0.34.0、pydantic 2.10.4、pytest 8.3.4、httpx 0.28.1）。

---

## 4. 环境限制与未完成项（如实说明）

> 注：第 1–7 条为第一轮记录，仍全部适用；第二轮新增的说明见 **6.4 节**。

1. **本沙箱没有 Docker**：`which docker/docker-compose/podman/nerdctl` 均无，
   无 `/var/run/docker.sock`、无 `dockerd`，当前用户无 sudo。因此
   **`docker compose up --build` 未在本环境实际执行**，Docker 镜像构建也未验证。
   已做的等效验证：compose YAML 语法/结构校验、Dockerfile 逐行审查、
   按同一 `requirements.txt` 建干净 venv 装依赖、用与容器相同的
   `uvicorn app.main:app --host 0.0.0.0 --port 8000` 命令与 `DRILL_DATA_DIR`
   环境变量启动真实进程并通过全部冒烟。在装有 Docker 的交付环境执行
   `docker compose up --build` 即可复现；若构建期拉 PyPI/基础镜像受限，
   需配置镜像源（Dockerfile 未内置国内源）。
2. **这是流程与清点语义的演练模拟器，不是真 Redis Cluster**：
   没有实现 RESP 协议、GOSSIP/集群总线、真实槽迁移的 `MIGRATE`/`CLUSTER SETSLOT`
   状态机，也没有启动 Redis 容器；两个“节点”是同一 FastAPI 进程内的两个 SQLite
   库存文件（符合任务明确指定的“各用一个 SQLite 库存”）。槽位号用真实 Redis
   CRC16 计算，键名/hash-tag 规则真实，但复制的是 SQLite 行而非 Redis key。
3. **同点锁的作用域是单进程**：Docker CMD 固定单 uvicorn worker；
   若手工以多 worker/多副本部署，进程内锁不再跨进程（SQLite WAL + busy_timeout
   仍保证不损坏，但“全局线性化快照”需改为跨进程协调或单写者）。Compass 演练场景单实例足够。
4. **待查故障是演练注入**（模拟节点读故障/槽校验挂起），不是从真实故障探测推导；
   代码同时对真实 `sqlite3.Error` 做了 pending 兜底，但未做磁盘级故障实验。
5. **无鉴权/多用户/持久化会话**：演练 API 与面板无认证，仅适用于内网演练；
   Swagger UI 静态资源默认走 CDN，浏览器在完全离线环境可能看不到渲染后的
   Swagger 界面（`/openapi.json` 与首页面板不依赖 CDN，功能不受影响）。
6. **未做的增强（如后续需要）**：真实 Redis 容器 + redis-py 的双节点对照、
   槽级 `CLUSTER SETSLOT` 状态机（importing/migrating）可视化时间线、
   清点快照的跨进程版本向量、CI 中加入 Docker build 与 compose 健康检查等待。
7. 工作区改动目前**未创建 git commit**（按约定仅在用户要求时提交）；
   所有源码、测试、脚本、配置与本报告均在 `/workspace` 工作树中。

---

## 5. 交付前核对（改动清单）

- 新增交付文件（`git status` 可见为未跟踪）：
  `Dockerfile`、`docker-compose.yml`、`.dockerignore`、`.gitignore`、
  `requirements.txt`、`requirements-dev.txt`、`pytest.ini`、`ruff.toml`、
  `README.md`、`DELIVERY.md`、`app/`（8 个模块）、`scripts/smoke.py`、`scripts/smoke.sh`、
  `tests/`（5 个测试文件 + conftest）。
- 已确认 `/workspace` 下无运行时 `data/` 入库（本地/测试数据均在 `/tmp` 或
  pytest `tmp_path`；`.gitignore` 忽略 `data/`、`*.sqlite3*`、缓存目录）。
- 最终验证顺序：ruff clean → `pytest tests/ -v` 27 passed → 最终代码启动
  uvicorn → `scripts/smoke.sh` 27/27 PASS → `/docs` 与 `/` HTTP 200。
- 验证用 uvicorn 进程已在核对完成后停止，8000 端口已释放，便于交付环境直接
  `docker compose up --build`（本沙箱无 Docker，compose 实际启动留待有 Docker 的环境）。

---

## 6. 第二轮迭代：整槽复制并发优化（2026-12-04）

> 背景（需求原话要点）：复制大槽时，值班员还要清点和迁移其他槽 —— 优化
> `/api/slots/{slot}/replicate`，让这些操作能在整槽复制结束前完成；
> 同槽写入若先于复制完成生效，就按写入后的状态完成复制；复制期间也能完成复位，
> 复位时未完成的旧复制须报中断，复位后不得再写库存或台账。

### 6.1 需求对照与实现概览

| 需求要点 | 实现位置 | 状态 |
|---|---|---|
| 清点、迁移其他槽能在整槽复制结束前完成 | `Drill.replicate_slot` 改为**逐键提交、键间释放全局锁**（`app/services.py`） | 已完成并实测 |
| 同槽写入先于复制完成生效 → 按写入后状态完成 | 收敛校验循环：每轮复制后锁内校验 `_slot_divergence_locked`，不一致就补一轮 | 已完成并实测 |
| 成功时源端仍有的每个键在目标端都有同值副本 | 最终校验在锁内通过才返回成功（键存在且 `value_sha256` 相同） | 已完成并实测 |
| 沿用原响应格式 | 成功仍返回 `SlotBulkResult`（`slot/action/attempted/succeeded/blocked`），无并发时逐字段与第一轮一致 | 已完成并回归测试 |
| 复制期间也能完成复位 | 复位与逐键复制交替持锁，复位在键间隙完成 | 已完成并实测 |
| 复位时未完成的旧复制须报中断 | 复位代际 `_reset_epoch` + `409 replication_interrupted` | 已完成并实测 |
| 复位后不得再写库存或台账 | 代际核对与写步骤在**同一临界区**；中断路径零写入 | 已完成并实测 |
| Docker Compose 启动、/docs 演示 | compose 增加慢放开关（注释位）；/docs 端点 summary/description 更新 | 已完成（沙箱无 Docker，等效验证同第一轮） |
| 试跑跨槽并发、同槽改值、复制中复位 | 新增 7 个 pytest 用例 + `scripts/demo_concurrent_replicate.py` 对真实服务 14 项断言 | 已实测通过 |

### 6.2 实现说明

**1) 逐键提交、键间让锁（解决“大槽复制阻塞一切”）**

- 原实现：`replicate_slot` 在 `with self.lock:` 内一口气复制全部键，复制期间
  清点、其他槽迁移、复位全部被全局锁挡住。
- 现实现：每个键的复制是独立的锁内临界区（复用 `replicate_key`，RLock 可重入），
  键与键之间在锁外 `_yield_between_keys()` 让出调度。清点、他槽复制/删源、
  复位都在键间隙插入并完成。
- 清点语义不变：单次清点仍全程持锁 + ATTACH 双库单读事务，三份名单仍来自同一时点；
  整槽复制期间发起的清点，观察到的是“已复制键数逐键推进”的某个中间时点，依然自洽。

**2) 同槽写入按写入后状态收敛**

- 每轮复制后，在锁内做最终校验：源端该槽每个键，目标端须存在且 `value_sha256` 相同。
- 校验不过就重新列键再复制一轮 —— 复制期间被改写的键（目标端是旧值）和期间新增的键
  （目标端缺失）都会被补复制；直到校验通过才返回成功。因此**返回成功时，
  “源端仍有的每个键在目标端都有同值副本”在锁内成立**。
- 同槽删源也是一种“写入先生效”：列键之后某键被并发删源的，单键复制会遇
  `source_key_missing`，整槽复制把该键记入 `blocked`（附原因）并跳过 —— 它已不属于
  “源端仍有的键”，不影响成功返回（`attempted = len(succeeded) + len(blocked)`）。
- 兜底：最多 `MAX_REPLICATE_ROUNDS = 100` 轮，极端“写入永不停歇”场景返回
  `409 replication_not_converged`（演练场景不会触发；已复制的键保持有效）。

**3) 复位中断（复位优先，旧复制零残留）**

- 新增进程内复位代际 `Drill._reset_epoch`：复位在锁内 +1。路由层两条复位路径
  （`reseed=true/false`）统一改走 `Drill.reset(reseed=...)`，修掉了第一轮中
  `reseed=false` 绕过 `Drill.reset()` 直接清库的分支。
- 整槽复制开始时记录代际；每个写步骤（列键、每键复制、最终校验）都在**同一临界区内**
  先核对代际再动手。代际已变 → 抛 `DrillError("replication_interrupted", 409)`。
- 因为“核对”与“写入”之间插不进复位，所以**复位完成后旧复制不会再有任何写入**；
  中断路径本身也不写审计事件（复位后写台账即污染新现场）。
- 中断响应（统一错误格式，真实抓取）：

```json
{
  "error": "replication_interrupted",
  "message": "槽 4877 的整槽复制被演练复位中断：复位前已复制 3 个键，未完成的键已放弃；复位后的新现场请重新发起整槽复制。",
  "slot": 4877,
  "completed_keys": 3,
  "interrupted_by": "drill_reset"
}
```

**4) 演练慢放开关（便于 /docs 演示）**

- 新环境变量 `DRILL_REPLICATE_KEY_DELAY`（秒，默认 0）：整槽复制每键之间的锁外延时，
  把大槽复制拉长成可观察的窗口；`docker-compose.yml` 已留注释位。测试代码用同名
  实例属性 `debug_replicate_key_delay`（默认值取自该环境变量）。

### 6.3 实测结果（均为本机真实执行输出）

**自动化测试：35/35 通过，连续多轮稳定**

新增 `tests/test_slot_replication_concurrency.py`（8 个用例：跨槽并发、同槽改值收敛、
同槽并发删源跳过、复位中断+零残留、HTTP 409 端到端、响应格式回归、
reseed=true/false 双路径中断）：

```
tests/test_slot_replication_concurrency.py ........        8 passed
======================== 35 passed, 3 warnings in 13.53s ========================
# 含原 27 个用例全部回归；多轮复跑结果一致（12.3s–13.5s）
```

**真实服务端到端（uvicorn 与容器 CMD 同构，`DRILL_REPLICATE_KEY_DELAY=0.1`）**

- 回归：`scripts/smoke.py` **27/27 PASS**；`GET /docs` 200；OpenAPI 中整槽复制端点
  已带新 summary/description。
- `scripts/demo_concurrent_replicate.py` **14/14 PASS**，关键实测输出：

```
-- 场景 1：跨槽并发 —— 大槽复制期间完成他槽迁移与清点 --
  PASS  他槽单键复制在整槽复制期间完成
  PASS  他槽守卫删源在整槽复制期间完成
  PASS  全量清点在整槽复制期间完成
  PASS  上述操作完成时整槽复制仍在进行
  PASS  整槽复制最终成功完成
  INFO  他槽迁移+清点耗时 0.03s；整槽复制总耗时 1.76s
-- 场景 2：同槽改值 —— 复制期间改写，按写入后的状态收敛 --
  INFO  已在复制进行中改写 4 个同槽键的值
  PASS  整槽复制成功结束（响应格式不变）
  PASS  源端仍有的每个键在目标端都有同值副本
  PASS  目标端保存的是改写后的新值
-- 场景 3：复制中复位 —— 旧复制报中断，复位后不再写库存/台账 --
  PASS  复位在整槽复制期间完成（无需等复制结束）
  PASS  未完成的旧复制报 409 replication_interrupted
  PASS  复位后目标端无旧复制残留（node-b 键数 0，node-a 重灌 21 键）
  PASS  复位后台账无旧复制写入的新事件
  PASS  复位后的新现场可重新整槽复制并成功
  INFO  复位耗时 0.05s；旧复制在复位后报中断
```

（场景 1/2 的大槽为 16 键：4 个种子键 + 演示脚本追加的 12 个同 tag 键。）

- curl 实测：后台 `POST /api/slots/4877/replicate` 进行中发起 `POST /api/drill/reset`，
  复制请求返回 **409**（响应体见 6.2 节 JSON），复位 200。
- `ruff check app tests scripts/smoke.py scripts/demo_concurrent_replicate.py`
  → **All checks passed!**

### 6.4 本轮未完成项与说明（如实）

1. **本沙箱仍无 Docker**：`docker compose up --build` 未实际执行，等效验证方式同
   第一轮（compose YAML 校验 + 与容器相同的 uvicorn CMD/环境变量起真实进程跑通全部
   冒烟与演示）。compose 仅新增环境变量注释，不影响第一轮已验证的构建路径。
2. **`attempted` 语义微调**：并发导致补复制或键被并发删源时，`attempted` =
   键操作总次数（= `len(succeeded) + len(blocked)`，≥ 唯一键数）；无并发干扰时与
   第一轮完全一致（= 源端键数），原有用例（`attempted == 4 / 3`）全部回归通过。
3. **收敛循环以“写入终会停歇”为前提**：持续不断的同槽写入理论上会多轮补复制，
   以 100 轮兜底（`replication_not_converged`）；演练与真实值班场景均不会触及。
4. **复位代际是进程内计数**：与第一轮“同点锁作用域是单进程”的前提一致
   （容器 CMD 固定单 uvicorn worker）；多副本部署需另做跨进程协调。
5. 中断时 `completed_keys` 只统计本次调用已处理的键数，不含更早调用复制的键；
   中断后已复制到目标端的键若早于复位，已被复位一并清空，无需额外补偿。
6. 工作区改动仍**未创建 git commit**（按约定仅在用户要求时提交）。

### 6.5 第二轮交付核对（改动清单）

- 修改：`app/services.py`（`replicate_slot` 逐键化 + 收敛校验 + 复位代际、
  `reset(reseed=...)` 统一、`debug_replicate_key_delay` 钩子）、
  `app/main.py`（复位路由统一走 `Drill.reset`、整槽复制端点文档）、
  `app/config.py`（`DRILL_REPLICATE_KEY_DELAY`）、
  `docker-compose.yml`（慢放开关注释）、`README.md`（并发语义小节、API 表、测试说明）、
  `DELIVERY.md`（本节）。
- 新增：`tests/test_slot_replication_concurrency.py`（8 用例）、
  `scripts/demo_concurrent_replicate.py`（三场景演示，纯标准库，可执行位已加）。
- 最终验证顺序：ruff clean → `pytest tests/ -q` 35 passed（多轮复跑一致） →
  慢放开关启动真实 uvicorn → smoke 27/27 PASS → 三场景演示 14/14 PASS →
  curl 实测 409 → 停止服务、释放 8000 端口。
