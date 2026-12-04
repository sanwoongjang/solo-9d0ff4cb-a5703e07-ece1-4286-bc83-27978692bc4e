# Redis Cluster 扩槽迁槽 · 双节点演练（FastAPI + 双 SQLite）

值班视角的迁槽清点演练：模拟 Redis Cluster 扩容时把槽从**源节点 `node-a`** 迁到
**目标节点 `node-b`**。两个逻辑节点各用一个独立的 SQLite 库存存放“已归槽的样例键”。
复制与删源是两个独立步骤，**目标端有键才允许删源**；清点时每个槽返回三份同点名单：

| 名单 | 含义 | 迁槽中的典型时刻 |
|---|---|---|
| `source_only` | 只在源端 node-a | 已归槽但**还没复制** |
| `both` | 两边都有 | **已复制、仍留在源节点**（值班最关心的状态） |
| `target_only` | 只在目标端 node-b | 源键已删、槽已切到目标 |

无法核实的槽返回 `status: "pending_check"`（待查），三份名单为 `null`，其余槽照常返回。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 打开交互式文档： http://localhost:8000/docs
# 首页清点面板：     http://localhost:8000/
# 健康检查：         http://localhost:8000/health
```

数据保存在命名卷 `redis-slot-drill-data`（容器内 `/app/data`，含
`node-a.sqlite3`、`node-b.sqlite3`、`control.sqlite3`）。复位演练：

```bash
curl -X POST http://localhost:8000/api/drill/reset -H 'Content-Type: application/json' -d '{}'
```

停止：`docker compose down`（保留数据）；彻底清空：`docker compose down -v`。

## 本地直接运行（无 Docker）

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export DRILL_DATA_DIR=./data          # 可选，默认 ./data
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

> 本仓库在 Python 3.11 上开发与自测；Docker 镜像使用 `python:3.12-slim`。
> 注意：容器 CMD 为单 uvicorn worker，这是“同点快照”进程内锁成立的前提。

## 在 /docs 试跑（推荐顺序）

打开 <http://localhost:8000/docs>，按标签分组操作；或直接用脚本：

```bash
bash scripts/smoke.sh                 # 自动等待服务并跑 27 项端到端断言
# 或： python3 scripts/smoke.py
```

手工 curl 主线（样例键 `order:{batch-001}:meta` 用 Redis CRC16 算法落在槽 **4877**，
同 tag 的 4 个键同槽）：

```bash
B=http://localhost:8000
curl -s -X POST $B/api/drill/reset -H 'Content-Type: application/json' -d '{}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # 初始：4 键全在 source_only

# 步骤一：复制（不删源）
curl -s -X POST $B/api/migration/replicate \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'
curl -s $B/api/inventory/slots/4877 | python3 -m json.tool      # meta 出现在 both

# 守卫：目标端没有 items 键，删源被 409 拒绝，源键不动
curl -s -i -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:items"}'

# 步骤二：目标已有 meta，删源成功 -> meta 进入 target_only
curl -s -X POST $B/api/migration/delete-source \
  -H 'Content-Type: application/json' -d '{"key":"order:{batch-001}:meta"}'

# 整槽批量：先整槽复制，再逐键守卫删源（未复制的键进 blocked）
curl -s -X POST $B/api/slots/4877/replicate
curl -s -X POST $B/api/slots/4877/delete-source

# 待查演练：把槽 1425 在 node-b 上注入读故障 -> 该槽 pending_check，其余槽正常
curl -s -X POST $B/api/drill/faults -H 'Content-Type: application/json' \
  -d '{"scope":"slot","slot":1425,"node":"node-b","mode":"block_read"}'
curl -s $B/api/inventory | python3 -m json.tool
curl -s -X DELETE $B/api/drill/faults
```

## API 一览

| 方法与路径 | 作用 |
|---|---|
| `GET /health` | 健康检查、版本、数据目录、台账版本 |
| `GET /` | 内置清点面板（三份名单 + 一键迁移/故障演示，原生 JS） |
| `GET /docs` / `/redoc` / `/openapi.json` | Swagger / ReDoc / OpenAPI |
| `GET /api/overview` | 双节点键数、槽数、故障、跟踪槽数 |
| `GET /api/slots` / `GET /api/slots/{slot}` | 槽位阶段与计数摘要/详情 |
| `GET /api/keys?node=node-a\|node-b&slot=&key=` | 直接查看某节点 SQLite 库存 |
| `GET /api/inventory[?slot=N]` | **同点清点全部（或单个）已跟踪槽**，返回快照信封 |
| `GET /api/inventory/slots/{slot}` | 单槽同点清点 |
| `POST /api/migration/replicate` | 复制单键 源→目标（不删源，幂等） |
| `POST /api/migration/delete-source` | 删源单键；目标无键 → `409 target_key_missing`；可选 `require_value_match` |
| `POST /api/slots/{slot}/replicate` | 整槽复制源端全部键（逐键提交，不阻塞清点/他槽迁移/复位；复位则报 `409 replication_interrupted`） |
| `POST /api/slots/{slot}/delete-source` | 整槽逐键守卫删源，未满足者列入 `blocked` |
| `POST /api/drill/reset` | 清空库存/台账/故障并重新灌入 21 个样例键（17 个槽） |
| `POST /api/drill/seed` | 幂等补齐样例键 |
| `POST /api/drill/keys` | 追加自定义样例键（自动 CRC16 算槽并登记） |
| `GET/POST/DELETE /api/drill/faults` | 查看/注入/解除“库存无法核实”故障（待查） |
| `GET /api/audit/events` | 复制、删源、守卫拦截、故障注入的审计流水 |

## 同点时点是怎么保证的

1. **进程内可重入锁**：所有迁槽写步骤与每次清点都在同一把 `threading.RLock` 内，
   清点计算三份名单期间不会有任何复制/删源插入（线性化时点）。
2. **跨库单读事务**：清点用一条 SQLite 连接 `ATTACH` 两个节点库，显式 `BEGIN` 后
   在同一读事务里读取同槽两边数据（WAL + busy_timeout）。
3. **快照信封**：每次清点返回唯一 `snapshot_id`、UTC `taken_at` 和台账单调
   `cluster_version`，便于核对与审计。
4. **待查不编造**：任一边读取被故障开关阻断或抛出 SQLite 错误时，该槽
   `status=pending_check`、三份名单与计数为 `null`；逐槽捕获，不影响其他槽。

槽位号使用与 Redis 一致的 CRC16（`CRC16(key) % 16384`，支持 `{hash tag}`），
已用 `crc16("123456789")==0x31C3`、`KEYSLOT foo==12182`、`KEYSLOT hello==866` 核对。

## 整槽复制的并发语义

`POST /api/slots/{slot}/replicate` 针对“复制大槽时值班员还要清点和迁移其他槽”
做了并发优化：

1. **逐键提交、键间让锁**：整槽复制不再全程持全局锁，每个键的复制是独立的
   锁内临界区，键与键之间释放锁。复制大槽期间，清点、其他槽的迁移步骤与
   演练复位都能正常完成，不必等整槽复制结束。
2. **同槽写入按写入后状态收敛**：每轮复制后在锁内校验“源端仍有的每个键在
   目标端都有同值副本”。若复制期间同槽键被改写/新增（写入先于复制完成
   生效），校验会发现目标端值已落后并自动补一轮，直到一致才返回成功。
3. **复位可中断复制**：复位会推进复位代际；进行中的整槽复制在下一个写步骤
   发现代际已变，立即以 `409 replication_interrupted` 报中断，且自复位完成起
   不再向库存或台账写入任何内容。复位后的新现场可重新发起整槽复制。

现场演示：以慢放开关启动服务（`DRILL_REPLICATE_KEY_DELAY=0.1`，
compose 中已留注释位），在 /docs 发起整槽复制后并行操作其他接口，或运行
`python3 scripts/demo_concurrent_replicate.py` 自动演示跨槽并发、同槽改值、
复制中复位三个场景。

## 测试

```bash
pip install -r requirements-dev.txt
pytest tests/ -v          # 35 个用例：算法、流程、守卫、待查、并发交错、整槽复制并发、冒烟子进程
bash scripts/smoke.sh     # 对已启动服务的 27 项端到端断言
python3 scripts/demo_concurrent_replicate.py   # 整槽复制三场景并发演示（需服务以 DRILL_REPLICATE_KEY_DELAY>0 启动）
ruff check app tests scripts/smoke.py   # lint（B008 为 FastAPI Depends 惯用法，已配置忽略）
```

详细实现说明、实测结果与未完成项见 **[DELIVERY.md](DELIVERY.md)**。
