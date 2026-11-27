# 促销改价核对 · 中心 / 门店补同步系统

促销改价后，门店 SQLite 副本偶尔残留旧价。本项目用 **两个独立 FastAPI 服务**
（中心 `central`、门店 `store`）+ **各自独立的 SQLite 卷** 实现：

- 商品号 `1..4096` 的改价 / 下架（Swagger `/docs`），可只写一边模拟漏同步；
- 两边各自维护 16 叉分层校验摘要，改一个商品每边固定只写 **4 条摘要**（含商品/流水/版本，单事务共 7 行，`≤16`）；
- 核对在每边一个一致性快照事务内只读**已提交摘要**，逐点查询、**查空也算 1 条读数**，两边合计硬预算 **512**；
- 差异 `≤3`：找齐全部差异商品、生成/替换补同步单与名单，返回**实读数**；差异 `>3` 或发单失败：报错并**保留原单及名单**；
- 收银对单：当前待处理单名单内的商品查中心，其余查门店，逐条标明 `source=central|store` 与中文来源；
- 凭最新单严格补同步：发单后任一边出现“其他（人工）改动”即整体跳过；
- 可演练“门店已独立提交补写、确认丢失”，随后分别直查**门店实价+版本**与**中心单据状态**；
- 单边/两边重启后可凭**原单号续办**：`(order_id, product_id)` 幂等台账保证同单同商品只补写一次；
  乐观版本条件保证续办**不覆盖发单后被改过的价格**；
- 中心确认（或续办核对台账）且发单后无其他改动，单据 `completed/restored`，收银才恢复查门店；
- 待确认期间改价/下架一切照常，这些写操作不会自动换单；下一次成功核对发单时，**新单与名单在同一事务整体替换**；
- 所有已提交状态（单据、名单、门店幂等台账、版本）都在 SQLite 卷中，重启不丢；
- 支持 `docker compose up --build` 一键启动，也支持裸机双进程 / 单进程方式。

---

## 1. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
# 中心 Swagger : http://localhost:8000/docs     （演练台 http://localhost:8000/ui）
# 门店 Swagger : http://localhost:8001/docs     （演练台 http://localhost:8001/ui）
```

- 中心容器 `gsb-central`：宿主机 `8000` → 容器 `8000`，命名卷 `central-data:/data`
- 门店容器 `gsb-store`  ：宿主机 `8001` → 容器 `8000`，命名卷 `store-data:/data`
- 两个 SQLite 文件分别是 `/data/central.db`、`/data/store.db`（独立卷）

### 裸机本地运行（无需 Docker）

```bash
python3 -m pip install -r requirements.txt

python main.py
# 等价于同时启动 127.0.0.1:8000(central) 与 127.0.0.1:8001(store)，数据落在 ./data/
```

也可分两个终端：

```bash
ROLE=central DATA_DIR=./data/central CENTRAL_URL=http://127.0.0.1:8000 \
  STORE_URL=http://127.0.0.1:8001 python3 -m uvicorn app.main:app --port 8000

ROLE=store   DATA_DIR=./data/store   CENTRAL_URL=http://127.0.0.1:8000 \
  STORE_URL=http://127.0.0.1:8001   python3 -m uvicorn app.main:app --port 8001
```

或使用脚本（支持真实 kill/重启，数据与 pid 在 `DATA_ROOT`，默认 `./data`）：

```bash
scripts/dev_services.sh start all
scripts/dev_services.sh restart store     # 只重启门店
scripts/dev_services.sh restart all       # 两边都重启
scripts/dev_services.sh status
```

---

## 2. 30 秒演练（curl）

```bash
C=http://localhost:8000; S=http://localhost:8001

# 1) 造一个差异：门店旧价 15.0，中心新价 19.9（各自只写一边）
curl -s -X POST $S/products/7/price  -H 'Content-Type: application/json' -d '{"price":15.0}'
curl -s -X POST $C/products/7/price  -H 'Content-Type: application/json' -d '{"price":19.9}'
#    下架：POST /products/7/delist ，body 可带 {"side":"central"}

# 2) 核对摘要：差异<=3 -> 找齐 + 发单；响应里有 reads_total/central_reads/store_reads/empty_reads
curl -s -X POST $C/reconcile -H 'Content-Type: application/json' -d '{}'

# 3) 收银对单：#7 查中心，#8（不在单上）查门店，每条都有 source/source_label
curl -s "$C/cashier?ids=7,8"

# 4) 凭最新单补同步（发单后任一边若有人工改动 -> skipped=true）
curl -s -X POST $C/sync -H 'Content-Type: application/json' -d '{}'
curl -s "$C/cashier?ids=7"        # 已恢复 source=store
```

### 丢确认 / 重启续办 / 不覆盖后改价

```bash
# 发一张含 #7 的单后：
curl -s -X POST $C/drill/lost-ack -H 'Content-Type: application/json' \
  -d '{"product_id":7}'           # 门店已提交补写，但不通知中心

curl -s $S/products/7/actual      # 门店实价 + version（前缀别名：$C/store/products/7/actual）
curl -s $C/orders/latest           # 中心单据仍是 pending / confirmed=false

# 重启单边或两边（compose: docker compose restart central store）后，凭原单号：
curl -s -X POST $C/orders/ORD-000001/resume -H 'Content-Type: application/json' -d '{}'
#   已提交过的(单,商品) -> outcome=already_applied，绝不二次写；
#   发单后被改过、版本对不上的商品 -> outcome=conflict，保留后来的价格不覆盖。

curl -s -X POST $C/orders/ORD-000001/confirm -d '{}'   # 也可只做“中心确认”（读门店台账）
```

### 差异 >3 / 发单失败

```bash
# 任意方式造成 >=4 个商品不一致后：
curl -s -X POST $C/reconcile -d '{}'
# HTTP 400, error=too_many_differences，带 diff_count 与 reads_total(<=512)；
# GET /orders/latest 仍是原单、原名单。

curl -s -X POST $C/drill/fail-next-order -d '{}'  # 武装“下一次发单失败”
# 再以 <=3 差异调用 /reconcile -> HTTP 500 order_issue_failed；原单与名单不变。
```

---

## 3. 校验摘要与读数预算（为什么一定 ≤512 / ≤16）

`4096 = 16³`。商品号 `id` 映射到槽位 `id-1 ∈ [0,4095]`，编码为 3 位十六进制，
构成每层 16 叉、深度 3 的摘要树：

| level | prefix 示例 | 节点数上界 | 含义 |
|---|---|---:|---|
| 0 | `""` | 1 | root |
| 1 | `a` | 16 | 首 hex 位 |
| 2 | `ab` | 256 | 前两 hex 位 |
| 3 | `abc` | 4096 | 商品叶（哈希只覆盖 存在性/上下架/价格分，不覆盖本地版本号，避免同价不同版本造成假差异） |

- **写放大**：一次商品写在同一事务内写 `products ×1 + change_log ×1 + meta ×1 +
  叶/两级内部/root 摘要 ×4 = 7` 行；补写再多一条 `repair_applies` 台账 = 8 行。
  摘要写固定 4，总行数 ≤8，均 `< 16`。每次写接口响应都带 `digest_writes /
  row_writes / write_stats / within_digest_limit`，`GET /stats` 有累计观测。
- **核对读数**：DFS 逐层批量点查，每个 key 无论命中与否都计 1（`empty_reads` 为查空数）。
  - 两边全一致：只读两个 root = **2**；
  - 3 个差异分散在不同一级/二级分支的最坏情况：`2 + 32 + 3×32 + 3×32 = 226`；
  - 发现第 4 个差异立即中止，任意 `>3` 情形上界约 **290**；
  - 因此成功发单与超量报错路径都远低于合计 **512** 的硬预算；响应字段
    `reads=read_count=actual_reads=reads_total=central_reads+store_reads`，并带
    `within_budget`。
- **同一时点 / 已提交**：核对开始时每边各开一个 SQLite 读事务快照
  （`POST /internal/snapshots`），整棵树的读取与名单商品取值都钉在该快照上，
  只能读到已 COMMIT 的数据；同时把两边的 `global_version/user_version` 钉入单据，
  作为“发单后是否另有改动”的栅栏。SQLite 运行在 WAL + `synchronous=FULL`。

---

## 3.5 摘要缺项 / 哈希有误：凭重建号逐步重建（每步 ≤64）

中心（或任一边）**商品实价 `products` 与变更流水 `change_log` 完好，但核对用的
`digest_nodes` 缺项或哈希错误**时，在 `/docs`（tag `25-摘要重建`）操作：

```bash
C=http://localhost:8000
# 1) 启动重建，拿到重建号 RB-000001（同时冻结一份“开工时原摘要”供排障）
RID=$(curl -s -X POST $C/digest/rebuild/start -H 'Content-Type: application/json' -d '{}' \
      | python3 -c 'import sys,json;print(json.load(sys.stdin)["rebuild_id"])')

# 2) 凭重建号逐步推进；每次调用对“商品记录/变更流水”的实读合计 <=64，
#    按商品号 1..4096 逐个点查，查空也计 1 条（空库首步 reads=empty_reads=64）。
curl -s -X POST $C/digest/rebuild/$RID/step -H 'Content-Type: application/json' -d '{}'
#    也可：POST /digest/rebuild/step  body {"rebuild_id":"RB-000001"}
#    进度：GET /digest/rebuild/$RID （重启后重建号仍在，可继续 step）

# 3) 一直 step 到 status=completed；或直接 /finish（服务端连续跑完，内部每步仍 ≤64）
curl -s -X POST $C/digest/rebuild/$RID/finish -d '{}'
```

规则与响应字段（均有大量别名）：

- **读数口径**：step 响应顶层 `reads=actual_reads=read_count=step_reads` 为本步实读，
  `empty_reads/product_reads/log_reads` 为本步分类读数，`reads_total` 为累计；
  `progress` 内有 `processed/scanned/products_total/percent/cursor_id/next_product_id` 等。
  商品扫描固定 4096 次点查（`4096/64=64` 个扫描步），流水追平阶段每条流水计 1、
  关联商品点查（含查空）再计 1，单步合计硬上限 64（`batch_size` 再大也钳到 64）。
- **以实价+流水为准**：叶摘要全部由 `products` 重算；开工后发生的变动通过重放
  `seq > start_global_version` 的 `change_log` 追平。启用事务为 `BEGIN IMMEDIATE`，
  在同一事务内追平到当前 `MAX(seq)`、全量重算内部节点、`DELETE+INSERT...SELECT`
  原子换入 `digest_nodes` 并把 `digest_epoch/generation` +1。因此新摘要反映**启用时
  已提交的全部商品变动**。
- **期间写操作一切照常**：改价/上架/下架仍只在原写事务内写固定 4 条摘要，
  单商品总行写仍为 7（补写 8），`≤16`；重建不向商品写事务追加行。
- **核对不可用**：只要本边 `digest_state=rebuilding`，`POST /reconcile` 及所有别名
  一律 **503 `digest_unavailable`**（门店重建时中心编排会指明 `side=store`，
  门店端口转发也保留 503）。此路径不写任何单据，**原单与名单不换**；
  `/cashier` 照旧按当前 active 单路由。
- **世代栅栏**：`GET /digest/generation` 给当前 `digest_generation/epoch` 与
  `token=dg-<n>`。核对在快照开启时钉住两边世代；发单事务内复查中心世代，发单前
  再查门店世代。若核对读到的世代事后被重建启用而停用（epoch 前进 / 状态重建中），
  发单被拒（**409 `digest_generation_stale`** 或 503 `digest_unavailable`），
  原单/名单保留。也可在 `/reconcile` body/query 或 `X-Digest-Generation` 头中
  带回 `digest_generation/generation/epoch/digest_token` 做显式栅栏。
- **原摘要排障视图**：启动时把当时的 `digest_nodes` 冻结复制到
  `digest_original_nodes`。`GET /digest/original/root`、
  `/digest/original/product/{id}`（或 `GET /digest/root?original=1`、
  `?source=original`、`?generation=original`）可查看开工时摘要；普通
  `GET /digest/root` 仍看当前活动摘要。
- **失败/重启**：每个成功 step 在同一事务提交进度与重建节点；step 内异常整体回滚，
  进度停在上次提交点（可用 `POST /drill/fail-next-rebuild-step` 演练）。
  任务、节点、冻结副本、世代全部在 SQLite，重启后 `GET /digest/rebuild/{rid}`
  与继续 step 即可。`POST /digest/rebuild/{rid}/abort` 可放弃重建并恢复核对开关。
- 完工后再核对，读数预算**仍是合计 512**（空树两边 root 一致时实读 2）。
- 自测：`python3 scripts/rebuild_check.py`（53 项断言，含真实双重启续建）。

---

## 4. 单据状态机与收银来源

```
                 reconcile (差异1..3，事务内插单+名单并切换 active_order_id)
   (none) ────────────────────────────────► pending / issued_pending_confirmation
                                                 │
                 ┌───────────────────────────────┼───────────────────────────────┐
                 │ sync：两边无 user 改动         │ drill/lost-ack                │ 发单后任一边有 user 改动
                 │ -> 门店幂等补写 -> 中心确认     │ 门店台账已提交、中心未确认      │ -> /sync 返回 skipped
                 ▼                               ▼                              │   （原单保留，不写入）
        clean ? completed/restored         pending（可直查两边）                  │
        cashier -> store                   resume/confirm 读台账结算 ────────────┤
                 │                               │                              │
                 │              全部台账已提交且 clean -> completed/restored     │
                 │              全部已提交但 dirty -> confirmed(hold)            │
                 │              有版本冲突/中心已移动 -> pending/conflict/stale  │
                 ▼                                                              ▼
        之后若再有人工改动：收银口径仍以 completed 单的 cashier_source=store 为准；
        下一次 reconcile 产生的新 pending 单会原子替换 active 单与名单，重新把名单内商品切到 central。
```

- “其他改动”只统计 `change_log.origin='user'` 且 `seq > 单据钉住的 *_user_seq`；
  本单自己的 `origin='repair'` 补写不算“其他改动”。
- 门店 `repair_applies PRIMARY KEY(order_id,product_id)`：同单同商品全局只可能有一行提交；
  续办先读台账，命中即 `already_applied` 且不再执行 UPDATE，所以之后再改的价格不会被重放覆盖。
- 未提交过台账的商品使用 `WHERE id=? AND version=?`（不存在商品用“必须仍不存在”）的乐观条件；
  发单后被改过则 0 行命中，返回 `conflict` 并保留新价。
- 中心侧若发单后又移动了同一商品，续办不会拿旧单目标强推，标记 `stale` 并跳过该商品。

收银规则（`GET /cashier?ids=1,2,3`，在 8000 或 8001 上调都可，会自动跨边取数）：

- 当前 active 单且 `cashier_source=central`：其 `product_ids` 为待处理 → 查中心；
- 其他所有 id → 查门店；
- 每个 item 含 `source`(`central`/`store`)、`side`、`source_label`(`中心`/`门店`)、`pending`、
  实价/状态/版本；顶层还有 `central_ids/store_ids/pending_ids/routing`。
- 不带 `ids` 时默认返回当前挂起名单（等价 `GET /cashier/sheet`）。

---

## 5. HTTP 接口速查

两个服务暴露同一套 app（按 `ROLE` 启用本地库或跨边转发），常用路径如下（另有大量别名）：

| 用途 | 方法 & 路径 |
|---|---|
| 改价 / 下架 / 上架 | `POST /products/{id}/price`、`/delist`、`/relist`；`PUT /products/{id}` |
| 本边实价+版本 | `GET /products/{id}/actual`、`GET /products/{id}` |
| 来源前缀直查（任意节点自动路由） | `GET /store/products/{id}/actual`、`GET /central/products/{id}/actual` |
| 核对+发单 | `POST /reconcile`（GET 也可）、`/verify`、`/check`、`/orders/reconcile`、`/api/reconcile` |
| 查单 | `GET /orders/latest`、`/orders/{oid}`、`/orders`、`/active-order`、`/central/orders/latest` |
| 严格补同步 | `POST /sync`、`/orders/latest/sync`、`/orders/{oid}/sync`、`/api/sync`、`/replenish` |
| 重启续办 | `POST /resume`、`/orders/{oid}/resume`、`/recover` |
| 中心确认 | `POST /confirm`、`/orders/{oid}/confirm` |
| 门店补写台账 | `GET /orders/{oid}/ledger`、`GET /internal/repair/{oid}` |
| 收银对单 | `GET /cashier?ids=`、`/cashier/sheet`、`/cashier/item/{id}`、`POST /cashier/check` |
| 故障演练 | `POST /drill/lost-ack`、`POST /drill/fail-next-order` |
| 摘要观察 | `GET /digest/root`、`GET /digest/product/{id}`、`GET /stats` |
| 摘要重建（64/步） | `POST /digest/rebuild/start`、`POST /digest/rebuild/{id}/step`、`GET /digest/rebuild/{id}`、`POST /digest/rebuild/{id}/finish`、`POST /digest/rebuild/{id}/activate`、`GET /digest/status`、`GET /digest/generation` |
| 开工时原摘要 | `GET /digest/original/root`、`GET /digest/original/product/{id}`、`GET /digest/root?original=1` |
| 运维 | `GET /`（接口索引）、`GET /ui`（演练台）、`/docs`、`/health`、`/version`、`POST /admin/reset` |

写接口的 `side/target` 取值：`local`（默认，只写收到请求的这个服务）、
`central`（别名 `center`）、`store`、`both`（别名 `all/dual`）；
也识别 `central_only/store_only/both=true` 等字段。价格默认单位为**元**
（数字或 `"19.90"` 字符串均可），也支持直接传整数分 `price_cents`。

---

## 6. 配置 / 环境变量

| 变量 | compose 默认 | 说明 |
|---|---|---|
| `ROLE` | `central` / `store` | 节点角色 |
| `DATA_DIR` | `/data` | SQLite 目录（每边挂自己的命名卷），库文件 `{ROLE}.db` |
| `CENTRAL_URL` | `http://central:8000` | 门店/中心访问中心的地址 |
| `STORE_URL` | `http://store:8000` | 中心访问门店的地址 |
| `ALLOW_RESET` | `1` | 是否开放 `POST /admin/reset` |
| `SNAPSHOT_TTL` | `300` | 核对快照秒级TTL |

---

## 7. 自动化验收脚本

[`scripts/smoke_e2e.py`](scripts/smoke_e2e.py) 是零测试框架依赖的端到端脚本
（使用 `httpx`，会真实 kill/重启两边进程），覆盖本 README 中全部硬规则：

```bash
pip install httpx
DATA_ROOT=/tmp/gsb_e2e scripts/dev_services.sh start all
python3 scripts/smoke_e2e.py
```

最近一次运行：`PASS=67 FAIL=0`，所有核对场景实测 `reads_total ≤ 226`
（4096 全量分歧的提前中止场景为 98），均 `< 512`。

---

## 8. 目录结构

```
app/
  config.py       # 环境配置与常量(4096/3/512/16)
  db.py           # SQLite、WAL/FULL、事务、快照会话
  digests.py      # 16叉摘要树：哈希、路径重建、点查
  rebuild.py      # 摘要重建：重建号/逐步64读/冻结原摘要/世代栅栏/原子启用
  utils.py        # 价格换算、side 归一、序列化
  service.py      # 本边商品写、幂等条件补写、台账、freshness
  orders.py       # 单据/名单事务、原子换单、序列化
  peer.py         # 中心<->门店 httpx 客户端
  orchestrator.py # 核对DFS/发单、skip、resume/confirm、丢ACK、收银路由
  main.py         # FastAPI 路由与全部别名
  ui_html.py      # /ui 单页演练台
main.py           # `python main.py` 双进程启动器 / `uvicorn main:app`
central.py/store.py  # `uvicorn central:app` / `uvicorn store:app` 便捷垫片
scripts/dev_services.sh
scripts/smoke_e2e.py
Dockerfile  docker-compose.yml  requirements.txt
```
