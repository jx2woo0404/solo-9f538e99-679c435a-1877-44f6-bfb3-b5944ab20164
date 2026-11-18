# 制品目录历史查询与逐步上线服务

发布值班工程师的两类工作台：
1. 追查“误上线时制品目录实际指向哪个版本”的历史查询系统；
2. 在依赖兼容版本对约束下逐件升级制品、每步源库核对后原子提交的上线编排。

源 PostgreSQL 中的制品目录（制品编号 / 服务名 / 版本 / SHA-256）通过
**一致基线 + 逻辑复制**被完整捕获到本地 SQLite 仅增日志，可按任意已捕获
提交点回看整张目录，支持删除后编号重用、多行事务整体可见。上线执行进度
写入**独立的** SQLite 进度库，与仅增捕获历史互不污染。

## 1. 架构与正确性设计

```
PostgreSQL 源库 (artifacts 固定四列)
   │  ① 建逻辑复制槽 test_decoding + pg_export_snapshot 导出一致性快照
   │  ② 另开连接 SET TRANSACTION SNAPSHOT 复用快照做整表基线
   │  ③ 从槽 LSN 持续消费逻辑变更流（walsender）
   ▼
捕获工作线程（FastAPI 进程内 daemon thread）
   │  每个源事务：先整体写 SQLite（行变更 + 提交点同一事务）
   │              落盘成功后才 send_feedback 推进源端槽位
   ▼
SQLite 历史库（WAL，仅增不改）  ←→  FastAPI 网页 / JSON API
```

### 关键不变量

| 需求 | 实现方式 |
| --- | --- |
| 一致基线，普通 SQL 不中断 | 建槽与 `pg_export_snapshot()` 在同一事务完成；基线用 `SET TRANSACTION SNAPSHOT` 读一致性快照，源库无需停机、普通读写照常提交 |
| 基线前开始、基线后提交的事务不漏 | 该事务对导出快照不可见（不进基线），但其提交记录的 LSN 晚于槽起始 LSN，必然出现在逻辑流中被补捕获（自测第 2 组确定性验证） |
| 多行事务整体可见 | 一个源事务的全部行变更与提交点在**同一个 SQLite 事务**落盘，不存在半条事务 |
| 删除后重用编号保留旧历史 | `artifact_history` 仅追加，每行带 `change_type` 与提交点；按编号取“最后一条 ≤ 查询点”的记录重建目录，DELETE 与后续 INSERT 各自留痕 |
| 源断连 / 强杀重启后续接 | 复制槽持久化在源库；应用重启从槽位重放，SQLite 以源事务 xid 为主键幂等去重；断线自动指数/固定退避重连 |
| 不确认尚未落盘的更改 | 严格“先 SQLite commit，后 `send_feedback(flush_lsn=...)`”；keepalive 与无关消息一律不回送反馈。自测断言槽 `confirmed_flush_lsn` 永不超前已落盘提交点 |
| 初始化未完成不开放历史 | 状态机 `INITIALIZING → STREAMING / ERROR`；未到 STREAMING 时 `/api/points`、`/api/directory`、`/api/history/*` 一律 503 |
| 固定结构的增改删 | 网页/API 只接受 `insert/update/delete` 三类操作，pydantic 判别联合按 `op` 分流，仅四列，sha256 强制 64 位十六进制；无任何 DDL/任意 SQL 通道 |

### SQLite 表结构（`/data/history.db`）

- `capture_state`：阶段、槽名、基线 LSN、最近提交点/消息 LSN、错误信息。
- `txns`：源事务 xid（主键）、提交 LSN、提交时间。
- `artifact_history`：仅增变更链（BASELINE/INSERT/UPDATE/DELETE），带 xid、
  提交 LSN 与数值化 LSN，支持按提交点过滤与编号重建。

上线进度库（`/data/rollouts.db`，独立文件）：

- `rollouts`：执行号、起始提交点、状态（ACTIVE/DONE/ABORTED）、目标与依赖
  快照、规划顺序、中止原因。
- `rollout_steps`：每步的目标版本/SHA、**执行前全部相关制品的预期快照**、
  状态（PENDING/DONE，只进不退）、源事务 xid 与 WAL LSN 结果。

## 1A. 逐步上线的正确性设计

| 需求 | 实现方式 |
| --- | --- |
| 从已捕获提交点选起始目录 | 规划/创建接口的 `point` 必须是 `/api/points` 中存在的已捕获 LSN，否则 404；规划基于该点重建的整目录，不直接读源库瞬时值 |
| 至多 4 件制品，录入目标版本/SHA-256/依赖版本对 | pydantic 强制 1..4 件、sha256 为 64 位十六进制；依赖边 `(A 依赖 B)` 带若干 `(B 版本, A 版本)` 对，**只有列出的版本对可共存**，未声明依赖的制品不受限制 |
| 给出每步都兼容的顺序，无安全顺序禁止发起 | 规划器枚举全部排列（≤4! = 24），逐状态检查所有依赖边；起始/每个中间/终态全部兼容才返回顺序（编号字典序首个，结果确定）；无安全顺序时 `/plan` 返回 `safe=false`(409)，`POST /api/rollouts` 同样 409，执行号不会生成 |
| 每步先在源库核对再原子提交 | 每个步骤在**一个源 PostgreSQL 事务**内：`SELECT ... FOR UPDATE` 锁定全部相关行 → 逐行核对版本+SHA 仍等于上一步预期 → 仅全部相符才 UPDATE 当前制品并提交；核对范围 = 目标制品 ∪ 所有依赖边触及制品 |
| 普通 SQL/其他网页操作改动目录即停止余步、不覆盖现值 | 核对发现任一行缺失或版本/SHA 不符（且不属于本步自身的幂等窗口）→ 源事务回滚、执行号置 ABORTED、已提交步骤原样保留、剩余步骤明确列出，之后拒绝一切步骤提交 |
| 响应丢失后同一步重试只回已有结果 | 两道幂等：① 进度库中该步已 DONE → 直接回送存储的结果（`idempotent_replay=true`），不接触源库写路径；② 源库已是目标值而进度未登记（源事务已提交、响应丢失）→ 识别为“此前已生效”，补登 DONE，不重复 UPDATE |
| 进度与源库原子性 | 源事务成功提交后才写进度库；源库连接等基础设施故障不改变执行号状态（保持 ACTIVE/PENDING，返回 502），可安全重试；步骤状态机只允许 PENDING→DONE，绝不回退或覆盖 |
| 并发提交 | 进程内步骤串行锁 + 源库行锁 + 进度库状态机三重保障；并发的同一步请求只有一个产生实际 UPDATE，其余全部幂等返回 |
| 捕获滞后分开展示 | `/api/capture/lag` 同时返回源 PostgreSQL 实时目录与 SQLite 已捕获末端目录及两侧 LSN；未捕获更新只出现在源侧，捕获历史里绝不存在 |

## 2. 用 Docker Compose 启动（交付方式）

```bash
docker compose up --build
# 网页：http://localhost:8000/
# 源 PostgreSQL：localhost:5432（user/pass/db = postgres/postgres/postgres）
```

- `postgres` 服务：`postgres:16-bookworm`，已开启 `wal_level=logical`，
  命名卷 `pgdata` 持久化；首次启动自动执行 `init/01_schema.sql`
  幂等建表并播种 3 行示例数据。
- `app` 服务：本仓库构建的 Python 3.12 镜像，命名卷 `historydata`
  挂载到 `/data` 持久化 SQLite；`restart: unless-stopped`，源库健康检查
  通过后才启动。
- 两侧均为命名卷，`docker compose down` 不丢数据，`down -v` 才清空。

## 3. 网页功能（单页应用，无前端构建）

1. **捕获进度**：阶段徽章、复制槽、基线/最近提交 LSN、已捕获事务数、
   历史行数、最近错误，3 秒自动刷新。
2. **成组修改源目录**：动态增删 insert/update/delete 行，整组在一个源事务
   提交；任一操作失败整组回滚。
3. **捕获滞后对照**：左侧源 PostgreSQL 实时目录、右侧 SQLite 已捕获末端
   目录，滞后时高亮提示；未捕获的更新不会出现在右侧历史中。
4. **提交点回看与起始目录选择**：列出 BASELINE 与每个源事务提交点
   （LSN、xid、时间、变更行数），点击“选为起始目录”即把该点作为上线规划
   基线，并查看该时刻整张目录。
5. **单编号完整历史**：含 BASELINE/INSERT/UPDATE/DELETE 全链，
   直观验证“删除后重用编号，旧历史保留”。
6. **逐步上线编排**：动态录入 1..4 件目标制品（版本 + SHA-256）与依赖兼容
   版本对；先计算兼容顺序（无安全顺序明确禁止），确认后生成执行号，
   再逐件点“提交第 N 步”，实时显示每步状态、源事务 xid/LSN、剩余步骤；
   中止时红标显示原因且保留已提交步骤。

## 4. HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/progress` | 捕获状态与进度（初始化期也可用） |
| GET | `/api/source/artifacts` | 源库当前目录 |
| GET | `/api/capture/lag` | 源 WAL LSN vs 已捕获末端 LSN 及两侧目录对照 |
| POST | `/api/source/operations` | 成组增改删，单源事务，失败整组回滚 |
| GET | `/api/points` | 全部可查询提交点（未就绪时 503） |
| GET | `/api/directory?point=0/16B3748` | 该提交点（含）的整目录 |
| GET | `/api/history/{artifact_no}` | 单编号完整变更链 |
| POST | `/api/rollouts/plan` | 只规划不发起：返回安全顺序，或 409 `safe=false` |
| POST | `/api/rollouts` | 规划通过后创建执行号；无安全顺序 409 禁止发起 |
| GET | `/api/rollouts` | 执行号列表 |
| GET | `/api/rollouts/{execution_id}` | 执行号详情（步骤、预期、结果、剩余步骤） |
| POST | `/api/rollouts/{execution_id}/steps` | 提交下一步；重试同一步幂等回已有结果；外部改动致 409 并中止 |

上线请求示例：

```bash
# 1) 规划：5001 依赖 5002，只有列出的 (5002版本, 5001版本) 对可共存
curl -X POST localhost:8000/api/rollouts/plan -H 'Content-Type: application/json' -d '{
  "point": "0/16B3748",
  "targets": [
    {"artifact_no": 5001, "target_version": "2.0.0", "sha256": "1111…(64hex)"},
    {"artifact_no": 5002, "target_version": "2.0.0", "sha256": "2222…(64hex)"}
  ],
  "dependencies": [
    {"artifact_no": 5001, "depends_on": 5002, "pairs": [
      ["1.0.0", "1.0.0"], ["2.0.0", "1.0.0"], ["2.0.0", "2.0.0"]
    ]}
  ]}'
# 2) 安全顺序为 5002 → 5001；确认后创建执行号（同 body 改打 /api/rollouts）
# 3) 逐步提交；响应丢失时原样重试即可，只会拿到同一份结果
curl -X POST localhost:8000/api/rollouts/RO-20261118082019-01c6f42c/steps \
  -H 'Content-Type: application/json' -d '{"step_no": 1}'
```

## 5. 自测

### 5.1 解析器与规划器单元测试

```bash
python3 -m unittest tests.test_decoder tests.test_planner -v
```

- `test_decoder`：BEGIN/COMMIT、带空格与转义引号的值、DELETE 仅主键、
  其他表/DDL 忽略。
- `test_planner`：无依赖任意顺序、依赖强制顺序、中间状态不兼容则无安全
  顺序、起始状态不兼容拒绝、三制品链、未声明依赖不受限、输入校验与
  4 件上限。

### 5.2 端到端自测（77 项断言）

`tests/selftest.sh` 在本机自动拉起一个便携 PostgreSQL（不依赖 Docker）、
启停应用并完成全链路验证：

```bash
# 可选：指定本机 PostgreSQL 二进制位置
export PGBIN=/path/to/postgresql/bin PGCLIENT=/path/to/client/bin
bash tests/selftest.sh
```

覆盖场景：

1. 初始化窗口历史接口 503，完成后 STREAMING 与基线目录正确；
2. **跨基线事务**：通过应用内置测试钩子
   （`TEST_INFLIGHT_ARTIFACT_NO` 环境变量，默认关闭）确定性构造
   “基线快照点之后打开、基线落盘之后提交”的事务，断言不进基线、
   不被遗漏、在其提交点可见；
3. 多行事务只产生一个提交点、同事务插入/删除同时生效；
4. 删除后重用编号，旧历史链完整（BASELINE,DELETE,INSERT）；
5. 失败整组回滚、非法 sha256/非法 LSN 参数校验；
6. `kill -9` 强杀应用后重启：事务数不重复、最后更新仍在、
   槽 `confirmed_flush_lsn` 不超前已落盘 LSN、续接后新变更继续捕获；
7. 源 PostgreSQL 重启后应用自动重连恢复 STREAMING，恢复后变更不丢；
8. **逐步上线全链路**（专用制品 5001..5005，不与前序场景共享状态）：
   - 依赖强制规划顺序、未声明依赖不受限、无安全顺序 409 禁止发起、
     超 4 件/未知制品等输入校验；
   - 执行号生成、跳步拒绝、逐步入源库原子提交、DONE 状态收敛；
   - 同一步重复提交幂等回放（同一源事务 xid，不重复 UPDATE）；
   - 模拟响应丢失（源库已改、进度未写）后重试只补登不覆盖；
   - 普通 SQL 外部改动目录后下一步核对失败 → 409、ABORTED、已提交步骤
     保留、剩余步骤标明、外部现值原样保留、后续提交继续被拒；
   - 8 个并发请求同一步：仅 1 个实际 UPDATE，其余全部幂等成功；
   - 捕获暂停钩子确定性制造滞后窗口，断言未捕获更新只在源侧、不入历史，
     追平后才进入；
9. SQLite（历史库 + 上线进度库）与 PostgreSQL 数据目录均落盘持久化。

最近一次结果：**77 passed / 0 failed**；单元测试 **13 passed / 0 failed**。

## 6. 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PG_DSN` | 本地开发 DSN | 源库 libpq 连接串，Compose 中指向 `postgres` 服务 |
| `SQLITE_PATH` | `/tmp/capture/history.db` | 捕获历史库路径（Compose 中为 `/data/history.db`） |
| `ROLLOUT_SQLITE_PATH` | `/tmp/capture/rollouts.db` | 上线执行进度库路径（Compose 中为 `/data/rollouts.db`） |
| `REPLICATION_SLOT` | `artifacts_history_slot` | 逻辑复制槽名 |
| `SOURCE_TABLE` | `artifacts` | 捕获的源表（结构固定） |
| `REPL_STATUS_INTERVAL_S` | `5` | 复制协议 keepalive 间隔 |
| `REPL_RECONNECT_BACKOFF_S` | `2` | 断线重连退避秒数 |
| `CAPTURE_INIT_SLEEP_MS` | `0` | 测试钩子：拉长初始化窗口 |
| `TEST_INFLIGHT_ARTIFACT_NO` | `0`(关) | 测试钩子：跨基线事务编号 |
| `TEST_INFLIGHT_SLEEP_S` | `3` | 测试钩子：在途事务持有秒数 |
| `TEST_CAPTURE_PAUSE_MS` | `0`(关) | 测试钩子：每条逻辑消息处理前暂停毫秒数，制造确定性捕获滞后窗口 |

## 7. 已知边界 / 未完成项

- 逻辑解码使用 PostgreSQL 内置 `test_decoding`（无需安装插件），解析器
  依赖本项目固定的四列结构；表结构变更不在支持范围内（需求明确禁止 DDL）。
- 历史库与上线进度库均为单进程 SQLite，适合值班排查/编排类读多写少场景；
  多副本水平扩展需更换存储层。
- 依赖兼容版本对按精确字符串匹配版本号；不支持语义化版本范围（如 `^1.2`），
  可共存组合必须逐条列出。
- 复制槽若被人工从源库删除，应用进入 ERROR 并在 `/api/progress` 暴露，
  不会自动重建（重建会使旧 LSN 失效，需人工确认后清空历史库重新基线）。
- 上线执行号一旦 ABORTED 不提供自动恢复/继续接口（需求要求停止余步）；
  需要时按当前源目录重新选点、重新规划生成新执行号，已提交步骤的事实
  保留在旧执行号与捕获历史中。
- 沙箱环境未提供 Docker 守护进程，Compose 文件只做了 YAML 静态校验，
  未经本机 `docker compose` 实跑；应用本体已用同等配置在本机
  PostgreSQL 15 + uvicorn 下完成全部端到端验证；Compose 镜像基于官方
  `python:3.12-slim` 与 `postgres:16-bookworm`。
