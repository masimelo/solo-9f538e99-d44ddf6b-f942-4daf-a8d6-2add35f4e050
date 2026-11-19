# PostgreSQL 演练台

两个互相独立的网页演练：

1. **行锁演练**（`/`）：当一个 `UPDATE` 被 PostgreSQL 行锁挂住时，从网页上找出**真实**的持锁者，
   并只解除本演练造成的这一次阻塞。
2. **VACUUM 快照诊断**（`/vacuum`）：普通 VACUUM 跑完后，读快照是否还留住了旧行版本。

行锁演练照常使用，下面先说明 VACUUM 快照诊断，再说明行锁演练。

## VACUUM 快照诊断（`/vacuum`）

回答值班问题：**普通 `VACUUM` 跑完后，一个可重复读读快照是否还钉住了旧行版本？**

每轮在专用样例表 `vacuum_drill_counter`（`autovacuum_enabled = false`）上执行，
**每次只跑一轮更新**：

1. 重置样例表为一行 `reading = 0`；
2. 网页（应用进程内）打开一个 `REPEATABLE READ` 快照会话并读取计数
   （会话为 `idle in transaction`，快照保持到用户结束为止）；
3. 另一条连接 `UPDATE … SET reading = reading + 1` 并**真实提交**；
4. 快照仍打开时运行普通 `VACUUM (VERBOSE)`，记录 **移除** 与 **仍留在表中** 的旧版本数；
5. 发起页结束快照后，在同一张表上**复测**（同样只运行一次普通 VACUUM）。

页面展示：

- 快照会话 PID、`backend_start`、`application_name`、隔离级别、事务开始时间、存活状态；
- **快照读数**（第 2 步）与 **当前读数**（第 3 步提交后），首测后还会通过快照会话复读，
  证明 VACUUM 之后快照仍看到旧值；
- 每次测量一行：移除的旧版本数、仍留在表中的旧版本数、VACUUM 后的 live/dead 元组数、
  可回收 cutoff 及其滞后 XID 数、完成时间；
- 结论：快照留住 / 未观察到留住 / 无法确认（并列出复测时其他可能钉住旧版本的会话）。

### 约束与生命周期

- **两次测量之间不再更新样例表**。第 3 步提交后的 `reading` 与 `xmin` 作为基线，
  每次 VACUUM 前后都会复核；若样例表被任何其他会话更新，本轮标记为
  `measure_failed` 并说明原因，不再采信该次测量。
- **只有发起页能维持快照**。开始诊断后浏览器跳到
  `/vacuum/{id}?key=…`；`key` 只出现在发起页中。发起页按
  `DIAG_HEARTBEAT_INTERVAL_SECONDS`（默认 5 秒）发送心跳：
  - 打开其他页面（含历史记录页）只能查看，没有 `key`，既不能发心跳也不能结束快照；
  - 发起页停留在首测结果即可——只要页面开着，心跳持续，快照就一直保留。
- **关页或断网**：心跳停止；服务器看门狗在
  `DIAG_HEARTBEAT_TIMEOUT_SECONDS`（默认 25 秒，最迟 30 秒内含看门狗周期）
  后中断本轮并释放数据库中的快照会话，随后用独立连接确认该会话已消失。
  会话本身还设置了 `idle_in_transaction_session_timeout` 作为应用进程死亡的兜底。
- **重连后显示中断阶段**：`interrupted`（心跳超时）、`snapshot_lost`（快照会话意外失效）、
  `measure_failed`（测量失败，含样例表被更新、VACUUM 无统计输出等）、`error`（初始化失败）。
  阶段记录（`phase_history`）保留每一步及说明；页面提供“重新开始”，会先清理本轮会话。
- **异常即清理**：上述任何异常都会终止本轮 `snapshot/write/vacuum` 三个应用名下的会话，
  并再次确认快照 PID 已不在 `pg_stat_activity` 中。

## 行锁演练（`/`）

- **真实数据库会话**：每轮演练在 PostgreSQL 中创建两个连接
  - 持锁会话：`BEGIN` 后执行 `SELECT ... FOR UPDATE` 锁住演练行（`idle in transaction`）；
  - 受阻更新：另一连接执行 `UPDATE lock_drill_row …`，被行锁挂住。
- **页面展示**：两端 PID、`backend_start`（会话启动时间）、事务开始时间、当前状态、
  `wait_event_type/wait_event`、`pg_blocking_pids()` 给出的**实际阻塞者**、
  双方持有的锁及阻塞关系明细表。
- **安全解除**
  - 只在「当前演练状态为 blocked，且数据库刚确认 `holder_pid ∈ pg_blocking_pids(waiter_pid)`」
    时开放按钮；
  - 提交时用**单条 SQL**（`_TERMINATE_IF_STILL_BLOCKING_SQL`）原子地复核
    「原会话仍存活（pid + backend_start + 记录中的 application_name）且仍阻塞原更新」，
    复核通过才 `pg_terminate_backend`，因此 pid 复用、会话改名、阻塞关系变化都不会误杀。
  - 页面令牌与轮次一一对应：旧页面（会话结束、服务重启、开始新一轮后）提交会被
    403/410 拒绝，绝不会关闭新会话。
- **以真实结果判定**：解锁后等待受阻连接真实执行 `COMMIT`；判定只看
  `UPDATE ... RETURNING` + `COMMIT` 的结果，并用独立连接复核行值。
  - 终止失败、命令返回成功但 `COMMIT` 未完成、或仍存在其他阻塞者时，判定为
    **未恢复**，并列出当前阻塞者。
  - 重复提交返回同一判定，不会再次终止任何会话。
- **清理**：`结束本轮演练`、开始新一轮、服务关闭都会按身份三元组终止本演练的两个会话；
  启动时清理上一进程遗留的 `lockdrill:*` 会话。

## 运行（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

`docker compose` 会启动 PostgreSQL 16 与 Web 应用。Web 服务固定单 worker，
因为演练会话、快照会话与页面凭据保存在进程内（数据库会话本身在 PostgreSQL 中）。

打开 http://localhost:8000 为行锁演练，http://localhost:8000/vacuum 为 VACUUM 快照诊断。

## 本地运行

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export DATABASE_URL=postgresql://drill:drill@localhost:5432/drill
uvicorn app.main:app --port 8000
```

## 配置

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `DATABASE_URL` | `postgresql://drill:drill@localhost:5432/drill` | 应用连接串 |
| `DRILL_SESSION_PREFIX` | `lockdrill` | 会话 `application_name` 前缀 |
| `BLOCK_CONFIRM_SECONDS` | `5` | 等待数据库确认阻塞关系的时间 |
| `RELEASE_WAIT_SECONDS` | `10` | 终止后等待受阻更新真实结束的时间 |
| `REFUSED_WAIT_SECONDS` | `2` | 未终止时等待其自行结束的时间 |
| `DRILL_TTL_SECONDS` | `1800` | 超时自动结束的演练时长 |
| `DB_CONNECT_TIMEOUT` | `5` | 连接超时（秒） |
| `DIAG_HEARTBEAT_TIMEOUT_SECONDS` | `25` | 发起页无心跳多久后释放快照（≤30 秒内完成释放） |
| `DIAG_HEARTBEAT_INTERVAL_SECONDS` | `5` | 发起页心跳间隔 |
| `DIAG_WATCHDOG_INTERVAL_SECONDS` | `1` | 服务端检查心跳与快照存活状态的周期 |

> 注意：生产库上使用 `pg_terminate_backend` 需要相应权限；演练请使用专用数据库/角色。

## 测试

测试需要真实 PostgreSQL（会创建 `lock_drill_test` / `vacuum_diag_test` 角色与数据库，
请指向一次性实例）：

```bash
TEST_DATABASE_URL=postgresql://postgres@localhost/postgres pytest -q
```

行锁演练覆盖：真实阻塞关系、正常解锁恢复、服务重启后的旧页面、结束演练后的旧页面、
会话身份被篡改（拒绝终止且不释放锁）、终止成功但无提交结果（判未恢复）、
旧会话已消失但更新已提交（按真实结果判恢复）、重复解锁幂等。

VACUUM 快照诊断覆盖：首测（快照打开）旧版本留在表中、复测（快照结束）被回收、
两次测量之间样例表不被更新、只有发起页能维持/结束快照、心跳超时后数据库快照已释放、
中断后重连显示阶段并可重新开始、快照意外失效与测量失败的阶段标记和会话清理、
新一轮结束上一轮。

## 接口

行锁演练：

- `GET /`、`POST /drill/start`、`GET /drill/{id}`
- `POST /drill/{id}/release`、`POST /drill/{id}/end`（表单，含 `token`）
- `GET /api/state`、`GET /api/drills/{id}`、`POST /api/drills/{id}/release|end`（JSON）

VACUUM 快照诊断：

- `GET /vacuum`、`GET /vacuum/{id}?key=…`、`POST /vacuum/start`
- `POST /vacuum/{id}/end-snapshot`、`POST /vacuum/{id}/end`（表单，含 `key`）
- `GET /api/vacuum/state?vacuum_id=…&key=…`
- `POST /api/vacuum/{id}/heartbeat|end-snapshot|end`（JSON，含 `key`）

公共：`GET /healthz`
