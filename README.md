# 日志归档值班台（Flask + 双归档进程 + Docker Compose）

值班员需要知道：有几份日志成品已可下载（累计归档数）、几份还在压缩（在途数）。
本项目用 Flask 提供网页与 API，两个相互独立的归档进程把样例轮转日志压成 gzip，
进程可分别强停（`kill`）或重启，页面可下载成品并查看 Prometheus 指标。

## 架构

```
浏览器/值班员 ──HTTP──▶ web (Flask, :8000, threaded)
                         │  SQLite（/data/state/archiver.db，WAL）
                         │  成品 /data/artifacts，半成品 /data/tmp，样例 /data/samples
            ▲            ▲
            │ HTTP 心跳(2s)/长轮询领单(挂起·派单即唤醒)/上报发布
   archiver-1        archiver-2      （两个独立容器，可分别 kill/start）
```

- 状态全部集中在 web 的 SQLite 中，worker **无状态**，只通过 HTTP 交互；
  因此对 worker 发 SIGKILL（等价 `docker compose kill`）不会留下锁或脏内存状态。
- **空闲领单改为长轮询 + 条件变量唤醒**（本次改造）：worker 空闲时发
  `POST /api/tasks/claim {"worker_id": ..., "wait": true}`，web 在
  `db.wait_for_claim()` 中挂起该请求（单次上限 `CLAIM_WAIT_TIMEOUT`，
  镜像 Compose 设 20s、代码默认 25s）；等待期间 worker 不再每秒发领单请求，
  web 也不做定时队列查询。值班页表单或 `POST /api/tasks` 派单提交后，
  `db.create_task()` 在同一把 SQLite 锁内 `commit + notify_all`，挂起的
  领单请求被立即唤醒。条件变量绑定在同一把 `RLock` 上，“查空→挂起”与
  “插入→提交→通知”互斥，派单恰好撞上进程开始等候也不会丢唤醒。到上限仍无
  单则返回与旧版一致的 `404 {"error":"no task"}`，worker 立即重新挂起。
- 认领语义不变：仍按 `created_at` 升序取第一个 `worker_id IS NULL OR
  worker_id = 自己` 的 PENDING 任务，条件 UPDATE 原子抢占 + 部分唯一索引
  兜底；**指定单只可能被指定进程领走，任意单只由一个进程领走**。
  不带 `wait` 的 `/api/tasks/claim` 仍是“查一次、无单立即 404”的立即领单
  用法（脚本/手工调用与旧客户端兼容）。
- 等待期间心跳线程（默认 2s）、任务压缩后的 finish 发布、值班页 3s 自动
  刷新与 `/metrics` 抓取全部照常（web 以 `threaded=True` 运行，长轮询占用
  独立工作线程）。值班页进程表新增“空闲 · 长轮询等候派单”徽标；
  `GET /api/claim-stats` 与 `/metrics` 新增等候者数、领单请求/队列查询计数。
- worker 每 2s 发一次心跳；web 在**任何抓取**（页面/API/metrics/下发任务）前
  先执行僵尸回收：心跳超过 `HEARTBEAT_TIMEOUT`（默认 10s）的 worker，其
  `COMPRESSING` 任务转为 `INTERRUPTED` 并立即从在途数剔除，半成品 `.tmp`
  被清理；另一个 worker 的任务不受影响。
- 成品先写 `tmp/<id>.gz.tmp`，gzip 完成后 `os.replace` 原子改名到
  `artifacts/`，再上报发布；下载端只会看到完整 gzip。

## 关键语义与实现位置

| 需求 | 实现 |
| --- | --- |
| 累计数与在途数取自同一时点 | `app/db.py::snapshot()` 持锁后先回收、再在同一事务语义下读取 `counters.archived_total` 与在途计数；页面与 `/metrics` 共用该函数，metrics 另输出 `archiver_snapshot_timestamp_seconds` 标明快照时间 |
| 开放下载时才计入累计，且每任务只计一次 | `app/db.py::publish_task()` 用条件 `UPDATE ... WHERE status='COMPRESSING'` 发布，仅首次发布对计数器 +1；重复 finish 幂等返回 200 且不重复计数（实测第 3 组） |
| 重启后保留累计数 | 计数与任务均落 SQLite，容器共享命名卷 `archiver-data`；worker/web 重启均不丢（实测第 6、7 组） |
| 强停未发布任务标为中断，下次抓取即在途剔除 | `app/db.py::_reap_dead_workers()` + `app/web.py::_reap_before_read`（实测第 4 组） |
| 另一进程照常压缩 | worker 只认领 `worker_id IS NULL OR = 自己` 的 PENDING 任务，部分唯一索引保证每 worker 至多一个在途任务；实测强停 archiver-1 后 archiver-2 正常发布 |
| 成品下载 | `GET /download/<task_id>`，仅 DONE 任务可下载，文件名 `<源日志>.gz` |
| Prometheus | `GET /metrics`：`archiver_archived_total`(counter)、`archiver_inflight_tasks`/`pending`/`interrupted`/`done`(gauge)、`archiver_worker_up{worker_id}`、快照时间戳；本次新增 `archiver_claim_waiting_workers` 与 `archiver_claim_requests_total{mode}`、`archiver_claim_db_checks_total`、`archiver_heartbeat_requests_total`（后四个为 web 进程内计数） |
| 空闲不轮询、派单即唤醒 | worker 发 `wait:true` 长轮询；`app/db.py::wait_for_claim()` 在 `_claim_cond = threading.Condition(_lock)` 上挂起，`create_task()` 提交后同锁 `_notify_new_task()` 唤醒；单次上限 `config.CLAIM_WAIT_TIMEOUT`，到点 404 后 worker 立即重挂（实测空闲 8s 领单请求/队列 SELECT 增量均为 0） |
| 派单与“开始等候”交错不丢唤醒 | check-then-wait 与 insert-commit-notify 共用同一把 RLock：派单先持锁则等候者首次 `claim_task` 即见单；等候者先持锁则 `Condition.wait` 原子放锁，派单的 notify 必达。`tests/test_claim_race.py` 40 轮 0~3ms 随机交错全部正确 |
| 指定单只给指定进程、任意单只被领一次 | 唤醒可定向（指定进程未在等候则不广播，其下次立即查询自然取单）；领取仍走原 `ORDER BY created_at` + 条件 UPDATE + 部分唯一索引；e2e 第 10 组与 24 单突发交错验证亲和与计数 |
| 立即领单用法保留 | `POST /api/tasks/claim` 不带 `wait` 时行为与旧版完全一致（心跳 + 单次 `claim_task`，无单立即 404）；`tests/test_claim_race.py` 覆盖空队列快速 404 与有单 200→压缩→发布全链路 |
| 等候期间其他功能不受影响 | 心跳独立线程照常；finish/下载不变；`/metrics` 与值班页并发可用（web `app.run(threaded=True)`，垫片服务器本就多线程）；`GET /api/claim-stats` 暴露等候者与开销计数供自测 |

## 运行方式（Docker Compose）

```bash
docker compose up --build
# 打开 http://localhost:8000
```

页面上选择样例轮转日志与目标进程（或“任意空闲进程”）下发压缩任务。
启动约 2 秒后，进程表中两个归档进程应显示蓝色“空闲 · 长轮询等候派单
（派单即唤醒）”，此时 `docker compose logs archiver-1` 看不到每秒领单，
只有长轮询到 20s 上限时才有一条 `idle: no claimable task, long-poll re-armed`。
值班页派单演示：

1. **任意单**：任一 Sampler 行的下拉保持“任意空闲进程”，点“压缩”——
   两个等候进程中原子认领成功的一个秒级开始压缩，页面 3s 自动刷新后可见
   COMPRESSING→DONE 与下载链接；
2. **指定单**：下拉选 `archiver-2`（或 archiver-1）再点“压缩”——
   任务列表“进程”列始终是所选进程，另一个进程不领取；
3. 也可用 API 派单并观察唤醒延迟与 `curl -s localhost:8000/api/claim-stats`。

两个归档进程独立控制：

```bash
docker compose kill archiver-1      # 强停（SIGKILL），其在途任务在下次抓取时标 INTERRUPTED
docker compose start archiver-1     # 重启，累计数保留，可继续领新任务
docker compose logs -f archiver-2
```

> 长轮询上限由 web 的 `CLAIM_WAIT_TIMEOUT` 控制（Compose 设 20s，代码默认
> 25s）；worker 的客户端读超时 `CLAIM_REQUEST_TIMEOUT` 默认 45s，需大于该上限。
> 派单唤醒是事件驱动的毫秒级，上限只负责兜底与周期重挂。

> worker 显式配置 `restart: "no"`：强停后保持停止，由值班员显式启动，
> 才能真实演示“强停/重启”语义。

样例日志在 web 首次启动时幂等生成于 `/data/samples`：
`app.log.1`（小，秒成）、`app.log.2`（中）、`app.log.3`（大，压缩持续数秒，
便于在压缩中途强停复现中断）。

## 自测与实测结果（交付前已执行）

本仓库交付目标是 Docker Compose + 真 Flask（`requirements.txt` 锁定
Flask==3.1.0）。本沙箱**没有 Docker 守护进程、也没有预装 Flask/pip**，
因此验证分两层：

1. **标准库垫片路径（仓库既定的无依赖方式）**：`tests/shim/flask.py`
   是仅用标准库实现的 Flask/Jinja 兼容子集（不打入镜像，见 `.dockerignore`），
   应用代码保持 `from flask import ...` 真实写法；本次还补齐了垫片对
   `(response, status)` 元组返回、`get_json(silent=...)`、`run(threaded=...)`
   以及模板相邻 `if`/`elif` 链的解析。
2. **真实 Flask 路径**：本次在沙箱内引导 pip 并 `pip install --user
   Flask==3.1.0`（实际解析到 Werkzeug 3.1.9 / Jinja2 3.1.6），用
   `FLASK_BACKEND=real` 让测试子进程改用真实 Flask 运行同一套
   `app.web`/`app.worker` 模块（与镜像内运行时栈一致；仅容器编排/卷/网络
   仍需真实 Docker 引擎）。

三个自测脚本（数据均生成在 `tests/localdata/`，已 gitignore）：

```bash
python3 tests/run_e2e.py                 # 10 组场景 57 项断言（垫片）
FLASK_BACKEND=real python3 tests/run_e2e.py   # 同一套 57 项在真实 Flask 3.1 下
python3 tests/test_claim_race.py         # 41 项：db 竞态 40 轮 + 进程内 HTTP 长轮询/立即领单
python3 tests/run_wakeup_check.py        # 33 项：空闲开销 A/B、唤醒延迟、页面派单、24 单交错
FLASK_BACKEND=real python3 tests/run_wakeup_check.py  # 真实 Flask 下同样 33 项
```

### 实测结果（本次运行）

全部脚本退出码 0：垫片 e2e **57/57**、真实 Flask e2e **57/57**；
竞态脚本 **41/41**；开销/交错脚本垫片 **33/33**、真实 Flask **33/33**。

**空闲领单开销（两个 worker 均挂在 60s 长轮询上，静置 8s，无派单）**：

| 指标 | 垫片栈 | 真实 Flask 3.1 |
| --- | --- | --- |
| 窗口内 `/api/tasks/claim` 新请求数 | **0** | **0** |
| 窗口内队列 `claim_task` SELECT 次数 | **0** | **0** |
| 心跳 POST 增量（两进程 × 1s） | 16 | 16 |
| web 进程 CPU 时间（/proc 统计） | 30 ms（0.37% 单核） | 40 ms（0.50% 单核） |
| 窗口中 `/metrics` 抓取 | 200，`archiver_claim_waiting_workers 2`、两 worker `up=1` | 同左 |

对照**改造前每秒轮询**（同一 web 上以 1s 间隔发立即领单、2 进程 × 6 轮）：
6.0s 内产生 **12 次领单 HTTP 请求、12 次队列 SELECT**（外加 12 次领单顺带心跳；
后台心跳另计），全部立即 404。即空闲期队列查询从约 **2 次/秒**（2 进程 ×
1 次/秒）降到 **0 次/秒**（每次长轮询请求仅在进入时查一次，之后完全事件驱动），
领单 HTTP 请求从 2 次/秒降到每进程 **1 个挂起请求**、上限到期才重挂
（Compose 上限 20s，即稳态约 0.1 次/秒/进程的重挂请求）。

**派单唤醒延迟（派单响应返回后，高频轮询观察到 COMPRESSING 的耗时）**：

| 轮次 | 方式 | 派单类型 | 垫片 | 真实 Flask |
| --- | --- | --- | --- | --- |
| C1 | API | 任意 | 2.2–2.6 ms | 3.2 ms |
| C2 | API | 指定 archiver-1 | 1.8–2.1 ms | 3.0 ms |
| C3 | 值班页表单 `POST /tasks` | 任意 | 3.6–4.6 ms | 4.9 ms |
| C4 | 值班页表单 | 指定 archiver-2 | 2.7–4.2 ms | 3.3 ms |
| C5 | API | 指定 archiver-2 | 1.2–1.9 ms | 2.5 ms |

均远低于等待上限，无需等到超时；亲和性全部正确（指定单只进指定进程）。

**交错与不重领**：

- `test_claim_race.py`：40 轮中两个等候线程在启动后 0~3ms 随机时刻与主线程
  `create_task` 交错，每轮恰好一个等候者领到本轮新任务，指定亲和/任意归属
  全部正确，无丢唤醒、无重领；进程内 HTTP 长轮询 10 轮客户端等待 6–19ms。
- `run_wakeup_check.py` D 组：24 单（12 任意 + 6 指定 archiver-1 +
  6 指定 archiver-2）在约 0.1s 内突发派完，**0.3s 内全部 DONE**；
  指定单归属全对，任意单由两进程瓜分（垫片 12/12，真实 Flask 11/13），
  累计归档恰好 +24，结束时 pending=0/inflight=0，两 worker 重新挂起。
- `run_e2e.py` 第 10 组额外覆盖：`/api/claim-stats` 与 snapshot 的
  `waiting` 标志、立即领单空队列 <2s 返回 404、值班页表单派任意单/指定单、
  6 单混合交错亲和、metrics 新指标；原 9 组（压缩下载、幂等计数、SIGKILL
  中断回收、另一进程不受影响、worker/web 重启持久化、metrics 同源、页面）
  在两套栈下均保持通过。

`tests/localdata/wakeup/measurement.json` 由 `run_wakeup_check.py` 写出
完整 JSON 报告（该目录 gitignore）。

此外还按 `docker-compose.yml` 的同款环境变量（`PORT=8000`、
`HEARTBEAT_TIMEOUT=10`、`CLAIM_WAIT_TIMEOUT=20`、`HEARTBEAT_INTERVAL=2`）
用真实 Flask 在本机 8000 端口做了一次类 Compose 演示冒烟：两个 worker
均进入长轮询等候，真实 Jinja 渲染的值班页含“空闲 · 长轮询等候派单”徽标；
从值班页表单派任意单（archiver-2 原子认领并发布）与派指定单
（`worker_id=archiver-2`，只由 archiver-2 领取发布）均成功，
`/metrics` 输出 `archiver_claim_waiting_workers 2`、两 worker `up=1`，
web 日志无 5xx/Traceback。

## 目录

```
app/
  config.py     环境变量配置与状态枚举（含 CLAIM_WAIT_TIMEOUT）
  db.py         SQLite 持久层、僵尸回收、同一时点快照、长轮询条件唤醒与领单计数
  samples.py    样例轮转日志幂等生成与路径白名单
  worker.py     无状态归档进程（心跳/长轮询认领/分块 gzip/原子发布）
  web.py        Flask 路由：页面、JSON API（含 wait 长轮询与 /api/claim-stats）、
                下载、/metrics、/health；threaded 运行
  templates/index.html  值班页（派单表单、等候徽标、任务表）
tests/
  shim/flask.py          本机无 Flask 时的兼容垫片（不进镜像；已支持元组响应/
                         silent JSON/threaded run/相邻 if 与 elif 链）
  run_e2e.py             10 组 57 项端到端实测（FLASK_BACKEND=real 可切真 Flask）
  run_wakeup_check.py    空闲开销 A/B、唤醒延迟、页面派单、24 单交错（33 项 + JSON 报告）
  test_claim_race.py     db 竞态 40 轮 + 进程内 HTTP 立即/长轮询（41 项）
Dockerfile  docker-compose.yml  requirements.txt
```

## 已知边界 / 未完成项

- **本沙箱无 Docker 运行时（无 `docker` CLI/守护进程/`/var/run/docker.sock`，
  亦无 root 安装），因此未执行 `docker compose up`**；`docker-compose.yml`
  已用 js-yaml 解析校验通过（三个服务与 `CLAIM_WAIT_TIMEOUT: "20"` 均正确），
  Dockerfile/编排沿用原已评审语法。替代验证：在沙箱内用 pip 安装与镜像同版本
  的 Flask==3.1.0，以完全相同的 `python -m app.web` / `python -m app.worker`
  命令跑通 57+33 项实测。**待在有 Docker 的环境执行一次**
  `docker compose up --build`，并按上文“值班页派单演示”人工走一遍
  任意单/指定单（预期与本地实测一致：派单后毫秒级唤醒、页面对应徽标与状态）。
- 中断任务（INTERRUPTED）按需求只做标记，不自动重跑；需要时可对同一
  样例日志重新下发任务（会生成新任务并正常计数）。
- 垫片 `tests/shim/flask.py` 仅实现本项目用到的 Flask/Jinja 子集
  （其 `for...else` 为 Python 原生语义，与 Jinja“空序列才执行 else”在
  非空循环下有差异；真实 Jinja/Flask 路径已用 `FLASK_BACKEND=real` 实测，
  不受垫片语义影响），不是通用替代品；生产路径使用 `requirements.txt`
  中的 Flask 3.x。
- 领单唤醒的条件变量与计数是 web 单进程内机制；当前 Compose 中 web 为单副本
  （Flask  threaded 开发服务器/演示定位）。若将来 web 多副本或换
  gunicorn 多 worker，跨进程唤醒需改为 Redis/Postgres LISTEN 或让 worker
  回退短轮询；届时 `CLAIM_WAIT_TIMEOUT` 与立即领单接口仍可直接使用。
- 内置开发服务器（Flask `app.run(threaded=True)` / Werkzeug）适合演示与
  值班内网场景；高并发生产部署应换 gunicorn/uwsgi（镜像可直接改 command，
  多线程 worker 下长轮询同样适用）。
