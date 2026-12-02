# 球幕放映前 · 机位调光发单服务（FastAPI + SQLite + Docker Compose）

球幕放映前，各机位技师就地领单调光。本服务用 FastAPI 提供发单接口，SQLite 记录
**投影机档位范围、接缝约束、工单、接缝更正与后台作业**，核心是一个差分约束
（Difference Constraints）整数解引擎：领单时只在「发单瞬间仍能让全场存在共同解」
的档位中取离技师当前档位最近的一个；已发档位永久固定，重领返回原单；完工不分先后；
接缝更正先过「已发档位相容闸门」，不相容即退回且原接缝/工单照用，相容则入队后台
重算应用，领单与完工全程不等待更正算完。

**后台更正并发（本次交付的核心改造）**：后台用固定 **2 个 worker 名额**的线程池
重算，不同接缝的更正真正并行、先算完先落库；认领调度对同一接缝做队首限制——
**同一接缝严格按入队顺序给出生效或退回结果，一条接缝积压的后续更正停在队列里、
绝不占住另一条接缝的名额**。每单落库时在写事务内按**当时生效的全部公差（含其他
接缝已先落库的更正）与已发工单**复核：两单分开可行、合起来无解时，后落库的一单
退回（`APPLY_TIME_JOINT_INFEASIBLE`，附负环解释），先落库结果保留；作业失败置
`error/failed` 并立即释放名额；全场重置令世代号 +1，仍在算的旧作业凭世代围栏
丢弃全部写入，**即使 SQLite 自增 id 被新场重用也碰不到新场的接缝与作业**。

- 交互文档：服务启动后打开 <http://127.0.0.1:8000/docs>（Swagger UI）
- 一键演示脚本：`scripts/curl_demo.sh`（纯 curl 的「领单后更正被退回」剧情）、
  `scripts/demo_reject_correction.py`（带断言的完整剧情）、
  `scripts/parallel_corrections_check.py`（**2 槽并行 / 同接缝 FIFO / 两单互斥 /
  重置围栏 / 失败释槽的 63 项真实 HTTP 断言**）
- 自测入口：`bash scripts/selftest.sh`（单测 → pytest → 真实 uvicorn 跑全部脚本）
- 实测原始日志：[`docs/self-test-log.txt`](docs/self-test-log.txt)（基线）、
  [`docs/selftest-log-2026-12-02.txt`](docs/selftest-log-2026-12-02.txt)（本次全量）、
  [`docs/parallel-corrections-log.txt`](docs/parallel-corrections-log.txt)（并行专项 63/63）、
  [`docs/compose-demo-curl.txt`](docs/compose-demo-curl.txt) 与
  [`docs/compose-demo-curl-2026-12-02.txt`](docs/compose-demo-curl-2026-12-02.txt)（curl 转录）

---

## 1. 需求与实现对照

| 需求 | 实现 | 验证 |
|---|---|---|
| 录入至多 32 台投影机各自可调的整数档位范围 | `POST /api/projectors`、`POST /api/projectors/bulk`；Pydantic `max_length=32` + 服务端总数闸门（`PROJECTOR_LIMIT`） | pytest `test_projector_limit_and_validation`；E2E `[1]` |
| 每条接缝按顺序填两台机号与允许档位差闭区间，差值=第二台−第一台 | `POST /api/seams[/bulk]`，字段 `a,b,dmin,dmax`；`ordinal` 按录入顺序；约束编码为 `dmin ≤ x_b−x_a ≤ dmax` | 单元测试 + 演示日志接缝顺序断言 |
| 领单报机号+当前档，只考虑当时全场有共同解的档，取最近 | `app/solver.py`：Bellman-Ford 求可行区间 `[L,U]`，`clamp(current,L,U)` 即唯一最近档，落单前再做一次负环复核 | `tests/test_solver.py` 10 例（含手工核算值） |
| 无解就提示、暂不发单 | 求解失败返回 `409 NO_COMMON_SOLUTION`，事务回滚、不写工单 | E2E `[2]`：无解环形接缝领单 409 且 `orders.count=0` |
| 已发档位固定，重领给原单 | `orders.machine_no UNIQUE`；领单关键区先查原单，命中即返回同一工单与原档位（`already_issued=true`） | 演示第 3 步；24 线程同机竞速 |
| 报完工可不分先后 | `POST /api/orders/{id}/complete` 与 `POST /api/orders/complete {machine_no}`；无顺序约束、幂等 | 演示先报 3 号再报 1/2 号；并发 32 完工 |
| 领单/完工无须等接缝更正算完 | 更正「闸门判定」同步（快），「应用+重算」由后台 worker 池执行；领单/完工只读写已提交数据，不接触作业队列 | E2E `[4]`：服务端设 1s 重算延时，更正提交后立即领单往返 **14ms**；并行专项多次实测重算窗口内领单 **6–15ms**、报工照常 |
| 提交更正时按当时已发档位已无法满足全部接缝 → 当场退回，原接缝和工单照用 | `POST /api/seams/{id}/corrections` 在 `BEGIN IMMEDIATE` 事务内用最新已发档位做完整可行性判定（这是**提交瞬间**的同步闸门，与落库时联合复核是两道独立关卡）；不可行落 `rejected` 更正单并返回 `409 CORRECTION_REJECTED`（附负环解释），不改接缝/工单 | `/docs` 主演示：更正 `[15,19]` → 409，负环权 **−1**；接缝仍 `[-20,20] v1`，工单仍 44 档；curl 转录 `docs/compose-demo-curl-2026-12-02.txt` 复测一致 |
| 后台最多同时重算两单 | `app/worker.py` `CorrectionWorkerPool(concurrency=DOME_WORKER_CONCURRENCY，默认 2)`：恰好 2 个常驻守护线程，每个循环「认领一单→执行到终态」；`GET /api/worker/status` 可观测名额/活跃作业/计数 | `tests/test_worker_pool.py::test_pool_never_exceeds_two_concurrent_jobs` 插桩测得并发峰值恰为 **2**；HTTP 实测轮询 111–112 次 `running` 峰值 **2**、从不为 3 |
| 一条接缝的积压不能占住另一条接缝的名额 | 认领 SQL（`storage.claim_next_job`）带 `NOT EXISTS` 同接缝 `id 更小且 pending/running` 作业的队首闸门：同接缝后续单不被认领、不占线程，查询直接越过它们选其他接缝队首 | pytest `test_claim_schedule_cross_seam_parallel_and_per_seam_fifo`：A1 认领后第二个名额选 B 而非 A2；HTTP 阶段 1 实测 B/C 均在慢 A1（1.5s）算完前落库，B 在 A2 首次运行前已完成 |
| 同一接缝按入队顺序给生效/退回结果 | 队首闸门保证前一单到达终态（applied/rejected/error）后下一单才被认领；应用事务与状态翻转原子提交 | HTTP 阶段 1：A1→A2→A3 终态时刻严格递增，接缝版本 1→4、终值恰为最后一单 `[20,40]`；pytest 同场景全链路 |
| 不同接缝先算完先落库，落库时按当时生效公差+已发工单复核 | 每单应用阶段开 `BEGIN IMMEDIATE` 短写事务，重新加载**最新** seams（含其他接缝已提交更正）与全部 orders 固定档，替换本单目标接缝后跑完整负环检测；SQLite 写锁把落库串行化 | 互斥两轮 HTTP 实测：先落库单 applied、后落库单 `rejected` 且 `result.reason_code=APPLY_TIME_JOINT_INFEASIBLE`，负环权 **−10**，冲突环同时引用两条被更正接缝 |
| 两单分开可行、合起来无解 → 后落库退回、保留先落库 | 同上联合复核即实现；场景数值经求解器独立核算（A `x2−x1=20`、B `x3−x2=0`、闭合边 `x1−x3∈[-10,10]`、已发 `x1=50`；单独解 (50,70,60)/(50,60,60)，合起来环权 −10） | `parallel_corrections_check.py` 阶段 2（A 快 0.3s/B 慢 1.3s）与阶段 3（反向）各 14 项断言全过；pytest `test_joint_infeasible_later_persist_is_rejected` |
| 失败的作业释放名额 | 执行器全路径兜底：重算异常→`_mark_job_terminal_error` 置 job `error`/correction `failed`；worker 循环不被杀死，线程立即认领下一单；启动时 `recover_interrupted_jobs` 收尾残留 running | pytest `test_failed_job_releases_slot_and_queues_advance`（真实线程池+故障钩子）；HTTP 阶段 5 注入故障后同接缝 F2 与另一接缝 F3 均 applied，`worker/status` 无活跃作业 |
| 全场重置后旧作业不能动新场（即使编号重用） | `meta.field_epoch` 世代号，`reset_all` 在同一事务内清表并 +1、重置 sqlite_sequence；作业入队盖 `epoch`；执行器入口与应用事务内双重比对世代与 `jobs.epoch`，不匹配即 `fenced` 且**不写任何行**；失败收尾同样围栏 | HTTP 阶段 4：旧单 1.6s 延时中重置，新场 id 1/order WO-0001/cid1/job1 全部重用；旧作业醒来日志 `fenced ... job_epoch=5 current_epoch=6 job_row_epoch=6; no rows touched`；新接缝保持 `[1,2] v2`、新 job 结果未被覆盖；pytest `test_reset_epoch_fences_stale_job_even_when_ids_reuse` |
| Docker Compose 启动，在 /docs 演示后台更正 | `Dockerfile` + `docker-compose.yml`（命名卷、健康检查、种子场景、重置开关、`DOME_WORKER_CONCURRENCY=2`、可调延时/故障钩子插值）；`/docs` 新增 `GET /api/worker/status` 与更正体 `recompute_delay_seconds` 钩子 | YAML/OpenAPI 核对通过；沙箱无 docker 运行时，以**与容器相同的启动命令和环境**实测全部脚本（见 7.4 与第 8 节） |
| 自测环形接缝与并发领单，写明实现/实测/余项 | `tests/test_solver.py`、`tests/test_api_flow.py`、`tests/test_worker_pool.py`、`scripts/concurrency_check.py`、`scripts/e2e_checks.py`、`scripts/parallel_corrections_check.py` | 见第 7 节实测结果与 `docs/` 日志 |

---

## 2. 目录结构

```
/workspace
├── app/
│   ├── main.py          # FastAPI 路由、异常处理、lifespan 启停 worker 池
│   ├── schemas.py       # Pydantic v2 入参模型与校验（含单作业延时/故障钩子字段）
│   ├── config.py        # 环境变量配置（DB 路径/重置开关/种子/延时/2 名额/故障钩子）
│   ├── solver.py        # 差分约束 CSP：建图、Bellman-Ford 负环（含稳健环提取）、可行区间、最近档、整解
│   ├── storage.py       # SQLite schema+迁移、事务业务（领单/完工/更正闸门/队首认领/世代围栏执行/重置）
│   ├── worker.py        # CorrectionWorkerPool：2 常驻线程槽、认领循环、活跃作业统计
│   ├── demo.py          # 内置「环形接缝 + 领单后更正被退回」场景常量
│   └── errors.py       # DomainError / CorrectionRejected
├── scripts/
│   ├── curl_demo.sh              # 纯 curl 的 /docs 等价演示（compose 起后直接跑）
│   ├── demo_reject_correction.py # 带断言的完整剧情演示（标准库 + app.solver）
│   ├── e2e_checks.py             # 30 项 API 规则/校验/异步时序断言
│   ├── concurrency_check.py       # 同机屏障竞速 + 32 机 128 并发领单 + 并发完工
│   ├── parallel_corrections_check.py # 63 项：2 槽并行/队头不阻塞/同接缝 FIFO/互斥落库/重置围栏/失败释槽
│   ├── dome_client.py            # 脚本共用的 stdlib HTTP 客户端
│   └── selftest.sh               # 一键：单测 → pytest → 起 uvicorn → 四个 HTTP 脚本
├── tests/
│   ├── test_solver.py     # 求解内核 10 个 unittest（含演示数值的手工核算）
│   ├── test_api_flow.py   # FastAPI TestClient 5 个流程测试（pytest）
│   └── test_worker_pool.py# worker 池 6 个测试：认领调度/2 名额峰值/失败释槽/互斥/围栏/启动恢复
├── docs/
│   ├── self-test-log.txt                    # 基线全量自测原始输出
│   ├── selftest-log-2026-12-02.txt         # 本次全量自测原始输出（含并行 63/63）
│   ├── parallel-corrections-log.txt        # 并行/互斥/围栏/失败专项实测转录（63 断言）
│   ├── compose-demo-curl.txt                # 基线 compose 等价 curl 演示转录
│   └── compose-demo-curl-2026-12-02.txt    # 本次新代码 + 种子场景 curl 复测转录
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .dockerignore
└── .gitignore
```

---

## 3. 核心算法：差分约束与「最近可行档」

### 3.1 约束图

设机号 \(i\) 的档位变量为 \(x_i\)（整数）。每条接缝 \((a,b,\ell,u)\) 的差值定义为
**第二台减第一台**：

\[
\ell \le x_b-x_a \le u
\]

统一写成差分约束 \(x_v-x_u \le w\)，对应一条有向边 \(u\to v\)（权 \(w\)）：

- \(x_b-x_a\le u\) ⇒ 边 `a → b`，权 `u`
- \(x_b-x_a\ge\ell\) ⇔ \(x_a-x_b\le-\ell\) ⇒ 边 `b → a`，权 `−ℓ`
- 档位范围 \(L_i\le x_i\le U_i\)：引入基准点 \(Z\)（取值 0），边 `Z → i` 权 `U_i`
  （\(x_i\le U_i\)），边 `i → Z` 权 `−L_i`（\(x_i\ge L_i\)）
- 已发固定 \(x_i=f\)：用 `[f,f]` 替换其范围，即 `Z → i` 权 `f`、`i → Z` 权 `−f`

差分约束矩阵是全幺模矩阵，整数右端项下只要可行就存在整数解；系统有解
**当且仅当图中没有负权环**。实现用 Bellman-Ford（节点数 ≤ 32+1）做负环检测，
并在检测到负环时沿前驱链提取环上的约束边，生成中文冲突解释。

### 3.2 为什么最近档是「区间夹取」

对某台待发单机号 \(m\)，在其余约束固定（已发工单档位全部作为常量）下：

- 从 \(Z\) 跑最短路得 \(d(Z,m)\)，它是所有路径推出的最紧上界 \(U\)；
- 在**反图**上从 \(Z\) 跑最短路，得到原图 \(d(m,Z)\)，则最紧下界 \(L=-d(m,Z)\)。

差分约束的投影是整数闭区间，故该机所有「能让全场有共同解」的档位恰为
\([L,U]\)。离技师当前档 \(c\) 最近的档唯一确定为：

\[
g=\max(L,\ \min(c,\ U))
\]

（\(c\in[L,U]\) 时 \(g=c\)，距离 0；不存在等距两解的歧义。）选定后再把 \(x_m=g\)
加入图做一次完整负环复核，保证落单瞬间全场仍可满足。若区间为空/检测到负环，
返回 `NO_COMMON_SOLUTION` 且不写工单。

### 3.3 演示场景的精确数值（自测与 /docs 剧情共用）

三台机、三条首尾相接的环形接缝：

| 对象 | 约束 |
|---|---|
| 机号 1 | \(x_1\in[0,100]\)，技师当前报 **50** |
| 机号 2 | \(x_2\in[0,100]\) |
| 机号 3 | \(x_3\in[0,24]\)（窄上限，冲突关键） |
| 接缝 1 | `1→2`：\(x_2-x_1\in[-10,10]\) |
| 接缝 2 | `2→3`：\(x_3-x_2\in[-10,10]\) |
| 接缝 3（环闭合边） | `3→1`：\(x_1-x_3\in[-20,20]\) |

初始系统下 \(x_1\) 的可行区间被收紧为 \([0,44]\)：
\(x_3\le24\) 且 \(x_1-x_3\le20\) ⇒ \(x_1\le44\)。当前档 50 被夹到 **44**，
固定后存在边界配套解 \((x_1,x_2,x_3)=(44,34,24)\)（三个环向差值 −10、−10、20）。

把接缝 3 更正为 \([15,19]\)（即 \(15\le x_1-x_3\le19\)）后：
\(x_1-x_3\le19\) 与 \(x_3\le24\) 推出 \(x_1\le43\)，与已发固定 \(x_1=44\)
冲突——对应负环 `Z→机号3(24) + 机号3→机号1(19) + 机号1→Z(−44) = −1`，
更正被退回。注意该更正**在没有这张工单时本身有解**（单元测试
`test_correction_is_globally_feasible_without_the_order` 专门锁定这一语义），
因此退回确实是「按当时已发档位」判定的。

作为对照，更正为相容的 \([15,20]\) 时环权 \(24+20-44=0\)，受理并异步应用；
此后机号 2、机号 3 的最近可行档分别被唯一确定为 **34、24**。

---

## 4. 并发与异步设计

**SQLite 并发领单（`scripts/concurrency_check.py` 实测）**

- 数据库开启 `WAL`、`synchronous=NORMAL`、`busy_timeout=30s`；每个请求独立连接。
- 领单/完工/更正闸门的关键区一律 `BEGIN IMMEDIATE` 先取写锁，
  「读最新状态 → 求解 → 写工单/更正」在同一事务内完成。SQLite 写锁把并发关键区
  串行化，后到者必然看到先提交的已发档位，不会出现两个请求基于同一快照各自发单、
  最终固定档互相矛盾的问题。
- `orders.machine_no` 上有 `UNIQUE` 约束兜底；并发下同机号首个请求建单，
  其余请求命中「原单查询」或捕获 `IntegrityError` 后回读原单，全部返回同一
  `order_no` 与同一档位（「重领给原单」）。
- 所有同步路由用普通 `def` 定义，由 FastAPI/Starlette 线程池执行，
  不阻塞事件循环；SQLite 调用均为毫秒级。

**接缝更正流水线与 2 槽并发池（不阻塞领单/完工）**

1. `POST /api/seams/{id}/corrections` 在写事务内做**同步相容闸门**（这就是
   「提交更正时……就退回」的判定点，使用提交瞬间最新的已发档位）：
   - 不相容 → 写一条 `status=rejected` 的更正记录（含 `before/after/conflict`），
     返回 `409 CORRECTION_REJECTED`；活动接缝与工单表完全不动，且**不创建作业**。
   - 相容 → 写 `status=accepted` 更正 + `status=pending` 作业（作业盖当前
     `field_epoch`），立即 `202` 返回。请求体可选 `recompute_delay_seconds`
     （单作业延时，覆盖全局 `DOME_RECOMPUTE_DELAY_SECONDS`）与 `inject_fault`
     （仅 `DOME_FAULT_HOOK=true` 时生效的失败注入钩子）。
2. `CorrectionWorkerPool` 启动恰好 `DOME_WORKER_CONCURRENCY`（默认 **2**）个
   常驻守护线程；每个线程循环调用 `storage.claim_next_job()`。认领在一个
   `BEGIN IMMEDIATE` 短事务内完成「选作业 → 置 `running` → 更正置 `applying`」，
   SQLite 写锁把两个线程的认领串行化。认领 SQL 的调度规则是本需求的核心：

   ```sql
   SELECT j.* FROM jobs j JOIN corrections c ON c.id = j.ref_id
    WHERE j.status='pending'
      AND NOT EXISTS (
            SELECT 1 FROM jobs j2 JOIN corrections c2 ON c2.id = j2.ref_id
             WHERE c2.target_seam_id = c.target_seam_id
               AND j2.id < j.id
               AND j2.status IN ('pending','running'))
    ORDER BY j.id LIMIT 1;
   ```

   即：**只认领「同一接缝 id 最小的未终结作业」**。于是两个槽位最多同时跑两单；
   同一接缝的 C2/C3 必须等 C1 到达终态才会被认领（严格入队顺序、结果按序给出）；
   而 C1 积压的后续单全部停在 `pending`、不占线程，认领查询会越过它们去选
   其他接缝的队首——一条接缝的慢重算/积压不会队头阻塞另一条接缝。
3. 被认领的作业进入 `execute_correction_job`：先在**不持写锁**的读阶段加载
   数据、跑 Bellman-Ford 重算与参考整解（延时/故障钩子在此）；随后开短写事务
   做**落库复核**——重新加载最新 seams（可能已包含其他接缝刚提交的更正）与
   最新 orders 固定档，把本单目标接缝替换为更正值后做完整负环检测：
   - 通过 → `UPDATE seams`（`version+1`、记录 `correction_id`）+ 参考整解快照，
     作业 `done(result.applied=true)`、更正 `applied`；
   - 复核出负环（典型：两单分开可行、合起来无解，先落库的另一接缝改变了
     生效公差）→ 更正置 `rejected`（`conflict_json` 带环解释，作业 result 带
     `reason_code=APPLY_TIME_JOINT_INFEASIBLE`），本单接缝不动、作业仍 `done`；
     写锁串行化保证后落库事务一定看得到先落库提交；
   - 重算/落库抛技术异常 → 作业 `error`、更正 `failed`（`_mark_job_terminal_error`
     兜底），worker 线程回到认领循环，名额立即释放；
   - 任一阶段发现 `meta.field_epoch` 与作业盖戳不一致（全场重置）或
     `jobs.epoch` 行已被重用 id 的新作业占据 → 记 `fenced` 并**提交空事务、
     不写任何业务行**。
4. 进程启动时 `recover_interrupted_jobs()` 把上次进程残留的 `running` 作业
   收尾为 `error/failed`，避免崩溃残留永久挡住同接缝队列；`pending` 作业保留。
5. 领单与完工路由只读取已提交的 `seams/orders`，从不等待作业；池状态经
   `GET /api/worker/status`（名额、存活线程、当前活跃 job、累计计数）观测，
   作业与更正状态经 `GET /api/jobs`、`GET /api/corrections/{id}` 轮询。

---

## 5. HTTP API 一览（全部在 `/docs` 可交互）

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 服务信息与文档链接 |
| GET | `/api/health` | 健康检查（DB 探测 + `field_epoch` + `worker_concurrency` + `fault_hook_enabled`） |
| GET | `/api/state` | 全场快照：`field_epoch` + projectors/seams/orders/corrections/jobs |
| GET | `/api/worker/status` | 后台池：名额数、存活 worker、`active_jobs`、空闲名额、累计 claimed/applied/apply_rejected/error/fenced 计数 |
| POST | `/api/admin/reset` | 清空全场并把 `field_epoch` +1（需 `DOME_ENABLE_RESET=true` 且 `{"confirm":true}`，响应带回新世代） |
| POST | `/api/projectors` | 录入单台 `{machine_no,lo,hi}` |
| POST | `/api/projectors/bulk` | 批量录入（≤32） |
| GET | `/api/projectors` | 投影机列表 |
| POST | `/api/seams` / `/api/seams/bulk` | 录入接缝（单条/批量，按顺序 ordinal） |
| GET | `/api/seams` / `/api/seams/{id}` | 当前生效接缝 |
| POST | `/api/orders/dispatch` | **领单** `{machine_no,current_level}` → 201 新单 / 200 原单 |
| POST | `/api/orders/{id}/complete` | 按工单完工（幂等、不分先后） |
| POST | `/api/orders/complete` | 按机号完工 `{machine_no}` |
| GET | `/api/orders` / `/api/orders/{id}` / `/api/orders/by-machine/{machine_no}` | 工单查询 |
| POST | `/api/seams/{id}/corrections` | **提交更正**：同步闸门 409 退回 / 202 入队；可选 `recompute_delay_seconds`（0–60 单作业延时）、`inject_fault`（故障钩子） |
| GET | `/api/corrections` / `/api/corrections/{id}` | 更正单与状态（rejected/accepted/applying/applied/failed；落库互斥退回的 `conflict` 含负环） |
| GET | `/api/jobs` | 后台作业记录（含 `epoch`、`result.reason_code`） |
| GET | `/api/worker/status` | 后台 2 槽池实时状态（见上） |

错误响应统一为：

```json
{"ok": false, "error": {"code": "CORRECTION_REJECTED", "message": "...", "details": { ... }}}
```

主要错误码：`NO_COMMON_SOLUTION`（领单无解）、`CORRECTION_REJECTED`（提交闸门退回）、
`PROJECTOR_LIMIT`、`PROJECTOR_DUPLICATE`、`INVALID_RANGE`、`INVALID_INTERVAL`、
`INVALID_DELAY`（单作业延时越界）、`INVALID_SEAM`、`UNKNOWN_MACHINE`、`SEAM_NOT_FOUND`、
`ORDER_NOT_FOUND`、`CORRECTION_NOT_FOUND`、`PROJECTOR_NOT_FOUND`、`RESET_DISABLED`、
`CONFIRM_REQUIRED`。参数校验失败由 FastAPI 返回 422。注意：**落库时联合复核导致的
退回不返回 4xx**——更正已被受理（202），最终状态为 `rejected`（job 仍 `done`，
result 带 `reason_code=APPLY_TIME_JOINT_INFEASIBLE`），与提交瞬间的 409 同步闸门
是两道独立关卡。

### SQLite 表

`projectors(machine_no PK, lo, hi, created_at)`；
`seams(id PK, ordinal UNIQUE, a, b, dmin, dmax, version, status, correction_id, 时间戳)`；
`orders(id PK, order_no UNIQUE, machine_no UNIQUE, current_level, dispatch_gear,
distance, feasible_lo, feasible_hi, status, 时间戳)`；
`corrections(id PK, correction_no UNIQUE, target_seam_id, new_*, status,
before_json, after_json, reject_reason, conflict_json, snapshot_json, 时间戳)`；
`jobs(id PK, job_type, ref_id, status[pending|running|done|error], payload/result/error,
epoch（全场世代盖戳）, created_at/started_at/finished_at)`，并建有 `(status,id)`、
`ref_id` 与 `corrections(target_seam_id,id)` 索引支撑队首认领；
`meta(key PK, value)`（工单号/更正单号序列，以及 `field_epoch` 全场世代号，
每次重置 +1）。旧库启动时自动 `ALTER TABLE jobs ADD COLUMN epoch INTEGER NOT NULL
DEFAULT 1` 平滑迁移。

---

## 6. Docker Compose 启动与 /docs 演示

### 6.1 启动（要求宿主有 Docker / Docker Compose）

```bash
cd /workspace
docker compose up -d --build
docker compose ps
curl http://127.0.0.1:8000/api/health
# 浏览器打开 http://127.0.0.1:8000/docs
```

`docker-compose.yml` 要点：

- 镜像由本地 `Dockerfile`（`python:3.12-slim`）构建，暴露 `8000`；
- SQLite 落在命名卷 `dome-data` 的 `/data/dome.db`，重建容器不丢数据；
- 内置健康检查（`/api/health`）与 `restart: unless-stopped`；
- 环境变量（均可用宿主环境变量经 `${VAR:-默认}` 覆盖）：
  `DOME_ENABLE_RESET=true`（开放重置，便于反复演示）、
  `DOME_SEED_DEMO=true`（**首次启动自动载入第 3.3 节环形演示场景**）、
  `DOME_RECOMPUTE_DELAY_SECONDS=0`（全局重算延时；设为 1 可观察不阻塞时序，
  单条更正也可用请求体 `recompute_delay_seconds` 覆盖）、
  `DOME_WORKER_CONCURRENCY=2`（后台重算名额，本次需求固定两单）、
  `DOME_FAULT_HOOK=false`（故障注入钩子；跑并行脚本阶段 5 时用
  `DOME_FAULT_HOOK=true docker compose up -d --build` 开启）。

> 若要录入自己的场景：先在 `/docs` 调 `POST /api/admin/reset`，请求体
> `{"confirm": true}` 清空种子，再依次调 `POST /api/projectors/bulk`、
> `POST /api/seams/bulk`。也可直接运行 `python3 scripts/curl_demo.sh`
> （脚本会自动重置并完成全剧情）。

容器内复跑并行专项（容器内访问自身 8000）：

```bash
docker compose exec dome-dispatch python scripts/parallel_corrections_check.py \
  --base-url http://127.0.0.1:8000 --concurrency 2
# 若启动时带了 DOME_FAULT_HOOK=true，阶段 5「失败释放名额」也会在容器内实测；
# 默认配置下该阶段自动跳过（同名保证已由 pytest 在进程内覆盖）。
```

### 6.2 在 /docs 上的「领单后更正被退回」点击路径（种子数据已就绪）

1. `GET /api/seams` —— 可见 3 条接缝，其中 `id=3` 为 `a=3,b=1,dmin=-20,dmax=20`
   的环形闭合边；`GET /api/state` 可见机号 3 范围 `[0,24]`。
2. `POST /api/orders/dispatch`，请求体：
   ```json
   {"machine_no": 1, "current_level": 50}
   ```
   预期 `201`：`order.dispatch_gear = 44`，`feasible_lo=0, feasible_hi=44`，
   `order_no=WO-0001`。
3. （可选）再次调同一接口，`current_level` 任意 —— 预期 `200` 且
   `already_issued=true`、仍是 `WO-0001 / 44`。
4. `POST /api/seams/3/corrections`，请求体：
   ```json
   {"dmin": 15, "dmax": 19, "reason": "演示收紧环形闭合接缝"}
   ```
   预期 **`409`**，`error.code = "CORRECTION_REJECTED"`，
   `details.conflict.cycle_total_weight = -1`，并给出三条环边的中文约束解释
   （`x1−x3≤19`、`机号3≤24`、`已发固定：机号1=44`）。这就是「更正被退回」。
5. 再调 `GET /api/seams` 与 `GET /api/orders`：接缝 #3 仍为 `[-20,20] version=1`；
   `WO-0001` 仍为机号 1 固定档 44 —— 原接缝和工单照用。
6. 对照（可选）：把更正体改成 `{"dmin":15,"dmax":20}` 再提交 → `202`；
   轮询 `GET /api/corrections/1` 约 0.1–1s 后 `status=applied`，接缝 #3 变为
   `[15,20] version=2`；随后领单机号 2（当前 100）→ 固定 **34**，
   机号 3（当前 0）→ 固定 **24**。

纯 curl 等价命令与完整转录见 `scripts/curl_demo.sh` 与
[`docs/compose-demo-curl.txt`](docs/compose-demo-curl.txt)；本次交付在新并发代码上
以 compose 等价环境（种子、相同环境变量与启动命令）复测的转录见
[`docs/compose-demo-curl-2026-12-02.txt`](docs/compose-demo-curl-2026-12-02.txt)
（退出码 0：健康 200 → 种子快照 `[(1,0,100),(2,0,100),(3,0,24)]` →
领单 `HTTP 201 gear=44` → 重领 `HTTP 200` → 更正 `HTTP 409` →
接缝仍 `[-20,20] v1` → `WO-0001 machine=1 gear=44` →
`CR-0001 status=rejected cycle_total_weight=-1`）。

### 6.3 在 /docs 上演示「两槽并行、同接缝排队、两单互斥、重置围栏」

最省事的方式是启动服务后运行带断言的实测脚本（它会自动重置并搭建下面的场景，
全程打印时序）：

```bash
docker compose up -d --build
python3 scripts/parallel_corrections_check.py --base-url http://127.0.0.1:8000
# 想让脚本的「失败释放名额」HTTP 阶段也执行：
DOME_FAULT_HOOK=true docker compose up -d --build   # 或在 compose 环境中设置该变量
python3 scripts/parallel_corrections_check.py
```

完整 63 项断言与真实时序转录见
[`docs/parallel-corrections-log.txt`](docs/parallel-corrections-log.txt)。
在 Swagger UI 上手动复现的关键请求如下（所有延时字段都是**演示钩子**，
生产留空即走毫秒级真实重算）：

**A. 跨接缝并行 + 同接缝 FIFO + 积压不占名额。** 先 `POST /api/admin/reset`
（`{"confirm":true}`），录入 6 台机 `[0,1000]` 与 3 条互不共享机台的接缝
`1→2 [-100,100]`、`3→4 [-100,100]`、`5→6 [-100,100]`（用
`/api/projectors/bulk`、`/api/seams/bulk`）。然后对**接缝 1** 连续提交三单：

```json
POST /api/seams/1/corrections   {"dmin":0,"dmax":20,"recompute_delay_seconds":1.5}
POST /api/seams/1/corrections   {"dmin":10,"dmax":30,"recompute_delay_seconds":0.5}
POST /api/seams/1/corrections   {"dmin":20,"dmax":40,"recompute_delay_seconds":0.5}
```

再对**接缝 2、接缝 3** 各提交一单
`{"dmin":0,"dmax":15,"recompute_delay_seconds":0.4}`。立刻调
`GET /api/worker/status` 与 `GET /api/jobs` 可看到峰值恰有 2 个 `running`：
慢的 A1 占一个槽，另一个槽先跑 B、再跑 C；A2/A3 始终 `pending` 直到 A1 落库。
轮询到全部终态后：接缝 1 为 `[20,40] version=4`（A1→A2→A3 按序），
接缝 2/3 为 `[0,15] version=2`；这期间 `POST /api/orders/dispatch`
`{"machine_no":1,"current_level":500}` 仍 **201 固定 500**（多次实测往返 6–15ms），
`POST /api/orders/complete {"machine_no":1}` 照常 completed。

**B. 两单分开可行、合起来无解（互斥落库）。** 重置后录入 3 台机 `[0,100]`
与三条接缝：`1→2 [-100,100]`（#1）、`2→3 [-100,100]`（#2）、
`3→1 [-10,10]`（#3）；先领单 `{"machine_no":1,"current_level":50}` → 固定 **50**。
然后：

```json
POST /api/seams/1/corrections  {"dmin":20,"dmax":20,"recompute_delay_seconds":0.3}
POST /api/seams/2/corrections  {"dmin":0,"dmax":0,"recompute_delay_seconds":1.3}
```

两单同步闸门都返回 `202`（分开均可行：A 的配套解 `(50,70,60)`，
B 的配套解 `(50,60,60)`）。0.3s 的 A 先落库（接缝 #1 变 `[20,20] v2`）；
1.3s 的 B 在落库复核时看到 A，联合系统负环权 **−10**
（环边：接缝#1 `2→1` 权 −20、接缝#2 `3→2` 权 0、接缝#3 `1→3` 权 +10），
于是 B 的更正终态 `rejected`、`conflict.cycle_total_weight=-10`、
job `result.reason_code="APPLY_TIME_JOINT_INFEASIBLE"`，接缝 #2 保持
`[-100,100] v1`。把两个延时对调再跑一轮，被退回的就换成 A——
证明规则只认「先落库者保留、后落库者退回」，与接缝编号/提交顺序无关。

**C. 重置世代围栏。** 任意场地上提交一单带 `recompute_delay_seconds:1.6`
的更正，在 `GET /api/jobs` 看到它 `running` 后立即 `POST /api/admin/reset`；
随后重建一个小场并让机号/接缝/工单/更正/作业的 id 都从 1 重新开始，
再提交一个 0 延时更正并等其 applied。等旧延时走完后查 `GET /api/state`：
新场接缝仍是新更正的区间与版本、`WO-0001` 仍是新工单、job #1 的
`result.applied=true` 属于新作业；服务日志可见
`fenced at apply time: job_epoch=.. current_epoch=.. job_row_epoch=..; no rows touched`。

**D. 失败释放名额。** 以 `DOME_FAULT_HOOK=true` 启动后，更正体带
`"inject_fault": true` 会在重算阶段抛错：更正 `failed`、作业 `error`
（error 含 `injected recompute fault`），同接缝后续单与其他接缝单随即被
两个 worker 认领并 applied，`/api/worker/status` 的 `stats.error` 增加、
`active_jobs` 归零。

### 6.4 不依赖 Docker 的本地运行（开发/自测）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
pip install pytest httpx            # 跑 tests/ 与 TestClient 需要（HTTP 脚本本身只用标准库）
export DOME_ENABLE_RESET=true DOME_SEED_DEMO=true
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000
bash scripts/curl_demo.sh            # 另开终端
python scripts/parallel_corrections_check.py   # 另开终端：并行专项 63 断言
bash scripts/selftest.sh             # 全量自测（自动起停 8123 端口实例，含全部脚本）
```

容器内也可直接跑自测脚本（脚本仅用标准库并通过 `app.solver` 复核终态）：

```bash
docker compose exec dome-dispatch python scripts/concurrency_check.py
docker compose exec dome-dispatch python scripts/parallel_corrections_check.py \
  --base-url http://127.0.0.1:8000
docker compose exec dome-dispatch python -m pytest tests/ -q   # 镜像未装 pytest 时需先 pip install pytest
```

---

## 7. 实测结果（本次环境真实执行）

验证环境：Linux 7.0（Debian 12 用户态），Python **3.11.2**，
FastAPI **0.165.0** / Uvicorn **0.55.0** / Pydantic **2.14.4** /
httpx 0.29 / pytest 9.2（装于独立 venv）。完整输出见
[`docs/self-test-log.txt`](docs/self-test-log.txt)。

### 7.1 求解内核单元测试 —— 10/10 通过

`python -m unittest tests.test_solver -v`：

- 单机区间夹取（当前 50→50、−5→0、150→100）；
- 双链收紧投影区间（接缝 `x2−x1∈[20,30]` 时 `x1∈[0,80]`、`x2∈[20,100]`，
  最近档 90→80、5→20）；
- 可行三角形环有整数解且 `verify_assignment` 零违规；
- 不可能环（环向差值下界和 5>0）被负环检测捕获；
- 带偏移/窄范围环可解；
- **主演示数值全部命中手工核算**：当前 50 → 档 **44**（区间 `[0,44]`、距离 6）；
  固定 44 的参考解恰为 `{1:44,2:34,3:24}`；更正 `[15,19]` 在 `{1:44}` 下
  负环权恰为 **−1**；更正 `[15,20]` 相容且后续机 2/机 3 被唯一确定为 34/24；
  并证明 `[15,19]` 在未发单世界里本有解（退回由已发档位触发）。

### 7.2 API 流程测试（FastAPI TestClient）—— 5/5 通过

`pytest tests/test_api_flow.py -v`：`/docs` 可访问；主演示「领单 44 → 重领原单 →
更正 409（负环 −1）→ 原接缝/工单不变 → 相容更正 applied 且版本+1 → 后续 34/24 →
乱序完工+幂等」全链路；无解环领单 409 且无工单；32 台上限与各类 422/409 校验。
本次新增 `tests/test_worker_pool.py` **6/6 通过**（见 7.5）；合并运行
`python3 -m pytest tests/ -q`：**21 passed**（含 pytest 收集的 10 个求解器用例、
5 个 API 流程、6 个 worker 池用例）。`selftest.sh` 中
`pytest tests/test_api_flow.py tests/test_worker_pool.py` 为 **11 passed**。

### 7.3 真实 uvicorn + HTTP 脚本（`scripts/selftest.sh`，服务带 1s 更正重算延时）

- `demo_reject_correction.py`：**16/16 断言通过**，退出码 0。关键实测响应即第 6.2 节
  的 409 报文，冲突环三条边权 `19 + 24 + (−44) = −1`；退回后
  `接缝#3 [-20,20] version=1`、`WO-0001 机号1 档44 dispatched`；
  对照更正 `[15,20]` 轮询到 `applied`，接缝变 `[15,20] version=2`；
  机 2→34、机 3→24；按 3→1→2 任意顺序完工全部 completed，重复完工幂等。
- `e2e_checks.py`：**30/30 断言通过**。其中异步时序：相容更正提交往返 **8ms**
  （同步闸门 + 入队即返回 202）；更正作业正在 1s 重算延时期间，立即领单机号 1
  往返 **14ms** 并成功（档 50，走旧已提交接缝），显著小于 1s 延时阈值，
  证明「领单不等待接缝更正算完」；随后更正作业 `done/applied`，作业表
  `result.applied=true`，新接缝 `[0,20] v2` 对机号 2 的可行区间恰为 `[50,70]`，
  当前 55 → 55。
- `concurrency_check.py`：**11/11 断言通过**（真实 HTTP + 真实 SQLite 写锁）：
  - **同机号屏障竞速**：24 线程 `Barrier` 后同时向机号 1 领单 → 全部 200/201，
    仅 **1 个 201 首单**、23 个重领，`order_no/id/档位` 全部一致
    （`WO-0001`，档 563 为赢得写锁请求所报当前档），总耗时 **0.107s**；
  - **32 台 × 4 次 = 128 个并发领单**（16 线程池，环形 32 接缝
    `相邻差 ∈ [-5,5]`，范围 `[0,1000]`，确定性伪随机当前档）→ 全部成功，
    每机恰好一张工单、响应档位一致，总耗时 **0.582s**；用 `app.solver`
    独立复核终态：32 个固定档满足全部范围与 32 条环接缝，32 个环向差值全部在
    `[-5,5]`（实测差值序列见日志）；
  - **32 线程屏障并发报完工 + 4 次重复上报**：全部 completed、幂等，耗时 **0.684s**。

### 7.4 后台并发改造专项实测（2026-12-02 本次交付，全部真实执行）

**(a) worker 池 pytest —— `tests/test_worker_pool.py` 6/6 通过**（独立临时库 +
真实线程池 + 真实 SQLite）：

- `test_claim_schedule_cross_seam_parallel_and_per_seam_fifo`：A 接缝 3 单 + B 接缝
  1 单；第一次认领 A1 后，第二个名额领到的是 **B1 而非被 FIFO 挡住的 A2**；
  A1 落库后才依次认领 A2/A3；终态接缝 A `[20,40] v4`、B `[0,15] v2`；
- `test_pool_never_exceeds_two_concurrent_jobs`：插桩包装执行器记录活跃数，
  4 单（两接缝各 2）×0.2s 放大窗口，**并发峰值实测恰为 2**，收尾线程存活、无活跃作业；
- `test_failed_job_releases_slot_and_queues_advance`：`DOME_FAULT_HOOK` 下注入故障，
  F1 `job=error/correction=failed`（error 含 injected recompute fault），同接缝 F2
  与另一接缝 F3 均 applied，池统计 `error≥1`、`active_jobs=[]`；
- `test_joint_infeasible_later_persist_is_rejected`：受控 0.3s/0.9s 时序复现互斥，
  A applied、B apply-time rejected，冲突环权 **−10** 且环描述含 `接缝#1/#2/#3`，
  B 的 job result `reason_code=APPLY_TIME_JOINT_INFEASIBLE`，终态求解复核可行；
- `test_reset_epoch_fences_stale_job_even_when_ids_reuse`：重置后新场
  cid/job/order id 均重用为 1、`WO-0001` 重用；旧 epoch 认领快照执行即 `fenced`
  不写行，新作业正常 applied，作业表仅余新 epoch 的 job #1；
- `test_recover_interrupted_jobs_marks_running_terminal`：残留 `running` 作业被
  启动恢复标记 error/failed。

**(b) 真实 uvicorn + `scripts/parallel_corrections_check.py` —— 63/63 断言通过、
退出码 0**（全新库、`DOME_WORKER_CONCURRENCY=2 DOME_FAULT_HOOK=true`，
完整转录 [`docs/parallel-corrections-log.txt`](docs/parallel-corrections-log.txt)）。
关键实测时序（服务端日志与脚本轮询互证）：

- **阶段 1（并行/排队/FIFO）**：5 单提交往返合计 48–67ms；轮询采样 111–112 次，
  `running` 峰值 **2**；日志显示 `job1(A1,1.5s)` 与 `job4(B,0.4s)` 同时 claimed，
  B 在 0.4s 落库 seam2 后槽位立刻 claim `job5(C)` 并落库 seam3；A1 在 1.5s 落库
  seam1 后其 worker 才 claim `job2(A2,0.5s)`、再 `job3(A3,0.5s)`，终态时刻
  A1<A2<A3；阶段总墙钟 **2.59–2.63s**（归档规范运行 2.63s），而若单线程串行
  仅延时合计就要 3.3s（且旧单线程模型下 A 的后续单会与 B/C 严格排队）；重算窗口内
  领单往返 **6–15ms**（归档规范运行 13ms，阈值断言 <1s）、报工 200；
  终态 `app.solver` 复核零冲突；
- **阶段 2/3（互斥双向）**：两轮各 14 项断言全过。第一轮 A 快（0.3s）先落库
  `[20,20] v2`，B 慢（1.3s）落库复核被拒，`cycle_total_weight=-10`
  （环边权 −20+0+10）；第二轮把 B 设快、A 设慢，被拒的换成 A，B 的 `[0,0] v2`
  保留——与提交顺序/接缝编号无关，只认落库先后；
- **阶段 4（重置围栏）**：旧单 1.6s 延时中重置（epoch 5→6），新场重建后
  机号 1 领单 `id=1/WO-0001/gear=100`、新更正与作业均 id=1 且 epoch=6；
  旧作业醒来的服务端记录：
  `job 1 fenced at apply time: job_epoch=5 current_epoch=6 job_row_epoch=6;
  no rows touched`；等待旧延时走完后，新接缝仍 `[1,2] v2`（旧提案 `[5,5]`
  未写入）、新工单与新 job 结果完好；
- **阶段 5（失败释槽）**：注入故障单 `failed/error`，同接缝续单与跨接缝单
  全部 applied，接缝终值正确，`/api/worker/status` 计数
  `claimed=14 applied=10 apply_rejected=2 error=1 fenced=1`（与脚本提交的 14 单
  完全对账），`active_jobs=[]`、两个 worker 线程存活；
- **默认 compose 配置（`DOME_FAULT_HOOK=false`）下**同一脚本阶段 5 自动跳过，
  其余 **57/57 通过**（已实测，退出码 0），证明故障钩子不影响默认部署。

**(c) 一键自测 `bash scripts/selftest.sh`（2026-12-02 复跑，退出码 0）**：
完整输出归档 [`docs/selftest-log-2026-12-02.txt`](docs/selftest-log-2026-12-02.txt)：
solver unittest **10/10**、pytest(api+worker_pool) **11 passed**、
`demo_reject_correction.py` **16/16**、`e2e_checks.py` **30/30**
（服务带 1s 全局延时，不阻塞领单时序断言仍过）、`concurrency_check.py` **11/11**、
`parallel_corrections_check.py` **63/63**，末尾打印 `ALL_SELFTESTS_PASSED`。
原有全部能力（44 档主演示、409 负环 −1、128 并发领单、并发完工）在新池架构下
回归通过。

### 7.5 Docker Compose 交付物的等价验证（重要环境说明）

本执行沙箱为非 root 用户，**没有 docker/podman 等任何容器运行时二进制，
也没有 `/var/run/docker.sock`**（`docker` 命令不存在），因此无法在本次会话内
实际 `docker compose up --build`。已完成的替代验证：

- `docker-compose.yml` 通过 PyYAML 解析，服务/端口/环境（含 `${VAR:-默认}`
  插值）/命名卷/健康检查结构正确；`Dockerfile` 与 `requirements.txt` 经评审，
  依赖版本区间与本机实测版本兼容（本机用 FastAPI 0.165 / Uvicorn 0.55 /
  Pydantic 2.14 / pytest 9.2 全量跑通）；
- 以与容器**完全相同的启动命令** `python -m uvicorn app.main:app --host 0.0.0.0
  --port 8000` 和 compose 同款环境变量（`DOME_ENABLE_RESET=true
  DOME_SEED_DEMO=true DOME_WORKER_CONCURRENCY=2 DOME_RECOMPUTE_DELAY_SECONDS=0`，
  DB 指向独立文件）启动服务：`GET /docs` 返回 200 HTML，`/openapi.json` 含
  `/api/worker/status` 与更正体新字段；
- 在**种子模式**（等价 compose 首次启动）下运行 `scripts/curl_demo.sh`，
  完整复现 /docs 剧情并保存转录
  [`docs/compose-demo-curl-2026-12-02.txt`](docs/compose-demo-curl-2026-12-02.txt)
  （退出码 0，201 gear=44 → 200 重领 → **409 负环 −1** → 接缝 `[-20,20] v1`、
  `WO-0001/44` 不变）；基线转录见 [`docs/compose-demo-curl.txt`](docs/compose-demo-curl.txt)；
- 在 compose 默认环境（`DOME_FAULT_HOOK=false`）下运行并行专项，57/57 通过
  （故障阶段按设计跳过）；在开启故障钩子的容器等价实例上 63/63 通过（见 7.4）。

在任何装有 Docker 且能拉取 `python:3.12-slim` / PyPI 的环境中，
`docker compose up -d --build` 后按 6.2/6.3 节操作即可得到同一结果；
镜像内自带 `scripts/` 与 `tests/`，可 `docker compose exec` 复跑自测
（镜像运行时依赖仅 requirements.txt 三项；pytest 需另行 `pip install pytest`，
HTTP 脚本与单测中的 solver/unittest 部分不依赖 pytest）。

---

## 8. 余项与已知限制

1. **Compose 实机构建未在本沙箱执行**（无 Docker 守护进程、Docker Hub 不可达）；
   交付物已通过 YAML 校验与容器等价运行验证，首次在目标宿主 `docker compose up
   --build` 可能需要正常的镜像/包网络。
2. 求解复杂度为 Bellman-Ford `O(V·E)`，`V ≤ 33`（32 机 + 基准点），
   单次求解亚毫秒~毫秒级，已满足并发自测规模；接缝条数仅在批量接口限制
   10 000 条/次、录入总量未另设硬上限。若未来接缝规模到十万级，可换 SPFA 或
   差分约束专用最短路/负环算法。
3. 更正重算为**单机 2 槽线程池 + SQLite 单文件**（全局并发上限 2、同接缝 FIFO
   由认领 SQL 保证），定位是单机球幕现场发单；2 槽是本次需求明确的现场配额，
   可经 `DOME_WORKER_CONCURRENCY` 在 1–8 间调整，但超过 2 不属于本次验收范围。
   若要多机位多副本部署，需把存储换成 PostgreSQL 并把作业队列换成独立队列
   （届时认领调度需改成 `SELECT ... FOR UPDATE SKIP LOCKED` 一类跨进程机制，
   世代围栏思路可保留）。
4. 服务未做认证/授权（现场内网工具，`/docs` 开放）；危险的重置接口由
   `DOME_ENABLE_RESET` 环境变量门控，生产可不开启。
5. 时间戳为 UTC 文本（`YYYY-MM-DD HH:MM:SS`，秒级）；未提供自研前端页面，
   `/docs`（Swagger UI）即指定演示界面，另附 curl/Python 脚本可脚本化复现；
   脚本中的先后时序由 20ms 轮询 + `time.monotonic()` 记录，不依赖秒级时间戳。
6. 测试钩子有三个：`DOME_RECOMPUTE_DELAY_SECONDS`（全局重算延时）、
   更正请求体 `recompute_delay_seconds`（单作业延时，演示并行时序用）、
   `inject_fault` + `DOME_FAULT_HOOK=true`（失败注入）。默认 Compose 配置
   故障钩子关闭，`inject_fault` 字段被忽略；这些钩子不影响正常求解路径。
7. 本 agent 沙箱禁止跨进程 `kill`（EPERM），本次自测结束后 8123/8124/8125/8126/8127
   上手动启动的 uvicorn 实例无法由工具回收（测试结论不受影响，日志已完整落盘）；
   `selftest.sh` 的 trap 为「TERM → 限时等待 → KILL」兜底，在正常 Linux/Docker
   环境可正常回收；容器停止时整个进程组随容器销毁。
8. 机号允许正整数（≤100000）而非强制 1..32 连续编号；「至多 32 台」按台数而非
   编号区间执行，符合现场机号可能跳号的实际。
9. 负环解释为 best-effort 前驱链提取；本次增强了「环经过基准点 Z 导致回溯断裂」
   时的前驱图扫环兜底（互斥场景由此得到完整三 edge 环权 −10），但极复杂图上
   环的具体呈现可能随 Bellman-Ford 松弛次序变化；**可行性判定与环权符号结论
   始终可靠**（所有断言只依赖 `cycle_total_weight<0` 与非空环）。

---

## 9. 交付核对：已实现 / 已验证 / 未完成

### 9.1 已实现（代码与交付物）

- 后台更正从「单线程串行」升级为**固定 2 槽 `CorrectionWorkerPool`**
  （`app/worker.py`、`config.WORKER_CONCURRENCY`，Compose 显式设 2）；
- **队首感知认领 SQL**：全局最多 2 单 running；同接缝严格 FIFO；一条接缝的积压
  不占另一接缝名额；跨接缝可并行、先完先落库（`storage.claim_next_job`）；
- **落库时联合复核**：应用事务内按最新生效公差（含其他接缝已落库更正）与最新
  已发工单做负环检测；合起来无解时后落库单 `rejected`（新原因码
  `APPLY_TIME_JOINT_INFEASIBLE` + 负环解释），先落库结果保留；
- **失败释放名额**：执行器全路径终态兜底（job `error`/correction `failed`），
  worker 循环不中断；启动恢复残留 running 作业；
- **全场重置世代围栏**：`meta.field_epoch` 单调递增、作业盖 epoch、入口与应用
  事务双重比对（含 `jobs.epoch` 行级核对），旧作业在重置后零写入，编号重用安全；
- 重算期间领单/报工路径完全不变（同步路由、独立连接、不接触作业锁）；
- `/api/worker/status` 可观测池状态；`/api/health`、`/api/state` 暴露世代与名额；
  更正模型新增 `recompute_delay_seconds`、`inject_fault` 演示钩子；
  solver 增强负环提取；旧库 `jobs.epoch` 自动迁移；
- `docker-compose.yml` 增加名额/钩子/延时变量与 `${VAR:-默认}` 覆盖；
  新增 `scripts/parallel_corrections_check.py`（63 断言）与
  `tests/test_worker_pool.py`（6 测试）；`scripts/selftest.sh` 纳入新测试与新脚本；
  新增两份实测日志与本 README 章节。

### 9.2 已验证（本次会话真实执行，证据在 `docs/`）

- `python3 -m pytest tests/ -q`：**21 passed**；其中新 worker 池 6 项全过；
  `python3 -m unittest tests.test_solver`：**10/10**（含主演示 −1 精确值未回归）；
- `bash scripts/selftest.sh`：**退出码 0 / ALL_SELFTESTS_PASSED**
  （日志 `docs/selftest-log-2026-12-02.txt`）：API 流程 5/5、主演示 16/16、
  E2E 30/30、并发领单 11/11、并行专项 63/63；
- 真实 uvicorn（与 Dockerfile CMD 等价）上实测：
  - 不同接缝并行：running 峰值 2、B/C 与慢 A1 时间区间重叠、墙钟 2.62s < 串行
    延时和 3.3s、同接缝 A1→A2→A3 终态有序且版本累积到 v4；
  - 两单互斥双向时序：均为「先落库 applied、后落库 rejected（环权 −10）」，
    终态求解复核可行；
  - 重置围栏：编号重用下旧作业 `fenced ... no rows touched`，新场数据无损；
  - 失败释槽：注入故障后 error/failed 落库、后续两单 applied、池计数对账
    14/10/2/1/1；
  - 重算窗口内领单 6–15ms、报工成功；
  - compose 默认（故障钩子关）配置下并行脚本 57/57；种子模式 `curl_demo.sh`
    退出码 0，原 44 档/409 负环 −1 剧情在新架构上原样通过
    （`docs/compose-demo-curl-2026-12-02.txt`）；
  - `/docs` 与 `/openapi.json` 实际返回 200 且包含新端点/字段。

### 9.3 未完成 / 受限事项

1. **未能在本沙箱实际运行 `docker compose up --build`**：环境无 docker/
   podman 二进制、无 socket、无 root/sudo；已用「相同 Dockerfile CMD + 相同
   Compose 环境变量 + 独立 DB」的真实 uvicorn 实例完成等价验证，并通过 YAML/
   OpenAPI 核对。首次在目标宿主构建需要正常的镜像/PyPI 网络；这是唯一未做
   端到端实机确认的交付环节。
2. 未做容器镜像内 `pytest` 运行（镜像 requirements 仅含运行时三项，pytest/httpx
   未打入镜像）；容器内可跑全部标准库 HTTP 脚本与 solver unittest，pytest 需
   临时安装开发依赖。
3. 并发模型针对**单机单 SQLite + 单进程 worker 池**设计；多副本/多进程部署下
   的跨进程认领互斥未实现（当前认领依赖单进程内 2 线程 + SQLite 写锁，多进程
   虽有 SQLite 写锁兜底但每进程都会开 2 槽，总名额不再是全局 2）。
4. 没有自研前端页面；演示界面即 Swagger `/docs` 加脚本转录。
5. 秒级时间戳与 20ms 轮询足以覆盖本次秒级延时场景；若未来演示把延时调到
   毫秒级并要求亚秒级先后的硬断言，需要给作业增加单调时钟/高精度时间字段。
