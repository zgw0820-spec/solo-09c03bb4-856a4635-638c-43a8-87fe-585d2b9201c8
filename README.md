# 印厂拼版工位 · NFSv4 风格字节区间锁演练

模拟印厂拼版工位通过**独占字节区间锁**共享一个作业索引样例文件的场景。
FastAPI 提供演练网页与 REST API，SQLite 持久化全部锁状态（服务重启不丢）。
相邻小段的试写进入 **30 ms 凑批窗口**，同锁首尾相接的多笔试写**合成为一次物理文件写入**。

## 规则实现

| 规则 | 实现 |
| --- | --- |
| 工位在单个样例文件上申请 / 释放 / 重领区间锁 | `POST /api/locks`、`.../release`、`.../reclaim`，锁按 `[start, start+length)` 字节区间登记 |
| 只有有效锁覆盖待写区间才能试写 | `POST /api/write` 在受理与落盘两处各校验一次：本工位存在 `held` 锁且完全覆盖区间，否则 403/409 拒绝并留审计记录 |
| 单笔试写不超过 4 KiB | `MAX_TRIAL_WRITE_LENGTH=4096`，超限 422；每笔试写仍独立返回结果、独立留 `write_attempts` 记录 |
| 凑批最多等 30 ms，期间照常放锁/申请锁 | 后台 `BatchWriter` 线程只排队不持数据库锁；`WRITE_BATCH_WAIT_MS=30`，窗口到即冲刷 |
| 同锁、首尾相接、互不重叠的试写合成一次文件写入 | `app/batcher.py` 以邻接图连通分量分组（`group_for_lock`），组内字节拼成一个缓冲区，一次 `fh.write()` |
| 重叠的试写按受理顺序逐笔写入 | 重叠区间之间不存在邻接边，天然落到不同组；组按最小受理序号排序，逐组物理写 |
| 不同锁的相邻区间不合写 | 先按 `lock_id` 分区再分组，跨锁永不合并 |
| 落盘前原锁已释放则拒绝旧请求（即使重新拿到同区间） | 冲刷时按**受理时绑定的锁 ID**复查；锁已释放/换主/不再覆盖即 409，新锁不豁免旧请求 |
| 物理写入失败时该组合写全部报错且无成功记录 | 单组 `OSError` 只回滚该组：成员均 500、写失败审计、`file_writes` 不增加、字节不落盘 |
| 服务重启后原工位可在宽限期重领旧锁 | 启动时所有 `held` 锁转为 `reclaimable`，仅原 `station_id` 可重领 |
| 宽限期拒绝新锁申请 | 宽限激活期间 `POST /api/locks` 一律 409 |
| 宽限内再次重启，待领锁仍可领、已释放不恢复 | 启动只转换 `held → reclaimable`；`released` / `expired` 为终态，永不恢复 |
| 旧锁全部领回或释放则提前开放 | 待领计数归零时立即清除 `grace_deadline`，新申请即刻恢复 |
| 宽限到期未领区间可另行分配 | 惰性扫描把 `reclaimable → expired`，区间重新可申请；迟到重领返回 410 |

### 凑批与合写的数据流

```
POST /api/write
  ├─ 422 超长(>4 KiB) / 越界          ── 不受理
  ├─ 403 无本工位 held 锁完整覆盖      ── 独立事务留审计+计数后返回
  └─ 受理：绑定 lock_id，入队（窗口 ≤30ms，不持任何 DB 锁）
                 │ 期间锁可被 release/reclaim/acquire
                 ▼
        BatchWriter 到点冲刷一个 batch
          1. 按绑定的 lock_id 逐把复查（释放/换锁 → 409 + 审计）
          2. 同锁邻接图连通分量 → 若干 WriteGroup（重叠即不同组）
          3. 每组一次 fh.write()；OSError → 全组 500，无成功记录
          4. 每笔请求一条 write_attempts（含 batch_id），计数落盘
                 ▼
        逐笔唤醒请求，返回各自结果
```

锁状态机：

```
held ──重启──▶ reclaimable ──原工位 reclaim──▶ held
                 │  ├─ 原工位 release ─▶ released（终态）
                 │  └─ 宽限到期 sweep ─▶ expired（终态，区间可再分配）
held ──release──▶ released（终态）
```

## 快速开始（Docker Compose）

```bash
docker compose up -d --build      # 启动，网页在 http://localhost:8000
docker compose restart lockdrill  # 模拟服务重启 → 进入 60s 宽限期
docker compose down               # 停止（加 -v 同时清空数据卷）
```

SQLite 数据库、样例文件与物理写入审计日志（`file_writes.log`，每行一次 `fh.write()`）
位于命名卷 `lockdata`（容器内 `/data`），重启保留。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GRACE_PERIOD_SECONDS` | 60 | 重启宽限时长 |
| `WRITE_BATCH_WAIT_MS` | 30 | 凑批窗口毫秒数（题目上限 30） |
| `MAX_TRIAL_WRITE_LENGTH` | 4096 | 单笔试写字节上限（4 KiB） |
| `WRITE_AUDIT_LOG` | /data/file_writes.log | 物理写入独立审计（JSONL，可核对写入次数） |
| `FAIL_WRITE_RANGES` | 空 | 故障注入，如 `500:540` 使触碰该区间的物理写抛 `OSError` |

## 页面与 API

- `GET /` 演练网页：宽限倒计时、**凑批合写统计**（试写请求 / 物理文件写入 / 合写请求 / 省下的写入次数 / 失败 / 换锁拒绝）、锁归属表、带 `batch_id` 的试写审计，2 秒自动刷新
- `GET /api/state` 全量状态，`batching.counters` 给出持久化计数器（重启不丢）
- `POST /api/locks` body `{"station_id","start","length"}` → 201 / 409 冲突 / 422 越界
- `POST /api/locks/{id}/reclaim` body `{"station_id"}` → 403 非原工位 / 410 迟到 / 409 已持有
- `POST /api/locks/{id}/release` body `{"station_id"}` → 403 非属主
- `POST /api/write` body `{"station_id","start","length","pattern"?}` → 200 落盘（含 `batch_id`、`reason`）/ 403 无覆盖锁 / 409 冲刷前锁已释放 / 422 超 4 KiB / 500 物理写失败

## 本地演练（核对文件写入次数）

`tests/drill_coalesce.py` 启动真实 uvicorn 子进程，跑 4 个场景并把服务计数器与
**独立的 `file_writes.log` 审计行数**交叉核对（共 40 项断言）：

1. 6 笔同锁相邻试写 → 同批次、**1 次**物理写入、6 条逐笔记录、文件 96 字节正确
2. 2 笔重叠试写 → **2 次**物理写入、按受理顺序覆盖、不计合写
3. 窗口内释放原锁并重新拿到同区间 → 旧请求 409、留失败记录、字节不落盘，新锁下的新请求正常
4. 注入 `FAIL_WRITE_RANGES` 重启 → 同组两笔均 500、无成功记录、审计无新增、区间外写入不受影响

```bash
python3 -m pip install -r requirements.txt httpx
PYTHONPATH=. python3 tests/drill_coalesce.py           # 默认演示窗口 100ms
DRILL_WAIT_MS=30 python3 tests/drill_coalesce.py       # 与交付一致的 30ms 窗口
# 审计日志（每行 = 一次物理 fh.write）：
#   {"batch_id":"batch-3","lock_id":1,"start":0,"end":96,"bytes":96,"members":[3..8],"file_writes":1}
```

## 自测

`tests/selftest.py` 含四套用例（共 95 项断言）：

- 进程内 TestClient：越界校验、重叠/相邻区间、写覆盖判定、属主校验、模拟重启、错站重领、提前开放
- 纯分组算法：相邻合并、缺口拆分、重叠不合并、头部邻接、跨锁不合并
- 进程内合写行为：6 笔并发合 1 次写、重叠 2 次写、缺口不合并、跨锁不合并、4 KiB 上限、
  换锁 409（含同区间重新拿锁）、故障注入全组失败、逐笔审计与计数
- 真实 uvicorn 子进程 ×4 次重启：重启持久化、宽限内二次重启、到期扫描、迟到重领 410、
  区间再分配、样例文件字节跨重启持久化

```bash
PYTHONPATH=. python3 tests/selftest.py
```

## 设计说明与边界

- 单 uvicorn worker + 进程内写互斥锁，所有写事务用 `BEGIN IMMEDIATE` + SQLite WAL，
  重叠判定与插入在同一事务内原子完成；多 worker 部署时数据库层的立即事务仍可保证正确性。
- 凑批线程在等待期间**不持任何数据库锁**：受理只做一次短事务，冲刷时再做一次短事务
  复查 + 审计；因此窗口内工位仍可正常申请/释放/重领锁。
- 合写判定基于受理时绑定的锁身份（`lock_id`）而非区间，保证"换锁后旧请求必须拒绝"。
- 物理写计数器（`meta` 表）与 JSONL 审计日志双轨：前者供 API/页面展示，后者供独立核对，
  两者在演练中必须相等。
- 样例文件默认 1 MiB（`SAMPLE_FILE_SIZE` 可调），试写把工位标记字节真实落盘。
- 宽限到期采用惰性扫描（任何请求触发），无需后台定时任务；页面轮询同样会驱动扫描。
- 凑批队列仅存在于进程内存：服务重启时未落盘的排队请求随进程消失（锁状态本身全持久化）。
- `restart: "no"`：重启是演练动作，需手动 `docker compose restart` 触发。
