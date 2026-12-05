# drillctl — 本地服务组故障演练控制器

对一组有依赖关系的真实本地 HTTP 服务，按阶段注入**延迟**与**进程可用性**扰动，
每个阶段必须通过健康门槛才能继续；执行器进程崩溃后，已生效的扰动仍然保留，
重启时先**观测对账（reconcile）**再决定续跑或撤销。

## 为什么不依赖 tc/netem

本运行环境是非 root 容器，没有 `CAP_NET_ADMIN`，也没有 `tc`/`ip`。延迟注入因此
实现在服务进程内部（admin API 设置每请求 sleep），并把驱动抽象成
`LatencyDriver` / `ActionEngine` 接口——在有权限的机器上可替换为真实的
tc/netem 驱动，控制器、日志、对账逻辑不变。

## 架构

```
plans/*.json          演练计划：服务拓扑、阶段动作、健康门槛、恢复策略
drillctl/
  model.py            计划/动作/门槛数据模型（纯标准库 JSON）
  services.py         本地进程监管：pidfile + /proc 观测、SIGTERM/STOP/CONT、
                      依赖拓扑排序（Kahn）、端口占用前置检查
  actions.py          扰动驱动：延迟注入、进程 stop/start/pause/resume，
                      全部幂等；独立于日志的地面真值观测
  health.py           探测 + 轮询式健康门槛（支持期望 200/503/0-不可达、延迟预算）
  journal.py          仅追加 JSONL WAL + 原子快照（tmp+rename），快照损坏可重放
  recovery.py         两种恢复策略：stepwise（逐步 LIFO 撤销）/ unified（观测→
                      最小动作集→依赖拓扑排序，每动作至多一次）
  controller.py       编排核心：分阶段执行、崩溃注入、重启对账、续跑/撤销决策
  cli.py              命令行
bin/
  demo_service.py     真实 HTTP 服务（/health 递归检查依赖、/work、admin 注入接口）
  benchmark_rollback.py  两种恢复策略的耗时/重复动作基准
tests/test_drill.py   端到端测试（含真实子进程崩溃注入）
```

## 服务拓扑

三个服务构成依赖链：`edge → app → db`。

- `/health` 会递归调用直接依赖（`depth=1`），任一依赖不可达则返回 **503**，
  因此故障会沿依赖链真实传播。
- 注入的延迟活在**目标进程内部**：杀掉控制器无法撤销它，只有 reset 或服务
  自己重启才会消失。这让"执行器掉线、动作仍生效"是可验证的真实行为。
- 服务以独立会话启动（`start_new_session=True`），控制器崩溃不会带走服务。

## 快速开始

```bash
# 起服务组
python3 -m drillctl.cli plans/full_drill.json up

# 跑完整演练（4 个阶段，每阶段带健康门槛）
python3 -m drillctl.cli plans/full_drill.json run

# 看日志状态 vs 地面真值
python3 -m drillctl.cli plans/full_drill.json status
python3 -m drillctl.cli plans/full_drill.json reconcile

# 两种恢复
python3 -m drillctl.cli plans/full_drill.json rollback stepwise
python3 -m drillctl.cli plans/full_drill.json rollback unified

# 停服 / 彻底清理
python3 -m drillctl.cli plans/full_drill.json down
python3 -m drillctl.cli plans/full_drill.json clean
```

## 崩溃与重启语义

`--crash-after '<action_key>@before|after'` 用 `os._exit(37)` 硬退出执行器
（不跑 finally / atexit），服务带着扰动继续运行：

```bash
# 让执行器在 app 延迟动作"生效之后、续跑之前"死亡
python3 -m drillctl.cli plans/full_drill.json \
  --crash-after 'latency:app@after' run      # 退出码 37

# 新进程重启：先对账
python3 -m drillctl.cli plans/full_drill.json reconcile
#   decision=resume：已生效动作进入 adopted（不重做），缺失动作进入 drift

# 续跑（从崩溃时所在阶段重入，动作幂等，已完成前缀变 no-op）
python3 -m drillctl.cli plans/full_drill.json resume

# 或者放弃演练，按观测到的真实状态撤销
python3 -m drillctl.cli plans/full_drill.json resume --abort --strategy unified
```

对账三态：

| 日志状态 | 观测结果 | 决策 |
|---|---|---|
| running | 现实 == 期望 | resume（adopt 已生效动作，补 drift） |
| running | 现实缺动作 | resume 时幂等重放历史 |
| rolling_back / aborted | 任意 | 从观测状态 rollback |
| completed | 任意 | 仅上报 |

崩溃发生在"驱动调用之后、日志写入之前"时，现实中存在但历史无记录的扰动
会被标记为 `unjournaled:*` drift，由统一恢复兜底清理。

## 两种恢复策略

- **stepwise（每步一撤销）**：把历史动作按 LIFO 全部取反。历史里有多少动作
  就发多少次调用，即使其中多数在现实中已被后续动作覆盖——这些变成 no-op。
- **unified（按依赖统一恢复）**：先观测地面真值，算出到达干净基线所需的
  **最小动作集**，按依赖拓扑（被依赖方的上游先恢复）排序，每个动作至多执行一次。

两者终态相同（都校验 `verified_clean`），差别在耗时与重复动作，量化结果见
`reports/rollback_benchmark.json`（由 `bin/benchmark_rollback.py` 生成）。

## 基准结果（真实本地服务，各 4 轮取中位数）

| 计划 | 历史动作 | 现实残留扰动 | 策略 | 调用数(有效/空转) | 空转率 | 中位耗时 |
|---|---|---|---|---|---|---|
| full_drill | 5 | 2（停 db + app 延迟） | stepwise | 5（4/1） | 20% | 0.295s |
| full_drill | 5 | 2 | unified | 2（2/0） | 0% | 0.443s |
| churn_drill | 9 | 2（app/edge 延迟） | stepwise | 9（6/3） | 33% | 8.532s |
| churn_drill | 9 | 2 | unified | 2（2/0） | 0% | 0.635s |

### 如何解读

- **重复动作**：unified 永远只对真实残留扰动各发一次调用（空转率 0）；stepwise
  对每条历史动作都发一次取反，被后续动作覆盖掉的中间态全部变成 no-op。历史越长、
  扰动越反复，浪费越多（churn 里 9 次调用有 3 次是空转）。
- **耗时（churn，纯延迟场景）**：unified 快 **13.4 倍**。stepwise 的 9 次串行 HTTP
  调用里，每次都要穿过被注入延迟的服务，空转也照付延迟成本；unified 只观测一次
  （多服务并发探测）再发 2 次有效调用。
- **耗时（full_drill，含进程重启的小演练）**：unified 反而慢（0.44s vs 0.30s）。
  这是**本质权衡而非缺陷**：unified 必须先观测才能算出最小动作集，而读取带 150ms
  注入延迟的 app 状态接口，本身就得等满这段延迟；stepwise 完全不观测、盲目信任
  历史，省掉了这笔观测费。当历史动作很少、冗余度低时，观测成本无法被省下的空转
  调用摊薄，stepwise 的墙钟时间会更短——代价是它在历史与现实漂移时会发出错误或
  无效的取反动作，而 unified 以观测为前提，对漂移天然安全。

结论：**扰动越反复、历史越长，unified 在耗时和重复动作上的优势越大；短小且与
历史完全一致的演练，stepwise 墙钟更快但放弃了对漂移的鲁棒性。**


## 测试

```bash
python3 -m unittest tests.test_drill -v
```

覆盖：全阶段门槛、两种恢复的干净校验、真实子进程崩溃后的 adopt/drift 对账、
崩溃前/后两种时序、放弃续跑改撤销、门槛失败自动回滚、WAL 快照重放、彻底清理。
