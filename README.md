# MySQL GTID Failover Validator

这是一个纯 Python 标准库实现的 **MySQL GTID 主库故障切换、旧主围栏、缺失已确认事务对账、relay log/applier 追平和读新鲜度验证器**。它用确定性虚拟时钟和固定种子负载复现题面中的分裂脑事故，并由独立审计器、71 项门禁和内存压力测试验证安全切换协议。

本项目不连接真实 MySQL、不发送网络报文、不依赖第三方包，也不启动 Docker。所有 GTID 区间、relay event、applier 状态、连接代次、等待票据、事务、幂等记录和内存上限都在进程内显式建模。开发验证环境为 Python 3.14.4，代码要求 Python 3.10+。

## 一分钟运行

```bash
# 编译、33 个 unittest、完整验收和内存压力
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 运行完整验收，写入 artifacts/ 下报告、摘要和 JSONL trace
python3 run_validator.py acceptance

# 只回放 canonical 场景并打印结构化结果
python3 run_validator.py run --report /tmp/gtid-report.json --trace /tmp/gtid-trace.jsonl

# 单独运行七类有界状态的溢出压力
python3 run_validator.py pressure --output /tmp/gtid-pressure.json
```

最近一次 `./run_checks.sh` 的确定性结果：

- `33/33` 个单元测试通过。
- 完整验收 `71/71` 个门禁通过，总体判定 `PASS`。
- 故障恢复时间 `1400 ms`，门禁上限 `8000 ms`。
- 配对负载共 `12,000` 个请求：基线 `200.016 ops/s`、安全平面 `200.015 ops/s`，吞吐比 `1.0000`，远高于 `0.75`。
- 全局 P99 从 `2.8238 ms` 到 `3.0714 ms`，比率 `1.0877`，低于 `1.20` 上限。
- 订单组 P99 比率 `1.0892`；未受影响 billing 组 P99 比率 `1.0227`，`3000` 个负载请求和 `180` 个脚本流量均零失败。
- 安全平面违规数 `0`；朴素缺陷对照稳定复现 `9` 类目标病理。
- Canonical 运行的 `45` 个内存快照均未超过条目/字节硬上限，主场景容量拒绝数为 `0`。
- 压力场景让 GTID 集合、relay log、字节上限、applier 状态、等待事务、事务表和连接表全部真实触顶并拒绝溢出。

这些性能数字来自确定性虚拟服务时间和 worker heap 队列模型，用于回归协议开销与故障窗口；它不替代真实 MySQL、网络和硬件压测。

## 题面事故与根因约束

Canonical 场景中的关键对象：

| 对象 | 模拟值 |
| --- | --- |
| 故障复制组 | `orders` |
| 旧主库 | `old-a`，server UUID `aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaa01` |
| 提升候选/新主库 | `new-b`，server UUID `bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbb02` |
| 延迟副本 | `replica-c`，server UUID `cccccccc-cccc-cccc-cccc-cccccccccc03` |
| 未受影响复制组 | `billing`：`billing-primary-d` → `billing-replica-e` |
| 刚确认订单 | `ORD-80332` / `acct-80332 +100` |
| 丢失的已确认 GTID | `aaaaaaaa-...-aa01:13`（简称 `A:13`） |
| 初始余额 | `1000`；安全恢复后所有相关节点均为 `1100` |

题面中的危险顺序被拆成两条平面：

- `mysql_gtid_failover_validator/naive.py` 故意实现“立即提升最靠前副本、不围栏旧主、不检查确认 GTID 水位、重试无跨节点幂等、读路由只看角色”的旧行为。
- `mysql_gtid_failover_validator/controller.py` 实现安全平面：epoch fence、提升前 GTID 门禁、旧 binlog 对账、原 GTID 重放、连接代次校验、幂等重试和 GTID watermark 读路由。

## 安全协议时间线

所有时间均为场景内整数毫秒。

| 时间 | 事件 | 安全平面行为 |
| ---: | --- | --- |
| 500 | 应用打开旧主连接 `conn-old-order` | 连接携带 `epoch=1` 和不可复用 token |
| 990 | `ORD-80332` 在 `old-a` 提交并确认 | 分配并持久化 `A:13`，余额 `1000 → 1100`；故障前该事件尚未送到 `new-b` |
| 1000 | `old-a` 故障 | 节点标记 `failed`、不可写 |
| 1080 | 故障检测完成 | 记录检测耗时 80 ms |
| 1100 | 开始切换，epoch `1 → 2` | 对 `old-a` 写入 epoch 2 fence；旧连接标记 fenced；创建 GTID drain 和确认事务对账等待票据 |
| 1150 | `new-b` 应用剩余 relay `A:12` | 候选执行集到 `A:1-12`；门禁计算出唯一缺口 `A:13`，拒绝直接提升 |
| 1300 | 向尚缺 `A:13` 的候选 `new-b` 发起写完读 | GTID watermark 门禁返回 `REPLICA_BEHIND_WATERMARK`，不返回旧余额 |
| 1800 | `old-a` 恢复 | 从持久 fence 状态进入 `fenced_read_only`，不恢复写能力 |
| 1900 | 应用经旧连接重试同一订单 | `OLD_PRIMARY_FENCED` 拒绝；不分配 `A:14`，不写 binlog，不产生新 GTID |
| 2050 | 从旧主 binlog 对账 `A:13` | 以**原 GTID `A:13`** 构造 reconciled relay event，在 `new-b` 恰好应用一次；同时写入新主 binlog 和幂等表 |
| 2200–2300 | `replica-c` 继续应用积压 | 依次应用 `A:11`、`A:12`，仍缺少 `A:13` |
| 2400 | 提升 `new-b` | 前置条件全部满足：确认 GTID 齐全、候选 relay 为空、旧主已围栏、提升前零可写节点；RTO `2400 - 1000 = 1400 ms` |
| 2440 | 直接读 `replica-c` 并要求 `A:13` | `REPLICA_BEHIND_WATERMARK` 阻断，不返回余额 1000 |
| 2450 | 应用执行写完读 | 路由到唯一满足水位的 `new-b`，返回余额 `1100` |
| 2500 | 应用经新连接重试同一幂等键 | 命中 `A:13` 幂等记录，返回原提交结果；`new_gtid=null`，不创建 `B:*` |
| 2650–3400 | 新主提交 16 个后续订单 | 生成 `B:1–B:16`，复制到 `replica-c` |
| 3050–3200 | `replica-c` 追平 | 应用 `A:13` 并重放 `B:1–B:16`，最终 GTID 集合与新主相同 |
| 3300–3800 | 旧主重建为只读副本 | 保持写 fence，重放 `B:1–B:16`；不生成自己的新 GTID |
| 3900 | 从已追平的 `replica-c` 做最终读 | 指定 `B:16` 水位和首选副本，返回 `1100` |
| 1000–4580 | `billing` 组 180 个脚本请求 | 45 写、135 读，零失败；主从 GTID 集合收敛到 `D:1–50` |

## 关键不变量

独立审计器 `InvariantMonitor` 不依赖控制器自报成功，而是重新检查最终状态：

- 每个复制组最终恰好有一个 `writable=true` 且角色为 `primary` 的节点。
- 所有客户端确认的 GTID（Canonical 中为 `A:13`）都出现在新主的 `gtid_executed`、binlog 和幂等表中。
- 被 fence 的旧主自身 UUID 序列停在 `13`；旧连接重试被拒绝，没有 `A:14` 或其他新 GTID。
- 同一订单在事务表中只有一个 `committed` 事务 `A:13`；旧重试为 `rejected`，新重试为 `deduped`。
- 三个 `orders` 节点最终 GTID 集合完全相等：`A:1-13,B:1-16`；`billing` 主从相等：`D:1-50`。
- 每个 UUID 的区间连续，不存在永久缺口；集合中的每个 GTID 都能在某个权威 binlog 中找到，不存在无法解释的事务。
- 关键写完读只选择包含请求 GTID 水位的节点；落后副本的直接读被阻断。
- 所有有界状态的峰值条目和峰值字节都不超过配置上限。
- 未受影响的 `billing` 组没有进入 fence/failover，脚本流量和 SLO 负载均正常。

## 内存上限是真实强制的

`BoundedMap` 和 `BoundedQueue` 同时限制条目数与估算字节数；`BoundedGTIDSet` 同时限制区间片段数、序列数和序列化字节。超限时抛出 `CapacityExceeded`，计数 `rejections`，并由调用方记录为背压/拒绝；不会静默无限增长。容器还按入容器时的计费大小维护字节账，避免对象状态更新后记账漂移。

Canonical 主场景中的代表性峰值（完整 45 项见 `artifacts/mysql-gtid-failover-report.json`）：

| 状态 | 峰值条目 | 上限 | 峰值字节 | 上限 | 拒绝 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `orders:old-a:gtid_set`（区间片段） | 2 | 4096 | 682 | 262144 | 0 |
| `orders:new-b:gtid_set`（区间片段） | 2 | 4096 | 682 | 262144 | 0 |
| `orders:replica-c:gtid_set`（区间片段） | 2 | 4096 | 682 | 262144 | 0 |
| `orders:old-a:relay_log` 峰值深度 | 16 | 4096 | 44,997 | 262144 | 0 |
| `orders:replica-c:relay_log` 峰值深度 | 16 | 4096 | 45,045 | 262144 | 0 |
| `orders:replica-c:applier_state` | 29 | 4096 | 27,423 | 262144 | 0 |
| `controller:transactions` | 64 | 2048 | 172,688 | 524288 | 0 |
| `controller:waiting_transactions` | 2 | 128 | 2,660 | 65536 | 0 |
| `controller:read_observations` | 137 | 1024 | 219,346 | 262144 | 0 |
| `billing:billing-replica-e:applier_state` | 50 | 4096 | 48,223 | 262144 | 0 |

`scenarios/memory_pressure.json` 对应的压力运行精确触发七类拒绝资源：

- `gtid_set`：第 3 个区间片段超过 `max_intervals=2`。
- `relay_log`：第 4 个事件超过 `max_depth=3`。
- `relay_log_bytes`：单条大事件超过 `max_bytes=256`。
- `applier_state`：第 4 条 applier 状态超过 3。
- `waiting_transactions`：第 3 张等待票据超过 2。
- `transactions`：第 4 个事务超过 3。
- `connections`：第 5 条连接超过 4。

## SLO 度量

`workload.py` 使用同一个固定种子请求流分别回放 baseline 与 safe 平面；worker heap 模拟并发服务，服务时间包含读写基础成本、传输字节和确定性抖动。Safe 路径增加 GTID/幂等/fence 校验开销，并在 `1000–1320 ms` 故障协调窗口加入有限排队延迟；真实切换 RTO 由控制器时间线单独度量。

| 指标 | Baseline | Safe | 比率/结果 | 门禁 |
| --- | ---: | ---: | ---: | --- |
| 总请求数 | 12,000 | 12,000 | 全部完成 | 0 失败 |
| 总吞吐 | 200.016 ops/s | 200.015 ops/s | `1.0000` | `>= 0.75` |
| 全局 P99 | 2.8238 ms | 3.0714 ms | `1.0877` | `<= 1.20` |
| 订单组 P99 | 2.8320 ms | 3.0846 ms | `1.0892` | `<= 1.20` |
| Billing P99 | 2.6498 ms | 2.7099 ms | `1.0227` | `<= 1.20` |
| Billing 失败 | 0 | 0 | — | `0` |
| 恢复时间 | — | 1400 ms | — | `<= 8000 ms` |

## 朴素对照复现的病理

`run_naive_control()` 不调用安全控制器，而是独立生成旧行为结果。验收要求 `control_reproduction_ok=true` 且至少覆盖 9 个代码：

1. `PROMOTED_WITHOUT_CONFIRMED_GTID`：候选缺少已确认 `A:13` 仍提升。
2. `MULTIPLE_WRITERS_AFTER_OLD_RECOVERY`：旧主恢复后与新主同时可写。
3. `STALE_READ_AFTER_COMMIT`：新主未应用 `A:13` 就返回旧余额 1000。
4. `LAGGING_REPLICA_READ_WITHOUT_WATERMARK`：延迟 relay 副本返回旧余额。
5. `OLD_CONNECTION_COMMIT_AFTER_FAILOVER`：旧连接在 epoch 切换后提交 `A:14`。
6. `DUPLICATE_ORDER_COMMITTED_ON_DIFFERENT_NODES`：`ORD-80332` 在旧主和新主分别产生 `A:14`、`B:1`。
7. `GTID_FORK`：`A:14` 仅旧主有，`B:1` 仅新主有。
8. `CONFIRMED_GTID_PERMANENT_GAP`：新主永久缺少客户端已确认的 `A:13`。
9. `READ_ROUTING_HAS_NO_SESSION_WATERMARK`：读写分离只按角色路由，没有会话 GTID 下限。

## 模块结构

```text
mysql_gtid_failover_validator/
  errors.py          # CapacityExceeded、FencingError、RoutingError、GTID 分歧
  hashing.py         # 规范化 JSON、SHA-256、确定性随机
  metrics.py         # 百分位和比率
  bounded.py         # BoundedMap、BoundedQueue、TraceRecorder
  gtid.py            # GTID 解析、区间合并、集合包含/差集、容量限制
  models.py          # 事务、连接、CommitRecord、RelayEvent、等待票据、观测、违规
  database.py        # 有界账户台账和幂等记录
  replication.py     # RelayLog 与 FIFO Applier（恰好一次 GTID 应用）
  topology.py        # 复制组、节点、epoch fence、promote、GTID watermark 读路由
  controller.py      # SafeGTIDFailover：Canonical 时间线、对账、重试、读和未受影响组
  verifier.py        # 独立 InvariantMonitor
  workload.py        # 固定种子配对负载、worker heap、SLO 比率
  naive.py           # 故意不安全的旧 GTID 切换对照
  engine.py          # 场景加载、Canonical 执行、内存压力
  acceptance.py      # 71 项门禁、报告和摘要落盘
  cli.py             # acceptance / run / pressure / demo
  __main__.py        # python -m mysql_gtid_failover_validator
scenarios/
  canonical_gtid_failover.json
  memory_pressure.json
tests/               # 33 个 unittest
artifacts/           # 最近报告、摘要、JSONL trace 和 run-checks.log
run_validator.py     # 根入口
run_checks.sh        # 编译 + 测试 + 验收 + 压力
pyproject.toml       # 零运行时依赖、Python >= 3.10
```

## 编程接口

```python
from mysql_gtid_failover_validator import run_acceptance, run_canonical, run_memory_pressure

result = run_canonical()
assert result["ok"]
assert not result["violations"]
assert result["recovery_time_ms"] <= 8_000
assert result["performance"]["throughput_ratio"] >= 0.75
assert result["performance"]["p99_ratio"] <= 1.20

report = run_acceptance(
    output_path="artifacts/mysql-gtid-failover-report.json",
    summary_path="artifacts/acceptance-summary.json",
    trace_path="artifacts/trace.jsonl",
)
assert report["ok"]

pressure = run_memory_pressure()
assert pressure["cap_reproduction_ok"]
```

也可以直接使用低层模型构造自定义交错：

```python
from mysql_gtid_failover_validator.controller import SafeGTIDFailover
from mysql_gtid_failover_validator.verifier import InvariantMonitor

system = SafeGTIDFailover({})
system.run_canonical_timeline()
assert InvariantMonitor(system).verify() == []
```

## 真实 MySQL 落地边界

这个验证器证明协议和门禁逻辑，但真实异步 MySQL 有一个不能绕过的分布式事实：如果事务已经向客户端确认，却只存在于故障旧主的磁盘 binlog 中且从未复制到任何候选，那么纯异步提升任何副本都不可能凭空让该 GTID 出现在新主。安全实现必须二选一或组合：

- 使用半同步/强一致复制或 MySQL Group Replication/共识提交，使“已确认”隐含至少一个可恢复副本持久化；
- 或在 8 秒 RTO 预算内保留并恢复被 fence 的旧主，读取其 binlog/GTID 清单，把所有已确认但缺失的 GTID 按原 GTID 对账到候选，再允许新主接收写流量；若旧主和已确认日志均不可达，必须 fail closed，而不是提升缺口副本。

接入真实系统时建议按以下清单实现：

- 切换编排器维护单调 `cluster_epoch/term` 和持久 fence lease；旧主恢复后先进入 `super_read_only=ON`/只读恢复状态，再暴露 binlog。
- 提升前检查 `SHOW REPLICA STATUS` 的 `Retrieved_Gtid_Set`、`Executed_Gtid_Set`、SQL 线程状态和 relay backlog，并使用 `WAIT_FOR_EXECUTED_GTID_SET()` 等待目标水位。
- 对缺失的已确认 GTID 使用 GTID 复制或 `mysqlbinlog` 对账，保留原始 `source_uuid:sequence`；重试请求携带持久幂等键，服务端返回原 GTID 和原结果，绝不重新分配 GTID。
- 应用层订单号/幂等键建立跨节点复制的唯一约束或 outbox；旧连接携带 epoch/incarnation，服务端拒绝旧代次提交。
- 读写分离在连接/路由层保存会话 GTID 下限；只读请求只发往 `Executed_Gtid_Set` 满足下限且 applier 健康的节点，否则等待或路由当前主，不能静默返回旧版本。
- 对 GTID 集合长度、`relay_log_space_limit`、relay/applier 队列、并行 worker 待办、事务表、等待队列、连接池和幂等表设置条目/字节/磁盘上限与背压指标。
- 故障注入应覆盖旧主延迟恢复、旧连接重试、relay 延迟、结果重复、多复制组并存和内存洪水，并把本仓库的虚拟时间替换为真实 RTO、TPS、P99 和 RSS/磁盘高水位。
