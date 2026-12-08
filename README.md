# 容器实例维护调度器（migrasched）

一个**可运行、可核验**的容器实例维护调度器仿真：对容器实例上的多类目录做
迁移编排，在迁移带宽与停机时间双重约束下按变更速度分派迁移做法，并完整演示
“频繁重写目录 × 目标节点中途注销”的应急处置与交付安全性验证。

纯 Python 标准库实现（Python ≥ 3.10），不依赖 pytest / 第三方包。

## 运行

```bash
# 端到端场景演示（中文报告，19 项断言，全部通过时退出码 0）
python3 run_demo.py

# 单元/场景测试（9+1 个用例）
python3 -m unittest discover -s tests -v

# 或一键自检
./run_checks.sh
```

## 需求与实现的对应关系

| 需求 | 实现 |
| --- | --- |
| 目录分三类 | `DirKind.DISPOSABLE`（可丢弃，不搬，新实例重建空目录）、`FULL`（须完整搬运，全量哈希校验）、`INCREMENTAL`（目标有温缓存/基线，按 SHA-256 差量同步） |
| 带宽受限 | `BandwidthMeter` 按 tick 发放共享字节预算，分块限速拷贝；所有目录共享一条链路 |
| 停机时间受限 | `Constraints.downtime_budget_ticks` 停机预算；规划器预估冻结窗口（冻结期传输字节/带宽 + 校验/切换开销），超预算则改派策略或判定不可行、强制延期 |
| 做法一：提前拷贝再短暂停写 | `Strategy.PRE_COPY`：源继续服务时跑 N 轮 `live` 迭代同步，逐轮追平脏文件；最后全局停写，只传末轮增量 |
| 做法二：停写后集中搬 | `Strategy.COLD`：先 `workload.freeze()`，再在冻结窗口内一次性权威同步全量/差量 |
| 按变更速度分派 | 规划器比较 `churn_bps` 与阈值：低速 → COLD（一次搬完最简单）；高速 → PRE_COPY（用多轮预拷贝把冻结增量压到预算内）；并做全局预算校验与贪心改派 |
| 几组频繁重写目录 | 演示 5 个目录：orders/ledger（FULL，1.6/1.2 MiB/tick）、assets（INCREMENTAL，0.8 MiB/tick + 16 MiB 温基线）、scratch（DISPOSABLE，2.4 MiB/tick）、config（FULL，0.03 MiB/tick 对照低变更） |
| 中途注销目标节点 | `SimEvent` 在 t=4 触发 `NodeRegistry.deregister("node-a")`；执行器在带宽等待点/文件边界检测到目标不可用即抛 `TargetUnavailable` |
| 验证是否需要延期 | 作业置 `DEFERRED` 并写 `DeferralRecord`；与无故障对照世界比较切流时刻：演示中 t=15 → t=24，**延期 9 tick**（含 6 tick 节点不可用等待）；注销期间源实例持续承载流量且未被停写（冻结期中断的异常路径会保证 `unfreeze()`） |
| 哪部分缓存可复用 | 中断点用 `Sandbox.reuse_breakdown` 按“恢复时与最新源清单（路径+大小+SHA-256）一致”严格核算两层缓存：① 预拷贝暂存区中已传完并校验的文件（演示 t=4 时 orders 复用 14.00 MiB/14 文件）；② 目标节点温基线中未被重写的部分（assets 复用 12.00 MiB/24 文件）。等待期源继续重写，t=10 复核时复用集合收缩为 6 MiB / 8 MiB——证明复用判断基于哈希而非盲目沿用 |
| 新实例不会接到半份目录 | 见下节“原子交付保证”；演示 19 项检查全过、136 个数据文件三方哈希一致、原子性探针 0 个不完整采样 |

## 原子交付保证（“新实例不会接到半份目录”）

1. **暂存隔离**：所有传输写入 `nodes/<node>/staging/<job>/<dir>/<rel>.part`，
   分块经过带宽计量；整块 SHA-256 校验通过后才 `os.replace` 成正式文件。
   中断留下的 `.part` 永远在暂存区，计数并在发布前被 `_verify_tree` 拦截。
2. **冻结权威同步**：预拷贝轮次允许轮内写入（下轮收敛）；停写后的终同步以
   一次稳定清单为准做严格校验，随后整树重算哈希、核对文件集合。
3. **目录/发布原子落位**：校验通过的暂存目录用 `os.rename` 改名到
   `releases/<release-id>/<rel>`（同盘原子），并写 `RELEASE.json` 清单。
4. **实例级原子切换**：新实例挂载根 `nodes/<node>/live` 是一个符号链接，
   通过“临时链接 + `os.replace`”原子指向完整 release；读者要么看到旧版本，
   要么看到完整新版本，不存在混合状态。
5. **切流闸门**：`ServiceRouter.cutover(gate_ok=True)` 只在目标节点
   `REGISTERED`、全量校验通过、无 `.part`、符号链接已切换后调用；
   切流前流量始终在 `inst-source`。
6. **独立探针**：`AtomicityProbe` 挂在仿真时钟上逐 tick 采样新实例 live 视图，
   按 `RELEASE.json` 逐文件校验；切流后 `MaintenanceScheduler.verify_final_delivery`
   再做 live ↔ 发布清单 ↔ 源目录三方比对（测试还会篡改交付文件验证能被发现）。

## 中断恢复与故障切换

- **同节点恢复**（`scheduler.resume_same_node`）：节点 t=10 重新注册，
  其磁盘暂存与温缓存都在；恢复时逐文件哈希比对，命中即跳过链路传输，
  未完成轮次重跑（同步幂等），随后走冻结终同步 → 发布 → 切流。
- **改派新节点**（`scheduler.failover_to_node`，见测试
  `TestFailoverToReplacementNode`）：旧节点暂存不可达、不计复用；
  新节点只有自带的共享温缓存（baseline）可复用，其余重新传输，
  作业在 node-b 上完整交付。
- **计划不可行**（`plan.feasible=False`）：调度器不执行硬迁移，直接登记
  planning 阶段延期，要求更大停机窗口/带宽或改期（见
  `TestInfeasiblePlanDefers`）。

## 代码结构

```
migrasched/
  model.py       枚举与数据结构（DirKind/Strategy/Plan/Manifest/Job/DeferralRecord...）
  sandbox.py     真实磁盘沙箱：哈希清单、缓存复用核算、原子改名/符号链接切换
  clock.py       离散时钟 + 每 tick 带宽令牌桶
  workload.py    按 churn_bps 真实重写源文件的工作负载
  registry.py    节点注册/注销 + ServiceRouter 切流闸门
  planner.py     分类、按变更速度分派、停机/带宽可行性与改派
  executor.py    两种同步模式（live 迭代 / frozen 权威）、校验、发布、切流、异常解冻
  scheduler.py   作业生命周期、延期记录、同节点恢复、跨节点 failover、交付核验
  probe.py       新实例侧逐 tick 原子性探针
run_demo.py      题目场景的完整演示与 19 项验证（中文报告）
tests/           unittest 套件（9 个用例）
```

仿真时间单位为 tick（可理解为秒）；文件与字节都是真实的：迁移确实在沙箱目录间
读写真实文件并计算 SHA-256，带宽以 tick 预算限速，因此完整性/原子性结论由
文件系统与哈希校验支撑，而非仅靠记账。

## 演示结果摘要（本机一次运行）

```
无故障对照世界切流 t=15；事故世界 t=4 注销、t=10 恢复注册、t=24 切流（延期 +9 tick）
中断点复用核算(t=4): orders 暂存缓存 14.00 MiB/14 文件；assets 温基线 12.00 MiB/24 文件
恢复前复核(t=10):   orders 暂存缓存 6.00 MiB/6 文件；assets 温基线 8.00 MiB/16 文件
交付核验: 136 个数据文件 live ↔ RELEASE.json ↔ 源 三方 SHA-256 全部一致
原子性探针: 25 个采样点, 0 个不完整;  live 中无 .part
验证结果: 19/19 项通过
```

## 可继续接入的方向

把 `Sandbox` 的本地文件操作替换为真实容器卷/`rsync`/对象存储同步、
把 `Clock`+`BandwidthMeter` 换成真实带宽观测与限流、把 `NodeRegistry`
对接 Kubernetes Node/Service 与 readiness 探针，调度决策模型（分类→分派→
预算校验→中断延期→哈希复用→原子切流）可直接沿用。
