"""维护计划器: 目录分类 -> 按变更速度分派做法 -> 带宽/停机预算可行性校验。

分派规则(与题目对应):
  * DISPOSABLE            -> SKIP: 可丢弃, 不搬, 新实例重建空目录。
  * 变更慢 (churn <=  fast_churn_bps) -> COLD: 先停写再集中搬。
      变更速度低时全量传输的冻结时间本来就短, 一次搬完最简单,
      避免多轮预拷贝的额外带宽与复杂度。
  * 变更快 (churn >  fast_churn_bps) -> PRE_COPY: 提前多轮拷贝,
      让脏数据在源仍在服务时被逐轮追平, 最后只冻结一个很小的增量。
  * 若首选做法的全局停机预估超出预算, 再尝试另一种做法; 都不行则
      ``feasible=False`` —— 调度器必须延期/申请更大窗口或带宽,
      而不是强行切一个超时或半份的维护。
"""
from __future__ import annotations

import math

from .model import (
    Constraints,
    DirKind,
    DirPlan,
    Manifest,
    Plan,
    Strategy,
)
from .sandbox import Sandbox


def baseline_reuse(
    sandbox: Sandbox, node_id: str, dir_id: str, manifest: Manifest
) -> tuple[int, int]:
    """目标节点温缓存中与当前源清单哈希一致的字节/文件数。"""
    cache_root = sandbox.baseline_dir(node_id, dir_id)
    if not cache_root.exists():
        return 0, 0
    cached = Sandbox._matching(manifest, cache_root)  # noqa: SLF001
    bytes_ = sum(manifest.files[r].size for r in cached)
    return len(cached), bytes_


def _precopy_frozen_estimate(
    first_pass_bytes: int, churn_bps: int, bandwidth_bps: int, rounds: int
) -> int:
    """迭代模型预估末轮冻结增量。

    第 1 轮传 ``first_pass_bytes``(基线已命中的文件不计); 一轮耗时
    ``d/B``, 期间源按 ``c`` 产生 ``c*d/B = q*d`` 的新脏字节,
    q = c/B。经过 rounds 轮后, 冻结窗口要传的增量约为 d0 * q^rounds。
    q >= 1 时预拷贝无法收敛(变更速度 >= 链路速度), 取上限并由可行性
    检查/调度器处理。
    """
    q = churn_bps / max(1, bandwidth_bps)
    d = float(first_pass_bytes)
    for _ in range(max(0, rounds)):
        d = d * q
    return int(math.ceil(d))


def build_plan(
    job_id: str,
    created_tick: int,
    specs,
    manifests: dict[str, Manifest],
    target_node_id: str,
    constraints: Constraints,
    sandbox: Sandbox,
) -> Plan:
    dir_plans: list[DirPlan] = []
    notes: list[str] = []
    allowance = constraints.downtime_budget_ticks - constraints.overhead_ticks

    for spec in specs:
        manifest = manifests[spec.dir_id]
        total = manifest.total_bytes()

        if spec.kind == DirKind.DISPOSABLE:
            dir_plans.append(
                DirPlan(
                    spec=spec,
                    strategy=Strategy.SKIP,
                    reason=(
                        f"[{spec.dir_id}] 可丢弃目录({spec.label or spec.rel}), "
                        "内容无需搬运; 新实例挂载时重建为空目录, 旧内容随源实例退役丢弃。"
                    ),
                )
            )
            continue

        base_files, base_bytes = (0, 0)
        if spec.kind == DirKind.INCREMENTAL:
            base_files, base_bytes = baseline_reuse(
                sandbox, target_node_id, spec.dir_id, manifest
            )

        cold_frozen = max(0, total - base_bytes)
        pre_frozen = _precopy_frozen_estimate(
            cold_frozen, spec.churn_bps, constraints.bandwidth_bps,
            constraints.precopy_rounds,
        )
        cold_dt = cold_frozen / constraints.bandwidth_bps
        pre_dt = pre_frozen / constraints.bandwidth_bps
        fast = spec.churn_bps > constraints.fast_churn_bps

        if spec.kind == DirKind.FULL:
            reuse_note = "须完整搬运, 不假设目标有基线"
        else:
            reuse_note = (
                f"增量目录: 目标温缓存命中 {base_files} 文件 / "
                f"{base_bytes / 1048576:.2f} MiB, 首轮需同步 {cold_frozen / 1048576:.2f} MiB"
            )

        if not fast:
            preferred = Strategy.COLD
            reason = (
                f"[{spec.dir_id}] 变更慢({spec.churn_bps / 1048576:.2f} MiB/tick "
                f"<= 阈值 {constraints.fast_churn_bps / 1048576:.2f}), "
                f"采用停写后集中搬: 冻结传输约 {cold_dt:.2f} tick; {reuse_note}。"
            )
        else:
            preferred = Strategy.PRE_COPY
            converge = "可收敛" if spec.churn_bps < constraints.bandwidth_bps else "变更>=带宽, 难收敛"
            reason = (
                f"[{spec.dir_id}] 频繁重写({spec.churn_bps / 1048576:.2f} MiB/tick > "
                f"{constraints.fast_churn_bps / 1048576:.2f}), 采用提前拷贝+"
                f"{constraints.precopy_rounds} 轮预拷贝再短暂停写: 预估末轮冻结增量 "
                f"{pre_frozen / 1048576:.2f} MiB(冻结传输约 {pre_dt:.2f} tick, {converge}); "
                f"若停写集中搬则冻结传输约 {cold_dt:.2f} tick。{reuse_note}。"
            )

        dp = DirPlan(
            spec=spec,
            strategy=preferred,
            baseline_reuse_files=base_files,
            baseline_reuse_bytes=base_bytes,
            cold_frozen_bytes=cold_frozen,
            precopy_frozen_estimate=pre_frozen,
            predicted_freeze_ticks=(pre_dt if preferred == Strategy.PRE_COPY else cold_dt),
            rounds=constraints.precopy_rounds if preferred == Strategy.PRE_COPY else 0,
            reason=reason,
        )
        dir_plans.append(dp)

    # 全局停机预算校验(冻结窗口是实例级的, 所有目录的冻结期字节共享一条链路)
    def freeze_bytes_for(strategy_override: dict[str, Strategy] | None = None) -> int:
        total_bytes = 0
        for dp in dir_plans:
            strat = (strategy_override or {}).get(dp.spec.dir_id, dp.strategy)
            if strat == Strategy.SKIP:
                continue
            if strat == Strategy.COLD:
                total_bytes += dp.cold_frozen_bytes
            elif strat == Strategy.PRE_COPY:
                total_bytes += dp.precopy_frozen_estimate
        return total_bytes

    assigned = {dp.spec.dir_id: dp.strategy for dp in dir_plans}
    frozen_bytes = freeze_bytes_for()
    transfer_ticks = frozen_bytes / constraints.bandwidth_bps
    predicted_dt = transfer_ticks + constraints.overhead_ticks

    feasible = transfer_ticks <= allowance + 1e-9
    if not feasible:
        notes.append(
            f"首选分派预估停机 {predicted_dt:.2f} tick 超过预算 "
            f"{constraints.downtime_budget_ticks} tick(传输额度 {allowance:.0f} tick)。"
        )
        # 尝试把每个可切换目录换成冻结字节更小的做法, 贪心降到预算内
        for dp in sorted(
            [d for d in dir_plans if d.strategy in (Strategy.PRE_COPY, Strategy.COLD)],
            key=lambda d: min(d.cold_frozen_bytes, d.precopy_frozen_estimate),
        ):
            other = Strategy.COLD if dp.strategy == Strategy.PRE_COPY else Strategy.PRE_COPY
            cur = dp.precopy_frozen_estimate if dp.strategy == Strategy.PRE_COPY else dp.cold_frozen_bytes
            alt = dp.cold_frozen_bytes if other == Strategy.COLD else dp.precopy_frozen_estimate
            if alt < cur:
                assigned[dp.spec.dir_id] = other
                dp.strategy = other
                dp.predicted_freeze_ticks = alt / constraints.bandwidth_bps
                dp.rounds = constraints.precopy_rounds if other == Strategy.PRE_COPY else 0
                dp.reason += f" 因全局停机预算紧张, 改派为 {other.value}。"
                frozen_bytes = freeze_bytes_for(assigned)
                transfer_ticks = frozen_bytes / constraints.bandwidth_bps
                predicted_dt = transfer_ticks + constraints.overhead_ticks
                if transfer_ticks <= allowance + 1e-9:
                    feasible = True
                    notes.append("通过改派策略满足停机预算。")
                    break
        if not feasible:
            notes.append(
                "两种做法均无法在当前带宽/停机预算内完成; 调度器应延期维护、"
                "申请更大停机窗口或更高迁移带宽, 不得强行切流。"
            )
    else:
        notes.append(
            f"分派方案预估停机 {predicted_dt:.2f} tick <= 预算 "
            f"{constraints.downtime_budget_ticks} tick(含 {constraints.overhead_ticks} tick 校验/切换开销)。"
        )

    return Plan(
        job_id=job_id,
        target_node_id=target_node_id,
        created_tick=created_tick,
        constraints=constraints,
        dir_plans=dir_plans,
        predicted_downtime_ticks=predicted_dt,
        feasible=feasible,
        notes=notes,
    )
