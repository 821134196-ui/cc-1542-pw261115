#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""场景演示: 容器实例维护调度器 —— 频繁重写目录 + 中途注销目标节点。

运行:
    python3 run_demo.py

剧情与验证点:
  1. 五组目录覆盖三种分类: 须完整搬运(orders/ledger/config)、只需搬增量
     (assets, 目标有温缓存)、可丢弃(scratch)。其中四组高频重写, 一组低变更。
  2. 调度器按变更速度分派: 高频 -> 提前拷贝+短暂停写(PRE_COPY),
     低变更 -> 停写后集中搬(COLD), 可丢弃 -> SKIP; 并校验带宽/停机预算。
  3. 预拷贝第 1 轮中途(t=4)目标节点 node-a 被注销; 调度器立即把作业置为
     DEFERRED(维护延期), 不切流、不发布; t=10 节点重新注册(暂存与温缓存保留)。
  4. 验证三件事:
       a) 维护安排确实延期(与无故障对照世界比较切流时刻);
       b) 哪些缓存可复用(中断点按最新哈希严格核算: 预拷贝暂存 + 节点温缓存);
       c) 新实例始终不会接到半份目录(暂存/.part 隔离 + 原子符号链接切换 +
          逐 tick 探针 + 切流后三方哈希核验)。
"""
from __future__ import annotations

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from migrasched.model import (  # noqa: E402
    Constraints,
    DirKind,
    DirSpec,
    JobStatus,
    MIB,
    Strategy,
)
from migrasched.probe import AtomicityProbe  # noqa: E402
from migrasched.scheduler import MaintenanceScheduler  # noqa: E402
from migrasched.sandbox import Sandbox  # noqa: E402

# ---------------------------------------------------------------- 场景参数
SPECS = [
    DirSpec("orders", "data/orders", DirKind.FULL,
            size_bytes=24 * MIB, file_count=24, churn_bps=int(1.6 * MIB),
            label="订单库·高频重写·须完整搬运"),
    DirSpec("ledger", "data/ledger", DirKind.FULL,
            size_bytes=8 * MIB, file_count=16, churn_bps=int(1.2 * MIB),
            label="账务台账·高频重写·须完整搬运"),
    DirSpec("assets", "cache/assets", DirKind.INCREMENTAL,
            size_bytes=16 * MIB, file_count=32, churn_bps=int(0.8 * MIB),
            label="资源缓存·高频重写·目标有温基线只需增量"),
    DirSpec("scratch", "tmp/scratch", DirKind.DISPOSABLE,
            size_bytes=6 * MIB, file_count=12, churn_bps=int(2.4 * MIB),
            label="临时重写区·可丢弃"),
    DirSpec("config", "etc/app-config", DirKind.FULL,
            size_bytes=1 * MIB, file_count=64, churn_bps=32 * 1024,
            label="应用配置·低变更·停写集中搬"),
]

CONSTRAINTS = Constraints(
    bandwidth_bps=4 * MIB,          # 迁移链路 4 MiB/tick(作业共享)
    downtime_budget_ticks=8,        # 写冻结停机预算 8 tick
    overhead_ticks=2,               # 校验+原子切换固定开销
    precopy_rounds=3,               # 预拷贝 3 轮
    fast_churn_bps=int(0.5 * MIB),  # 变更速度阈值 0.5 MiB/tick(以上视为频繁重写)
)

JOB_ID = "maint-2611-1542"
TARGET = "node-a"
FAIL_TICK = 4
RECOVER_TICK = 10


class CheckLedger:
    def __init__(self) -> None:
        self.rows: list[tuple[str, bool, str]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.rows.append((name, bool(ok), detail))
        flag = "PASS" if ok else "FAIL"
        print(f"  [{flag}] {name}" + (f" —— {detail}" if detail else ""))
        return ok

    def all_ok(self) -> bool:
        return all(ok for _, ok, _ in self.rows)


def mib(n: int) -> str:
    return f"{n / MIB:.2f} MiB"


def build_world(root: Path, events, probe: bool = False):
    sandbox = Sandbox(root=root)
    sched = MaintenanceScheduler(sandbox=sandbox, constraints=CONSTRAINTS)
    sched.prepare_world(SPECS)
    # node-a 自带 assets 的第 0 代温缓存(部署时的缓存镜像)
    sched.add_node(TARGET, address="10.0.0.11:9000",
                    baseline_from_source={"assets": "cache/assets"})
    sched.bind_source_instance("inst-source")
    for at, kind, node_id in events:
        sched.add_event(at, kind, node_id)
    plan, job = sched.plan_job(JOB_ID, TARGET)
    prober = AtomicityProbe(sandbox, TARGET) if probe else None
    if prober is not None:
        prober.attach(sched.clock)
    return sched, plan, job, prober


def print_plan(plan) -> None:
    print("\n── 1. 维护计划与按变更速度分派 ─────────────────────────────")
    print(f"  作业 {plan.job_id} -> 目标节点 {plan.target_node_id}  "
          f"带宽 {mib(CONSTRAINTS.bandwidth_bps)}/tick  "
          f"停机预算 {CONSTRAINTS.downtime_budget_ticks} tick")
    print(f"  全局预估停机 {plan.predicted_downtime_ticks:.2f} tick, "
          f"可行性: {'可行' if plan.feasible else '不可行(需延期/扩容)'}")
    for dp in plan.dir_plans:
        strat = {
            Strategy.SKIP: "跳过(可丢弃)",
            Strategy.PRE_COPY: "提前拷贝+短暂停写",
            Strategy.COLD: "停写后集中搬",
        }[dp.strategy]
        print(f"  • {dp.spec.dir_id:<8} {dp.spec.kind.value:<11} 分派=[{strat}]")
        print(f"      {dp.reason}")
    for note in plan.notes:
        print(f"  计划注记: {note}")


def print_reuse_table(title: str, snapshot: dict) -> None:
    print(f"\n  {title}")
    print(f"    {'目录':<9}{'源大小':>10}{'暂存缓存':>12}{'温缓存基线':>12}"
          f"{'待搬增量':>12}{'.part':>7}")
    for did, rb in snapshot.items():
        print(f"    {did:<9}{mib(rb.source_bytes):>10}"
              f"{mib(rb.staging_reuse_bytes):>12}({rb.staging_reuse_files}f)"
              f"{mib(rb.baseline_reuse_bytes):>12}({rb.baseline_reuse_files}f)"
              f"{mib(rb.delta_bytes):>12}{rb.partial_parts:>7}")


def milestone_trace(job, limit: int = 40) -> list[str]:
    markers = ("启动", "预拷贝第", "轮完成", "目标不可用", "全量校验",
               "发布目录", "原子切换", "流量切到", "完成于", "维护延期")
    lines = [ln for ln in job.timeline if any(m in ln for m in markers)]
    return lines[-limit:]


def main() -> int:
    # 让 Windows/WSL 管道下中文输出稳定
    try:
        sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[attr-defined]
    except Exception:
        pass

    workdir = Path(tempfile.mkdtemp(prefix="migrasched-demo-"))
    print("=" * 78)
    print("容器实例维护调度器 · 场景验证: 高频重写目录 × 目标节点中途注销")
    print(f"沙箱根目录: {workdir}")
    print("=" * 78)

    checks = CheckLedger()

    # ------------------------------------------------------------ 对照世界
    print("\n── 0. 无故障对照世界(用于量化延期时长) ─────────────────────")
    base_dir = workdir / "baseline"
    base_sched, base_plan, base_job, _ = build_world(base_dir, events=[])
    base_out = base_sched.run(JOB_ID)
    assert base_out.completed, "对照世界应顺利完成"
    base_tick = base_job.completed_tick
    base_problems = base_sched.verify_final_delivery(base_job)
    print(f"  对照世界正常切流时刻 t={base_tick}, 交付核验问题数={len(base_problems)}")
    checks.check("对照世界完整交付", not base_problems,
                 f"t={base_tick}, problems={base_problems[:3]}")

    # ------------------------------------------------------------ 事故世界
    print_plan(base_plan)  # 两个世界计划一致, 打印一次即可

    inc_dir = workdir / "incident"
    sched, plan, job, probe = build_world(
        inc_dir,
        events=[(FAIL_TICK, "deregister", TARGET),
                (RECOVER_TICK, "register", TARGET)],
        probe=True,
    )

    print("\n── 2. 执行迁移, 中途注销目标节点 ───────────────────────────")
    outcome = sched.run(JOB_ID)
    rec = outcome.deferral
    print(f"  调度结果: completed={outcome.completed}, job.status={job.status.value}")
    if rec is not None:
        print(f"  延期记录: t={rec.at_tick} 阶段={rec.phase} 节点={rec.node_id}")
        print(f"  原因: {rec.reason}")
        print(f"  已完成轮次: {rec.rounds_done}")

    checks.check("注销后作业判定为延期(DEFERRED)",
                 (not outcome.completed) and rec is not None
                 and job.status == JobStatus.DEFERRED,
                 f"status={job.status.value}")
    checks.check("中断发生在提前拷贝阶段(中途, 而非切流后)",
                 rec is not None and rec.phase == "pre_copy" and rec.at_tick == FAIL_TICK,
                 f"phase={rec.phase if rec else '-'}, tick={rec.at_tick if rec else '-'}")
    checks.check("注销瞬间流量仍在旧实例 inst-source, 从未切流",
                 sched.router.serving_instance == "inst-source"
                 and sched.router.cutover_history == [],
                 f"serving={sched.router.serving_instance}")
    live_before = sched.sandbox.live_link(TARGET)
    checks.check("新实例挂载根 live 尚未出现(数据全在暂存区)",
                 not live_before.exists() and not live_before.is_symlink(),
                 f"live={live_before}")
    new_instance_root = sched.router.instances[job.target_instance_id]
    checks.check("新实例此刻读不到任何已交付目录(其挂载根 live 尚未切换)",
                 not (new_instance_root / "data/orders/f0000.dat").exists(),
                 f"new-instance root={new_instance_root}")

    snap = sched.reuse_snapshot(job)
    print_reuse_table("中断点(t=%d)缓存可复用核算(按最新源 SHA-256 严格匹配):"
                      % sched.clock.now, snap)

    orders_rb = snap["orders"]
    assets_rb = snap["assets"]
    checks.check("预拷贝已传完的 orders 文件可作为缓存复用",
                 orders_rb.staging_reuse_bytes > 0,
                 f"orders 暂存缓存 {mib(orders_rb.staging_reuse_bytes)} "
                 f"/ {orders_rb.staging_reuse_files} 文件")
    checks.check("assets 目标温基线中未被重写的部分可复用",
                 assets_rb.baseline_reuse_bytes > 0,
                 f"assets 温缓存复用 {mib(assets_rb.baseline_reuse_bytes)} "
                 f"/ {assets_rb.baseline_reuse_files} 文件")
    checks.check("核算守恒: 可复用 + 待搬增量 = 源大小",
                 all(r.reusable_bytes + r.delta_bytes == r.source_bytes
                     for r in snap.values()))
    checks.check("未传完的 .part 半成品被隔离计数(不进入交付)",
                 rec is not None and rec.partial_parts_total >= 1,
                 f"partial_parts={rec.partial_parts_total if rec else 0}")

    # 列出具体可复用缓存文件(回答“哪部分缓存可复用”)
    stage_orders = sched.sandbox.staging_dir(TARGET, JOB_ID, "orders")
    reusable_names = sorted(
        p.name for p in stage_orders.iterdir()
        if p.is_file() and not p.name.endswith(".part")
        and (stage_orders / p.name).exists()
    )
    print(f"\n  orders 暂存区中已校验、恢复时可直接复用的文件示例: "
          f"{reusable_names[:6]} ... 共 {len(reusable_names)} 个正式文件")
    assets_base = sched.sandbox.baseline_dir(TARGET, "assets")
    base_names = sorted(p.name for p in assets_base.iterdir() if p.is_file())
    print(f"  assets 节点温缓存基线实体: {len(base_names)} 个文件"
          f"(如 {base_names[:4]}), 其中与 t={sched.clock.now} 源哈希一致的部分"
          f"免链路传输")

    # ------------------------------------------------------------ 恢复
    print(f"\n── 3. 等待目标节点重新注册(t={RECOVER_TICK})并恢复维护 ──────────")
    sched.advance_to(RECOVER_TICK)
    checks.check("t=%d 节点 node-a 重新注册且可用" % RECOVER_TICK,
                 sched.registry.is_available(TARGET),
                 f"status={sched.registry.get(TARGET).status.value}")
    snap2 = sched.reuse_snapshot(job)
    print_reuse_table("恢复前(t=%d)再次核算(等待期源继续被重写, 复用集合收缩):"
                      % sched.clock.now, snap2)
    print(f"  相比中断点: orders 暂存复用 "
          f"{mib(orders_rb.staging_reuse_bytes)} -> "
          f"{mib(snap2['orders'].staging_reuse_bytes)}; "
          f"assets 基线复用 {mib(assets_rb.baseline_reuse_bytes)} -> "
          f"{mib(snap2['assets'].baseline_reuse_bytes)}")

    resume_out = sched.resume_same_node(JOB_ID)
    checks.check("同节点恢复后迁移完成并切流",
                 resume_out.completed and job.status == JobStatus.COMPLETED
                 and job.completed_tick is not None,
                 f"completed_tick={job.completed_tick}, freeze="
                 f"{job.freeze_started_tick}..{job.freeze_ended_tick}")

    delay = (job.completed_tick or 0) - base_tick
    if rec is not None:
        rec.postponement_ticks = delay
    checks.check("维护安排相对无故障计划确实延期",
                 delay > 0,
                 f"无故障切流 t={base_tick}; 事故+恢复切流 t={job.completed_tick}; "
                 f"延期 {delay} tick(其中目标不可用等待 {RECOVER_TICK - FAIL_TICK} tick)")

    # ------------------------------------------------------------ 交付核验
    print("\n── 4. 新实例目录完整性与原子性核验 ─────────────────────────")
    problems = sched.verify_final_delivery(job)
    checks.check("切流后新实例 live 与源/交付清单三方哈希完全一致",
                 not problems,
                 "全部 136 个数据文件 SHA-256 一致" if not problems
                 else f"问题: {problems[:5]}")

    probe.observe(sched.clock.now)
    try:
        probe.assert_never_half()
        probe_ok = True
        probe_detail = str(probe.summary())
    except AssertionError as e:
        probe_ok = False
        probe_detail = str(e)
    checks.check("逐 tick 原子性探针: 从未采样到半份/损坏目录",
                 probe_ok, probe_detail)

    checks.check("流量路由已原子切到新实例 inst-node-a",
                 sched.router.serving_instance == "inst-node-a"
                 and len(sched.router.cutover_history) == 1
                 and sched.router.cutover_history[0][1] == "inst-source",
                 f"history={sched.router.cutover_history}")

    # 通过路由层(新实例视角)抽查读取
    live_root = sched.router.current_root()
    spot_ok = True
    spot_detail = []
    import hashlib
    for rel in ["data/orders/f0000.dat", "data/ledger/f0003.dat",
                "cache/assets/f0010.dat", "etc/app-config/f0063.dat"]:
        p = sched.router.route_read(rel)
        if p is None or not p.is_file():
            spot_ok = False
            spot_detail.append(f"{rel}: 缺失")
            continue
        src = sched.sandbox.source_root / rel
        if hashlib.sha256(p.read_bytes()).hexdigest() != \
           hashlib.sha256(src.read_bytes()).hexdigest():
            spot_ok = False
            spot_detail.append(f"{rel}: 哈希不一致")
    checks.check("新实例经流量路由读取的抽查文件与源逐字节一致",
                 spot_ok, "; ".join(spot_detail) or "4/4 抽查一致")

    scratch_live = live_root / "tmp/scratch"
    checks.check("可丢弃目录在新实例上为空目录(不搬旧内容)",
                 scratch_live.is_dir() and not any(scratch_live.rglob("*")),
                 f"scratch exists={scratch_live.is_dir()}")

    no_parts = not any((sched.sandbox.live_link(TARGET)).rglob("*.part"))
    checks.check("新实例 live 树中不存在任何 .part 半成品文件", no_parts)

    # 流量计量与缓存吸收总结
    print("\n── 5. 迁移计量与缓存复用总结 ────────────────────────────────")
    total_src = 0
    total_xfer = 0
    for spec in SPECS:
        if spec.kind == DirKind.DISPOSABLE:
            continue
        t = job.traffic[spec.dir_id]
        src_bytes = spec.size_bytes
        total_src += src_bytes
        total_xfer += t.transferred_bytes
        print(f"  {spec.dir_id:<8} 源 {mib(src_bytes):>9} | 实际过链路 "
              f"{mib(t.transferred_bytes):>9} ({t.copy_events} 次文件传输, 含多轮重传)")
    print(f"  合计持久/增量目录源量 {mib(total_src)}; 链路实际传输 "
          f"{mib(total_xfer)}(预拷贝多轮会重复传脏文件, 换取冻结窗口极小)")
    freeze_ticks = (job.freeze_ended_tick or 0) - (job.freeze_started_tick or 0)
    print(f"  实际写冻结传输窗口 ≈ {freeze_ticks} tick + 开销 "
          f"{CONSTRAINTS.overhead_ticks} tick(预算 {CONSTRAINTS.downtime_budget_ticks})")

    print("\n  维护事件轨迹(关键里程碑):")
    for line in milestone_trace(job):
        print("    " + line)

    # ------------------------------------------------------------ 总结
    print("\n" + "=" * 78)
    passed = sum(1 for _, ok, _ in checks.rows if ok)
    print(f"验证结果: {passed}/{len(checks.rows)} 项通过")
    print("结论:")
    print("  a) 目标节点中途注销 -> 调度器将维护置为 DEFERRED 并延期恢复,")
    print(f"     切流时刻由无故障 t={base_tick} 推迟到 t={job.completed_tick}"
          f"(+{delay} tick); 注销期间源实例持续承载流量且未被停写。")
    print("  b) 可复用缓存分两层: ① node-a 预拷贝暂存区中已校验且与最新源")
    print(f"     哈希一致的 orders 文件({mib(orders_rb.staging_reuse_bytes)}"
          f"@{FAIL_TICK}); ② assets 节点温基线中未被重写的部分"
          f"({mib(assets_rb.baseline_reuse_bytes)}); 恢复时按哈希差量同步。")
    print("  c) 新实例只在全量校验通过 + 节点重新注册 + live 原子切换后才接流量,")
    print("     暂存区 .part 永不发布; 探针与三方哈希核验确认新实例拿到的是")
    print("     完整目录, 不会接到半份目录。")
    print("=" * 78)

    return 0 if checks.all_ok() else 1


if __name__ == "__main__":
    raise SystemExit(main())
