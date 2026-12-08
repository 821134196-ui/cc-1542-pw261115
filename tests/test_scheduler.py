# -*- coding: utf-8 -*-
"""调度器测试: 分派规则、中途注销延期、缓存复用、原子交付与故障切换。"""
from __future__ import annotations

import hashlib
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from migrasched.model import (  # noqa: E402
    Constraints,
    DirKind,
    DirSpec,
    JobStatus,
    MIB,
    Strategy,
)
from migrasched.planner import baseline_reuse, build_plan  # noqa: E402
from migrasched.probe import AtomicityProbe  # noqa: E402
from migrasched.scheduler import MaintenanceScheduler  # noqa: E402
from migrasched.sandbox import Sandbox, scan_manifest  # noqa: E402


def test_constraints() -> Constraints:
    return Constraints(
        bandwidth_bps=2 * MIB,
        downtime_budget_ticks=8,
        overhead_ticks=2,
        precopy_rounds=2,
        fast_churn_bps=int(0.5 * MIB),
    )


def scenario_specs() -> list[DirSpec]:
    """紧凑版场景: 四个高频/三类目录 + 一个低变更目录。"""
    return [
        DirSpec("orders", "data/orders", DirKind.FULL,
                size_bytes=8 * MIB, file_count=16, churn_bps=int(1.5 * MIB),
                label="订单库"),
        DirSpec("ledger", "data/ledger", DirKind.FULL,
                size_bytes=2 * MIB, file_count=8, churn_bps=int(0.8 * MIB),
                label="台账"),
        DirSpec("assets", "cache/assets", DirKind.INCREMENTAL,
                size_bytes=4 * MIB, file_count=16, churn_bps=int(0.8 * MIB),
                label="资源缓存"),
        DirSpec("scratch", "tmp/scratch", DirKind.DISPOSABLE,
                size_bytes=2 * MIB, file_count=8, churn_bps=int(1.0 * MIB),
                label="临时区"),
        DirSpec("config", "etc/app-config", DirKind.FULL,
                size_bytes=64 * 1024, file_count=32, churn_bps=4 * 1024,
                label="配置"),
    ]


class World:
    def __init__(self, specs=None, constraints=None, seed=11):
        self.tmp = Path(tempfile.mkdtemp(prefix="migra-test-"))
        self.sandbox = Sandbox(root=self.tmp / "world")
        self.sched = MaintenanceScheduler(
            sandbox=self.sandbox,
            constraints=constraints or test_constraints(),
            seed=seed,
        )
        self.specs = specs or scenario_specs()
        self.sched.prepare_world(self.specs)

    def cleanup(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def add_node_a(self, with_assets_baseline=True, node_id="node-a"):
        baseline = {"assets": "cache/assets"} if with_assets_baseline else None
        self.sched.add_node(node_id, address=f"{node_id}:9000",
                            baseline_from_source=baseline)
        self.sched.bind_source_instance("inst-source")
        plan, job = self.sched.plan_job("job-1", node_id)
        return plan, job

    def probe(self, node_id="node-a"):
        p = AtomicityProbe(self.sandbox, node_id)
        p.attach(self.sched.clock)
        return p


class TestPlanner(unittest.TestCase):
    def setUp(self):
        self.w = World()
        self.addCleanup(self.w.cleanup)

    def test_dispatch_by_change_rate_and_class(self):
        plan, job = self.w.add_node_a()
        strat = {dp.spec.dir_id: dp.strategy for dp in plan.dir_plans}
        self.assertEqual(strat["orders"], Strategy.PRE_COPY)   # 1.5 > 0.5 MiB/tick
        self.assertEqual(strat["ledger"], Strategy.PRE_COPY)   # 0.8 > 0.5
        self.assertEqual(strat["assets"], Strategy.PRE_COPY)   # 0.8 > 0.5, 增量+温基线
        self.assertEqual(strat["scratch"], Strategy.SKIP)      # 可丢弃
        self.assertEqual(strat["config"], Strategy.COLD)       # 0.004 MiB/tick 低变更
        self.assertTrue(plan.feasible)
        self.assertLessEqual(plan.predicted_downtime_ticks,
                             self.w.sched.constraints.downtime_budget_ticks)

    def test_high_churn_uses_precopy_even_if_baseline(self):
        specs = [
            DirSpec("hot", "cache/hot", DirKind.INCREMENTAL,
                    size_bytes=4 * MIB, file_count=16, churn_bps=int(0.9 * MIB)),
        ]
        w = World(specs=specs)
        self.addCleanup(w.cleanup)
        w.sched.add_node("n1", baseline_from_source={"hot": "cache/hot"})
        plan, _ = w.sched.plan_job("j", "n1")
        self.assertEqual(plan.dir_plans[0].strategy, Strategy.PRE_COPY)

    def test_infeasible_when_bandwidth_and_window_both_tight(self):
        specs = [
            DirSpec("big", "data/big", DirKind.FULL,
                    size_bytes=64 * MIB, file_count=64, churn_bps=8 * MIB),
        ]
        constraints = Constraints(
            bandwidth_bps=4 * MIB,            # 变更速度 >= 带宽, 预拷贝不收敛
            downtime_budget_ticks=4,
            overhead_ticks=2,
            precopy_rounds=3,
            fast_churn_bps=1 * MIB,
        )
        w = World(specs=specs, constraints=constraints)
        self.addCleanup(w.cleanup)
        w.sched.add_node("n1")
        manifests = {
            s.dir_id: scan_manifest(w.sandbox.source_dir(s.rel), s.dir_id, 0)
            for s in specs
        }
        plan = build_plan("j", 0, specs, manifests, "n1", constraints, w.sandbox)
        self.assertFalse(plan.feasible)
        self.assertTrue(any("延期" in n or "预算" in n for n in plan.notes))

    def test_baseline_reuse_requires_hash_match(self):
        sb = Sandbox(root=self.w.tmp / "reuse")
        src = sb.source_dir("cache/x")
        src.mkdir(parents=True)
        (src / "a.dat").write_bytes(b"same-content" * 1000)
        (src / "b.dat").write_bytes(b"old-version" * 1000)
        base = sb.baseline_dir("n", "x")
        base.mkdir(parents=True)
        shutil.copyfile(src / "a.dat", base / "a.dat")
        shutil.copyfile(src / "b.dat", base / "b.dat")
        # 源中 b 被重写, 基线里的 b 不再可复用
        (src / "b.dat").write_bytes(b"new-version!!" * 1000)
        manifest = scan_manifest(src, "x", 1)
        files, bytes_ = baseline_reuse(sb, "n", "x", manifest)
        self.assertEqual(files, 1)
        self.assertEqual(bytes_, (src / "a.dat").stat().st_size)


class TestInfeasiblePlanDefers(unittest.TestCase):
    def test_scheduler_defers_infeasible_plan_without_touching_traffic(self):
        specs = [
            DirSpec("big", "data/big", DirKind.FULL,
                    size_bytes=64 * MIB, file_count=64, churn_bps=8 * MIB),
        ]
        constraints = Constraints(
            bandwidth_bps=4 * MIB,
            downtime_budget_ticks=4,
            overhead_ticks=2,
            precopy_rounds=3,
            fast_churn_bps=1 * MIB,
        )
        w = World(specs=specs, constraints=constraints)
        self.addCleanup(w.cleanup)
        w.sched.add_node("n1")
        plan, job = w.sched.plan_job("j-bad", "n1")
        self.assertFalse(plan.feasible)
        outcome = w.sched.run("j-bad")
        self.assertFalse(outcome.completed)
        self.assertEqual(job.status, JobStatus.DEFERRED)
        self.assertIsNotNone(outcome.deferral)
        self.assertEqual(outcome.deferral.phase, "planning")
        # 没有任何迁移发生: 路由仍在源(尚未绑定源实例时 serving 为 None)、无 live
        self.assertFalse(w.sandbox.live_link("n1").exists())


class TestIncidentScenario(unittest.TestCase):
    def setUp(self):
        self.w = World()
        self.addCleanup(self.w.cleanup)
        self.plan, self.job = self.w.add_node_a()
        self.probe = self.w.probe("node-a")
        self.w.sched.add_event(3, "deregister", "node-a")
        self.w.sched.add_event(8, "register", "node-a")

    def test_deregister_mid_precopy_defers_and_never_cuts_over(self):
        outcome = self.w.sched.run("job-1")
        rec = outcome.deferral
        self.assertFalse(outcome.completed)
        self.assertIsNotNone(rec)
        self.assertEqual(self.job.status, JobStatus.DEFERRED)
        self.assertEqual(rec.phase, "pre_copy")
        self.assertEqual(rec.at_tick, 3)
        # 流量仍在旧实例, 切流历史为空
        self.assertEqual(self.w.sched.router.serving_instance, "inst-source")
        self.assertEqual(self.w.sched.router.cutover_history, [])
        # 新实例 live 尚未出现
        self.assertFalse(self.w.sandbox.live_link("node-a").exists())
        # 中断点缓存核算: orders 暂存复用 > 0; assets 基线复用 > 0; 守恒
        snap = self.w.sched.reuse_snapshot(self.job)
        self.assertGreater(snap["orders"].staging_reuse_bytes, 0)
        self.assertGreater(snap["assets"].baseline_reuse_bytes, 0)
        for rb in snap.values():
            self.assertEqual(rb.reusable_bytes + rb.delta_bytes, rb.source_bytes)
        self.assertGreaterEqual(rec.partial_parts_total, 1)
        # 探针在延期前的采样全部 not_mounted(没有任何不完整挂载)
        self.probe.assert_never_half()

    def test_resume_same_node_reuses_cache_and_delivers_complete_dirs(self):
        # 先制造中断
        outcome = self.w.sched.run("job-1")
        self.assertIsNotNone(outcome.deferral)
        snap_at_fail = self.w.sched.reuse_snapshot(self.job)
        orders_cache_at_fail = snap_at_fail["orders"].staging_reuse_bytes

        # 等待目标重新注册
        self.w.sched.advance_to(8)
        self.assertTrue(self.w.sched.registry.is_available("node-a"))
        snap_at_recover = self.w.sched.reuse_snapshot(self.job)
        # 等待期源继续重写 -> 部分暂存缓存失效(哈希不再匹配), 但仍有可复用部分
        self.assertGreaterEqual(snap_at_recover["orders"].staging_reuse_bytes, 0)
        self.assertLessEqual(snap_at_recover["orders"].staging_reuse_bytes,
                             orders_cache_at_fail)

        result = self.w.sched.resume_same_node("job-1")
        self.assertTrue(result.completed)
        self.assertEqual(self.job.status, JobStatus.COMPLETED)
        self.assertIsNotNone(self.job.completed_tick)
        # 切流发生且只发生一次
        self.assertEqual(self.w.sched.router.serving_instance, "inst-node-a")
        self.assertEqual(len(self.w.sched.router.cutover_history), 1)
        self.assertEqual(self.w.sched.router.cutover_history[0][1], "inst-source")

        # 三方哈希核验零问题
        problems = self.w.sched.verify_final_delivery(self.job)
        self.assertEqual(problems, [])
        # 探针全程无半份采样; 最后手动采样完整 release
        self.probe.observe(self.w.sched.clock.now)
        self.probe.assert_never_half()
        summary = self.probe.summary()
        self.assertEqual(summary["incomplete_samples"], 0)
        self.assertGreaterEqual(summary["complete_samples"], 1)
        # live 树无 .part
        parts = list(self.w.sandbox.live_link("node-a").rglob("*.part"))
        self.assertEqual(parts, [])
        # 可丢弃目录为空
        scratch_live = self.w.sandbox.live_link("node-a") / "tmp/scratch"
        self.assertTrue(scratch_live.is_dir())
        self.assertEqual(list(scratch_live.rglob("*")), [])
        # 冻结停机时间在预算内(传输 tick + 开销)
        freeze_ticks = self.job.freeze_ended_tick - self.job.freeze_started_tick
        self.assertLessEqual(
            freeze_ticks + self.w.sched.constraints.overhead_ticks,
            self.w.sched.constraints.downtime_budget_ticks,
        )

    def test_verifier_detects_tampered_delivery(self):
        self.w.sched.run("job-1")  # deferred
        self.w.sched.advance_to(8)
        self.w.sched.resume_same_node("job-1")
        live = self.w.sandbox.live_link("node-a")
        victim = live / "data/orders/f0000.dat"
        self.assertTrue(victim.is_file())
        with open(victim, "ab") as f:
            f.write(b"tampered-bytes")
        problems = self.w.sched.verify_final_delivery(self.job)
        self.assertTrue(any("SHA-256" in p for p in problems))


class TestDeregisterDuringFreeze(unittest.TestCase):
    """注销发生在停写终同步阶段: 必须解冻源、延期、绝不切流, 恢复后成功。"""

    def setUp(self):
        self.w = World(specs=[
            DirSpec("big", "data/big", DirKind.FULL,
                    size_bytes=8 * MIB, file_count=8, churn_bps=0),
            DirSpec("hot", "tmp/hot", DirKind.DISPOSABLE,
                    size_bytes=1 * MIB, file_count=4, churn_bps=int(1 * MIB)),
        ])
        self.addCleanup(self.w.cleanup)
        self.plan, self.job = self.w.add_node_a(with_assets_baseline=False)
        self.w.sched.add_event(3, "deregister", "node-a")

    def test_source_unfrozen_and_resume_succeeds(self):
        outcome = self.w.sched.run("job-1")
        rec = outcome.deferral
        self.assertIsNotNone(rec)
        self.assertEqual(rec.phase, "final_sync")
        # 执行器在异常路径上恢复了源写入
        self.assertFalse(self.w.sched.workload.frozen)
        # 源工作负载仍可写(变化可被观察)
        hot = self.w.sandbox.source_dir("tmp/hot") / "f0000.dat"
        before = hashlib.sha256(hot.read_bytes()).hexdigest()
        self.w.sched.workload.tick(999)
        after = hashlib.sha256(hot.read_bytes()).hexdigest()
        self.assertNotEqual(before, after)
        # 没有切流、没有 live
        self.assertEqual(self.w.sched.router.serving_instance, "inst-source")
        self.assertFalse(self.w.sandbox.live_link("node-a").exists())

        # 节点重新注册(模拟运维恢复), 同节点续传
        self.w.sched.registry.register("node-a", "node-a:9000",
                                      self.w.sched.clock.now)
        result = self.w.sched.resume_same_node("job-1")
        self.assertTrue(result.completed)
        self.assertEqual(self.w.sched.verify_final_delivery(self.job), [])
        self.assertEqual(self.w.sched.router.serving_instance, "inst-node-a")


class TestFailoverToReplacementNode(unittest.TestCase):
    def setUp(self):
        self.w = World()
        self.addCleanup(self.w.cleanup)
        self.plan, self.job = self.w.add_node_a()
        # A 中途注销且不再回来
        self.w.sched.add_event(3, "deregister", "node-a")

    def test_failover_uses_only_new_node_baseline(self):
        outcome = self.w.sched.run("job-1")
        self.assertIsNotNone(outcome.deferral)
        self.w.sched.advance_to(4)  # 让中断点核算落定

        result = self.w.sched.failover_to_node(
            "job-1", "node-b",
            baseline_from_source={"assets": "cache/assets"},
        )
        self.assertTrue(result.completed)
        self.assertEqual(self.job.target_node_id, "node-b")
        self.assertEqual(self.w.sched.router.serving_instance, "inst-node-b")
        # 新节点交付完整
        self.assertEqual(self.w.sched.verify_final_delivery(self.job), [])
        # 旧节点 A 的作业暂存仍在磁盘但不被新作业使用
        self.assertTrue(
            self.w.sandbox.staging_dir("node-a", "job-1", "orders").exists()
        )
        self.assertTrue(
            self.w.sandbox.releases_dir("node-b", self.job.release_id).exists()
        )
        rec = self.job.deferrals[-1]
        self.assertIn("failover", rec.recovery_mode)
        # 新节点没有 A 的暂存缓存, orders(全量)在 B 上完整落盘并校验
        b_orders = self.w.sandbox.live_link("node-b") / "data/orders"
        self.assertEqual(
            len(list(b_orders.glob("*.dat"))), 16
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
