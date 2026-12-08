"""维护调度器: 组装世界、制定计划、执行作业、处理目标注销导致的延期与恢复。"""
from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .clock import BandwidthMeter, Clock
from .executor import Executor, TargetUnavailable
from .model import (
    Constraints,
    DeferralRecord,
    DirKind,
    DirTraffic,
    JobStatus,
    MigrationJob,
    Phase,
    Plan,
    SimEvent,
    DirSpec,
)
from .planner import build_plan
from .registry import NodeRegistry, ServiceRouter
from .sandbox import Sandbox, scan_manifest
from .workload import Workload


@dataclass
class RunOutcome:
    completed: bool
    job: MigrationJob
    deferral: Optional[DeferralRecord] = None


class MaintenanceScheduler:
    def __init__(
        self,
        sandbox: Optional[Sandbox] = None,
        constraints: Optional[Constraints] = None,
        clock: Optional[Clock] = None,
        seed: int = 20261208,
    ):
        self.sandbox = sandbox or Sandbox()
        self.constraints = constraints or Constraints()
        self.clock = clock or Clock()
        self.registry = NodeRegistry(self.sandbox)
        self.router = ServiceRouter()
        self.meter = BandwidthMeter(self.constraints.bandwidth_bps)
        self.seed = seed
        self.workload: Optional[Workload] = None
        self.specs: list[DirSpec] = []
        self.events: list[SimEvent] = []
        self.jobs: dict[str, MigrationJob] = {}
        self._wired = False

    # ------------------------------------------------------------------
    def prepare_world(self, specs: list[DirSpec]) -> "MaintenanceScheduler":
        """播种源目录并把时钟监听器接好(工作负载/带宽/外部事件)。"""
        self.specs = list(specs)
        self.workload = Workload(self.sandbox, specs, seed=self.seed)
        self.workload.seed()
        if not self._wired:
            self.clock.on_tick(self._on_tick)
            self._wired = True
        return self

    def _on_tick(self, tick: int) -> None:
        assert self.workload is not None
        self.workload.tick(tick)
        self.meter.on_tick(tick)
        for ev in self.events:
            if not ev.fired and ev.at_tick == tick:
                ev.fired = True
                if ev.kind == "deregister":
                    self.registry.deregister(ev.node_id, tick)
                elif ev.kind == "register":
                    # 已存在节点重新注册(保留其磁盘上的暂存与缓存)
                    self.registry.register(ev.node_id, f"{ev.node_id}:9000", tick)

    def add_event(self, at_tick: int, kind: str, node_id: str) -> SimEvent:
        ev = SimEvent(at_tick=at_tick, kind=kind, node_id=node_id)
        self.events.append(ev)
        self.events.sort(key=lambda e: e.at_tick)
        return ev

    # ------------------------------------------------------------------
    def add_node(
        self,
        node_id: str,
        address: str = "",
        baseline_from_source: Optional[dict[str, str]] = None,
        tick: int = 0,
    ):
        """注册目标节点; baseline_from_source={dir_id: 源目录 rel} 时,
        把当前源目录复制为该节点的温缓存基线(模拟节点自带的缓存层)。"""
        node = self.registry.register(
            node_id, address or f"{node_id}:9000", tick,
            baseline_dirs={d: rel for d, rel in (baseline_from_source or {}).items()},
        )
        for dir_id, source_rel in (baseline_from_source or {}).items():
            bp = self.sandbox.baseline_dir(node_id, dir_id)
            bp.mkdir(parents=True, exist_ok=True)
            src = self.sandbox.source_dir(source_rel)
            shutil.copytree(src, bp, dirs_exist_ok=True)
            node.baseline[dir_id] = bp
        return node

    def bind_source_instance(self, instance_id: str = "inst-source") -> None:
        self.router.add_instance(instance_id, self.sandbox.source_root)
        self.router.serving_instance = instance_id

    # ------------------------------------------------------------------
    def plan_job(
        self,
        job_id: str,
        target_node_id: str,
        target_instance_id: Optional[str] = None,
        source_instance_id: str = "inst-source",
    ) -> tuple[Plan, MigrationJob]:
        manifests = {
            s.dir_id: scan_manifest(
                self.sandbox.source_dir(s.rel), s.dir_id, self.clock.now
            )
            for s in self.specs
        }
        plan = build_plan(
            job_id=job_id,
            created_tick=self.clock.now,
            specs=self.specs,
            manifests=manifests,
            target_node_id=target_node_id,
            constraints=self.constraints,
            sandbox=self.sandbox,
        )
        job = MigrationJob(
            job_id=job_id,
            specs=list(self.specs),
            source_instance_id=source_instance_id,
            target_node_id=target_node_id,
            target_instance_id=target_instance_id or f"inst-{target_node_id}",
            created_tick=self.clock.now,
            plan=plan,
        )
        for s in self.specs:
            job.traffic[s.dir_id] = DirTraffic(s.dir_id)
        self.jobs[job_id] = job
        self.router.add_instance(
            job.target_instance_id, self.sandbox.live_link(target_node_id)
        )
        return plan, job

    def _make_executor(self) -> Executor:
        assert self.workload is not None
        return Executor(
            sandbox=self.sandbox,
            registry=self.registry,
            router=self.router,
            clock=self.clock,
            workload=self.workload,
            meter=self.meter,
        )

    def run(self, job_id: str) -> RunOutcome:
        job = self.jobs[job_id]
        # 计划在带宽/停机预算下不可行: 不硬跑, 直接登记延期(需更大窗口/带宽或改期)
        if job.plan is not None and not job.plan.feasible:
            record = DeferralRecord(
                job_id=job.job_id,
                at_tick=self.clock.now,
                phase=Phase.PLANNING.value,
                node_id=job.target_node_id,
                reason="维护计划在当前迁移带宽与停机预算下不可行: "
                + " | ".join(job.plan.notes),
                rounds_done=dict(job.rounds_done),
                reuse={},
                partial_parts_total=0,
            )
            job.deferrals.append(record)
            job.status = JobStatus.DEFERRED
            job.log(f"t{self.clock.now} 计划不可行 -> 维护延期: {record.reason}")
            return RunOutcome(completed=False, job=job, deferral=record)

        executor = self._make_executor()
        try:
            executor.run(job, job.plan)  # type: ignore[arg-type]
            return RunOutcome(completed=True, job=job)
        except TargetUnavailable as e:
            record = self._record_deferral(job, e)
            job.status = JobStatus.DEFERRED
            return RunOutcome(completed=False, job=job, deferral=record)

    def advance_to(self, tick: int) -> None:
        while self.clock.now < tick:
            self.clock.advance(1)

    # ------------------------------------------------------------------
    def reuse_snapshot(self, job: MigrationJob) -> dict:
        """中断点/恢复点的缓存可复用核算(按最新源哈希严格匹配)。"""
        manifests = {
            s.dir_id: scan_manifest(
                self.sandbox.source_dir(s.rel), s.dir_id, self.clock.now
            )
            for s in job.specs
        }
        node = self.registry.get(job.target_node_id)
        result = {}
        for s in job.specs:
            has_baseline = (
                s.kind == DirKind.INCREMENTAL
                and node is not None
                and s.dir_id in node.baseline
            )
            result[s.dir_id] = self.sandbox.reuse_breakdown(
                node_id=job.target_node_id,
                job_id=job.job_id,
                dir_id=s.dir_id,
                source_rel=s.rel,
                current_manifest=manifests[s.dir_id],
                has_baseline=has_baseline,
            )
        return result

    def _record_deferral(self, job: MigrationJob, err: TargetUnavailable) -> DeferralRecord:
        reuse = self.reuse_snapshot(job)
        parts = sum(r.partial_parts for r in reuse.values())
        record = DeferralRecord(
            job_id=job.job_id,
            at_tick=err.tick,
            phase=err.phase,
            node_id=err.node_id,
            reason=str(err),
            rounds_done=dict(job.rounds_done),
            reuse=reuse,
            partial_parts_total=parts,
        )
        job.deferrals.append(record)
        job.log(f"t{self.clock.now} 目标不可用 -> 维护延期: {err.reason}")
        return record

    def resume_same_node(self, job_id: str) -> RunOutcome:
        """同一目标节点重新注册后恢复: 磁盘暂存与温缓存都在, 哈希命中即复用。"""
        job = self.jobs[job_id]
        node = self.registry.require(job.target_node_id)
        if node.status.value != "registered":
            raise RuntimeError(
                f"目标节点 {job.target_node_id} 尚未重新注册, 不能恢复维护"
            )
        job.attempt += 1
        if job.deferrals:
            rec = job.deferrals[-1]
            rec.recovered_at_tick = self.clock.now
            rec.recovery_mode = "same_node_staging_reuse"
        executor = self._make_executor()
        executor.run(job, job.plan)  # type: ignore[arg-type]
        job.status = JobStatus.COMPLETED
        return RunOutcome(completed=True, job=job)

    def failover_to_node(
        self,
        job_id: str,
        new_node_id: str,
        baseline_from_source: Optional[dict[str, str]] = None,
    ) -> RunOutcome:
        """原目标永久不可用 -> 改派新节点。

        旧节点上的作业暂存不可达、不计入复用; 只有新节点自带的共享温缓存
        (baseline) 可以复用, 其余数据重新传输。
        """
        job = self.jobs[job_id]
        self.add_node(
            new_node_id,
            baseline_from_source=baseline_from_source,
            tick=self.clock.now,
        )
        old_node = job.target_node_id
        job.target_node_id = new_node_id
        job.target_instance_id = f"inst-{new_node_id}"
        self.router.add_instance(
            job.target_instance_id, self.sandbox.live_link(new_node_id)
        )
        job.attempt += 1
        # 旧节点的轮次进度与流量计量不能带到新节点
        job.rounds_done = {}
        job.traffic = {s.dir_id: DirTraffic(s.dir_id) for s in job.specs}
        if job.deferrals:
            rec = job.deferrals[-1]
            rec.recovered_at_tick = self.clock.now
            rec.recovery_mode = f"failover_{old_node}->{new_node_id}_baseline_only"
        executor = self._make_executor()
        executor.run(job, job.plan)  # type: ignore[arg-type]
        job.status = JobStatus.COMPLETED
        return RunOutcome(completed=True, job=job)

    # ------------------------------------------------------------------
    def verify_final_delivery(self, job: MigrationJob) -> list[str]:
        """切流后独立核验: 新实例 live 树与 RELEASE 元数据、源目录三方一致。"""
        import json

        problems: list[str] = []
        live = self.sandbox.live_link(job.target_node_id)
        meta_path = live / "RELEASE.json"
        if not meta_path.is_file():
            return [f"新实例挂载根缺少 RELEASE.json: {meta_path}"]
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        for spec in job.specs:
            root = live / spec.rel
            if spec.kind == DirKind.DISPOSABLE:
                if root.exists() and any(root.rglob("*")):
                    problems.append(f"{spec.dir_id}: 可丢弃目录应为空, 实际有内容")
                continue
            if not root.is_dir():
                problems.append(f"{spec.dir_id}: 新实例缺少目录 {spec.rel}")
                continue
            expected = meta["dirs"].get(spec.dir_id, {}).get("files", {})
            seen = set()
            for p in root.rglob("*"):
                if not p.is_file():
                    continue
                rel = p.relative_to(root).as_posix()
                seen.add(rel)
                rec = expected.get(rel)
                if rec is None:
                    problems.append(f"{spec.dir_id}/{rel}: 不在交付清单中")
                    continue
                if p.stat().st_size != rec["size"]:
                    problems.append(f"{spec.dir_id}/{rel}: 大小不一致")
                from .sandbox import sha256_file

                if sha256_file(p) != rec["sha256"]:
                    problems.append(f"{spec.dir_id}/{rel}: SHA-256 不一致")
            if seen != set(expected):
                problems.append(
                    f"{spec.dir_id}: 文件集合不一致(缺 {len(set(expected) - seen)})"
                )
            # 与仍冻结的源做一次跨树比对
            src_root = self.sandbox.source_dir(spec.rel)
            src_manifest = scan_manifest(src_root, spec.dir_id, self.clock.now)
            for rel, rec in src_manifest.files.items():
                got = expected.get(rel)
                if got is None or got["sha256"] != rec.sha256:
                    problems.append(f"{spec.dir_id}/{rel}: 与源最终状态不一致")
        return problems
