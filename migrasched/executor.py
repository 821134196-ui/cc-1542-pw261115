"""迁移执行器: 驱动预拷贝轮次、停写终同步、校验、原子发布与切流。

两种同步模式(对应两种迁移做法的正确性边界):

* ``live`` 模式(提前拷贝轮次): 源仍在接受写入, 每轮按当前目录逐项同步;
  每个文件以“拷贝时刻读到的真实字节”流式计算哈希并落暂存, 内容若在
  拷贝期间又被重写, 下一轮会再次追平。此阶段只追求收敛, 不做跨轮硬校验。
* ``frozen`` 模式(停写后的终同步/集中搬): 源已冻结, 清单一次扫描即稳定,
  逐文件按清单 SHA-256 严格校验; 随后整树复核通过才允许发布。

安全要点:
  * 所有数据先写入 ``staging/.../<rel>.part``, 校验通过后才原子改名为正式
    文件; 半成品永远停留在暂存区, 绝不可能进入 live 挂载视图。
  * 切流前有硬闸门: 目标节点必须仍在注册中心为 REGISTERED、全量校验通过、
    暂存区无 .part、发布目录经符号链接原子切换。
  * 冻结窗口内一旦目标不可用, 异常向上传播前一定 ``unfreeze()`` 源工作负载,
    保证源实例不会被留在停写状态(停机时间受限的关键保护)。
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

from .clock import BandwidthMeter, Clock
from .model import (
    DirSpec,
    DirTraffic,
    FileRecord,
    JobStatus,
    Phase,
    Plan,
    Strategy,
    MigrationJob,
    Manifest,
)
from .registry import NodeRegistry, ServiceRouter
from .sandbox import (
    CHUNK,
    PART_SUFFIX,
    RELEASE_META,
    Sandbox,
    atomic_replace_file,
    atomic_rename_dir,
    atomic_switch_symlink,
    count_part_files,
    link_or_copy,
    scan_manifest,
    sha256_file,
)
from .workload import Workload


class TargetUnavailable(RuntimeError):
    """目标节点在迁移中途被注销/不可达。"""

    def __init__(self, node_id: str, tick: int, phase: str, reason: str):
        self.node_id = node_id
        self.tick = tick
        self.phase = phase
        self.reason = reason
        super().__init__(reason)


class IntegrityError(RuntimeError):
    pass


class Executor:
    def __init__(
        self,
        sandbox: Sandbox,
        registry: NodeRegistry,
        router: ServiceRouter,
        clock: Clock,
        workload: Workload,
        meter: BandwidthMeter,
    ):
        self.sandbox = sandbox
        self.registry = registry
        self.router = router
        self.clock = clock
        self.workload = workload
        self.meter = meter

    # ------------------------------------------------------------------
    def _ensure_target(self, job: MigrationJob, phase: str) -> None:
        if not self.registry.is_available(job.target_node_id):
            raise TargetUnavailable(
                node_id=job.target_node_id,
                tick=self.clock.now,
                phase=phase,
                reason=(
                    f"目标节点 {job.target_node_id} 于仿真 t={self.clock.now} "
                    f"注销/不可用(阶段 {phase}); 暂停迁移并延期, 不执行切流。"
                ),
            )

    def _pump_copy(
        self,
        job: MigrationJob,
        phase: str,
        src: Path,
        part: Path,
        expected_size: int | None,
    ) -> tuple[int, str]:
        """分块限速拷贝到 ``part``, 流式返回 (字节数, sha256)。

        带宽预算耗尽时推进时钟(工作负载可能产生新变更、外部事件可能注销节点),
        并在每个等待点检查目标可用性。
        """
        h = hashlib.sha256()
        written = 0
        with open(src, "rb") as fin, open(part, "wb") as fout:
            while True:
                allow = self.meter.remaining()
                if allow <= 0:
                    self.clock.advance()
                    self._ensure_target(job, phase)
                    allow = self.meter.remaining()
                chunk = fin.read(min(CHUNK, allow))
                if not chunk:
                    break
                fout.write(chunk)
                h.update(chunk)
                self.meter.consume(len(chunk))
                written += len(chunk)
                if expected_size is not None and written >= expected_size:
                    # 权威模式下按清单大小收束(正常文件不会多读)
                    break
            fout.flush()
        return written, h.hexdigest()

    # ------------------------------------------------------------------
    def _try_reuse_local(
        self,
        spec: DirSpec,
        rec: FileRecord,
        dst: Path,
        node,
    ) -> bool:
        """暂存已有同哈希文件 -> True; 或温缓存命中 -> 硬链接复用 -> True。"""
        if dst.is_file() and dst.stat().st_size == rec.size:
            if sha256_file(dst) == rec.sha256:
                return True
        if spec.kind.value == "incremental":
            baseline_root = node.baseline.get(spec.dir_id)
            if baseline_root is not None:
                cand = baseline_root / rec.rel
                if cand.is_file() and cand.stat().st_size == rec.size:
                    if sha256_file(cand) == rec.sha256:
                        link_or_copy(cand, dst)
                        return True
        return False

    def _transfer_authoritative(
        self,
        job: MigrationJob,
        spec: DirSpec,
        rec: FileRecord,
        dst: Path,
        traffic: DirTraffic,
        phase: str,
    ) -> None:
        """冻结后的权威传输: 严格按清单哈希校验, 不符即失败(阻断发布)。"""
        part = Path(str(dst) + PART_SUFFIX)
        self._ensure_target(job, phase)
        written, digest = self._pump_copy(
            job, phase, self.sandbox.source_dir(spec.rel) / rec.rel, part, rec.size
        )
        if written != rec.size or digest != rec.sha256:
            part.unlink(missing_ok=True)
            raise IntegrityError(
                f"{spec.dir_id}/{rec.rel} 权威校验失败: "
                f"size {written}!={rec.size} 或 sha {digest[:12]}!={rec.sha256[:12]}"
            )
        atomic_replace_file(part, dst)
        traffic.transferred_files += 1
        traffic.transferred_bytes += rec.size
        traffic.copy_events += 1
        job.log(
            f"t{self.clock.now} {phase} {spec.dir_id}/{rec.rel} "
            f"传输 {rec.size}B(累计 {traffic.transferred_bytes}B)"
        )

    def _sync_live_pass(
        self, job: MigrationJob, spec: DirSpec, phase: str
    ) -> Manifest:
        """预拷贝迭代轮: 对当前目录逐项追平, 容忍轮内新写入(下轮收敛)。"""
        src_root = self.sandbox.source_dir(spec.rel)
        stage_root = self.sandbox.staging_dir(job.target_node_id, job.job_id, spec.dir_id)
        stage_root.mkdir(parents=True, exist_ok=True)
        node = self.registry.require(job.target_node_id)
        traffic = job.traffic.setdefault(spec.dir_id, DirTraffic(spec.dir_id))

        names = sorted(
            p.name for p in src_root.iterdir()
            if p.is_file() and not p.name.endswith(PART_SUFFIX)
        ) if src_root.exists() else []
        delivered: dict[str, FileRecord] = {}
        for name in names:
            src = src_root / name
            dst = stage_root / name
            # 以拷贝时刻的源字节为准(实时哈希)
            size = src.stat().st_size
            src_hash = sha256_file(src)
            rec = FileRecord(rel=name, size=size, sha256=src_hash)

            # 暂存已有同哈希文件(更早轮次)或温缓存命中 -> 零链路流量复用
            if self._try_reuse_local(spec, rec, dst, node):
                delivered[name] = rec
                continue

            part = Path(str(dst) + PART_SUFFIX)
            written, digest = self._pump_copy(job, phase, src, part, None)
            if written != size or digest != src_hash:
                # 拷贝期间源文件被重写导致读到混合内容: 留待下一轮, 本轮不发布
                part.unlink(missing_ok=True)
                job.log(f"t{self.clock.now} {spec.dir_id}/{name} 轮内变更, 下轮追平")
                continue
            atomic_replace_file(part, dst)
            traffic.transferred_files += 1
            traffic.transferred_bytes += size
            traffic.copy_events += 1
            delivered[name] = FileRecord(rel=name, size=size, sha256=digest)
            job.log(
                f"t{self.clock.now} {phase} {spec.dir_id}/{name} "
                f"预拷贝传输 {size}B(累计 {traffic.transferred_bytes}B)"
            )
        return Manifest(dir_id=spec.dir_id, tick=self.clock.now, files=delivered)

    def _sync_frozen_pass(
        self, job: MigrationJob, spec: DirSpec, phase: str
    ) -> Manifest:
        """停写后的权威同步: 扫描一次稳定清单并严格落实。"""
        src_root = self.sandbox.source_dir(spec.rel)
        stage_root = self.sandbox.staging_dir(job.target_node_id, job.job_id, spec.dir_id)
        stage_root.mkdir(parents=True, exist_ok=True)
        node = self.registry.require(job.target_node_id)
        traffic = job.traffic.setdefault(spec.dir_id, DirTraffic(spec.dir_id))

        manifest = scan_manifest(src_root, spec.dir_id, self.clock.now)
        for rec in sorted(manifest.files.values(), key=lambda r: r.rel):
            dst = stage_root / rec.rel
            if self._try_reuse_local(spec, rec, dst, node):
                continue
            self._transfer_authoritative(job, spec, rec, dst, traffic, phase)
        return manifest

    # ------------------------------------------------------------------
    def _verify_tree(self, stage_root: Path, manifest: Manifest) -> None:
        if count_part_files(stage_root) > 0:
            parts = [p for p in stage_root.rglob(f"*{PART_SUFFIX}") if p.is_file()]
            raise IntegrityError(
                f"暂存目录仍有 {len(parts)} 个未完成 .part, 拒绝发布: "
                + ", ".join(str(p.relative_to(stage_root)) for p in parts[:5])
            )
        actual = scan_manifest(stage_root, manifest.dir_id, self.clock.now)
        if set(actual.files) != set(manifest.files):
            missing = set(manifest.files) - set(actual.files)
            extra = set(actual.files) - set(manifest.files)
            raise IntegrityError(
                f"{manifest.dir_id} 文件集合不一致: 缺 {len(missing)} 多 {len(extra)}"
            )
        for rel, rec in manifest.files.items():
            got = actual.files[rel]
            if got.size != rec.size or got.sha256 != rec.sha256:
                raise IntegrityError(f"{manifest.dir_id}/{rel} 哈希校验不一致")

    def _publish_and_cutover(
        self, job: MigrationJob, plan: Plan, final_manifests: dict[str, Manifest]
    ) -> None:
        node_id = job.target_node_id
        self._ensure_target(job, Phase.PUBLISH.value)
        release_root = self.sandbox.releases_dir(node_id, job.release_id)  # type: ignore[arg-type]
        release_root.mkdir(parents=True, exist_ok=True)
        meta_dirs: dict[str, dict] = {}

        for dp in plan.dir_plans:
            spec = dp.spec
            target_dir = release_root / spec.rel
            if dp.strategy == Strategy.SKIP:
                # 可丢弃目录: 新实例拿到一个全新的空目录
                target_dir.mkdir(parents=True, exist_ok=True)
                continue
            stage = self.sandbox.staging_dir(node_id, job.job_id, spec.dir_id)
            if not stage.exists():
                raise IntegrityError(f"缺少暂存目录: {stage}")
            atomic_rename_dir(stage, target_dir)
            manifest = final_manifests[spec.dir_id]
            meta_dirs[spec.dir_id] = {
                "rel": spec.rel,
                "strategy": dp.strategy.value,
                "files": {
                    r.rel: {"size": r.size, "sha256": r.sha256}
                    for r in sorted(manifest.files.values(), key=lambda r: r.rel)
                },
            }
            job.log(f"t{self.clock.now} 发布目录 {spec.rel} -> {target_dir}")

        meta = {
            "job_id": job.job_id,
            "release_id": job.release_id,
            "attempt": job.attempt,
            "tick": self.clock.now,
            "dirs": meta_dirs,
        }
        (release_root / RELEASE_META).write_text(
            json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
        )

        # 切流硬闸门: 节点仍注册 + 发布元数据已落盘, 然后原子切换 live 符号链接
        self._ensure_target(job, Phase.CUTOVER.value)
        live_link = self.sandbox.live_link(node_id)
        atomic_switch_symlink(live_link, release_root)
        job.log(f"t{self.clock.now} 原子切换 {live_link} -> {release_root}")

        self.router.add_instance(job.target_instance_id, live_link)
        self.router.cutover(job.target_instance_id, self.clock.now, gate_ok=True)
        job.log(f"t{self.clock.now} 流量切到新实例 {job.target_instance_id}")

    # ------------------------------------------------------------------
    def run(self, job: MigrationJob, plan: Plan) -> None:
        self._ensure_target(job, Phase.INIT.value)
        job.status = JobStatus.RUNNING
        # 每次(重)执行按当前 attempt 确定发布号; 暂存路径只按 job_id, 可跨恢复复用
        job.release_id = f"{job.job_id}-att{job.attempt}"
        job.log(
            f"作业 {job.job_id} 启动(attempt={job.attempt}, target={job.target_node_id}, "
            f"t={self.clock.now})"
        )

        # 阶段一: 提前拷贝(仅 PRE_COPY 目录, 每目录多轮迭代追平)
        for dp in plan.dir_plans:
            if dp.strategy != Strategy.PRE_COPY:
                continue
            spec = dp.spec
            done = job.rounds_done.get(spec.dir_id, 0)
            for round_no in range(done + 1, dp.rounds + 1):
                job.log(
                    f"[{spec.dir_id}] 预拷贝第 {round_no}/{dp.rounds} 轮开始 "
                    f"(t={self.clock.now})"
                )
                self._sync_live_pass(job, spec, Phase.PRE_COPY.value)
                job.rounds_done[spec.dir_id] = round_no
                job.log(
                    f"[{spec.dir_id}] 预拷贝第 {round_no} 轮完成 "
                    f"(t={self.clock.now}, 累计传输 "
                    f"{job.traffic[spec.dir_id].transferred_bytes}B)"
                )

        # 阶段二: 全局停写, 冻结窗口内做权威终同步( PRE 的最后增量 / COLD 的集中搬 )
        job.freeze_started_tick = self.clock.now
        self.workload.freeze()
        final_manifests: dict[str, Manifest] = {}
        try:
            for dp in plan.dir_plans:
                if dp.strategy == Strategy.SKIP:
                    continue
                final_manifests[dp.spec.dir_id] = self._sync_frozen_pass(
                    job, dp.spec, Phase.FINAL_SYNC.value
                )

            # 阶段三: 整树全量哈希复核(真实重算)
            for dp in plan.dir_plans:
                if dp.strategy == Strategy.SKIP:
                    continue
                stage = self.sandbox.staging_dir(
                    job.target_node_id, job.job_id, dp.spec.dir_id
                )
                self._verify_tree(stage, final_manifests[dp.spec.dir_id])
                job.log(f"[{dp.spec.dir_id}] 交付前全量校验通过")

            job.freeze_ended_tick = self.clock.now

            # 阶段四: 原子发布 + 闸门切流
            self._publish_and_cutover(job, plan, final_manifests)
        except TargetUnavailable:
            # 关键: 无论中断发生在终同步还是切流前, 都要恢复源写入
            self.workload.unfreeze()
            raise
        except Exception:
            self.workload.unfreeze()
            raise

        job.completed_tick = self.clock.now
        job.status = JobStatus.COMPLETED
        job.log(f"作业 {job.job_id} 完成于 t={job.completed_tick}")
