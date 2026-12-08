"""核心数据模型: 目录分类、迁移策略、作业、计划、事件与核验记录。"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Optional


MIB = 1024 * 1024


class DirKind(str, enum.Enum):
    """目录的可迁移性分类。"""

    DISPOSABLE = "disposable"      # 可丢弃: 临时/缓存类, 不搬运, 新实例重建空目录
    FULL = "full"                  # 须完整搬运: 持久状态, 全量校验迁移
    INCREMENTAL = "incremental"    # 只需搬增量: 目标已有温缓存/基线, 按哈希差量同步


class Strategy(str, enum.Enum):
    """迁移做法。"""

    SKIP = "skip"                  # 不搬迁(可丢弃目录)
    PRE_COPY = "pre_copy"          # 提前拷贝 + 短暂停写(多轮迭代, 压缩冻结增量)
    COLD = "cold_copy"            # 停写后集中搬(先冻结, 再一次性全量/差量)


class JobStatus(str, enum.Enum):
    PLANNED = "planned"
    RUNNING = "running"
    DEFERRED = "deferred"          # 目标不可用等原因, 维护安排延期
    COMPLETED = "completed"
    FAILED = "failed"


class NodeStatus(str, enum.Enum):
    REGISTERED = "registered"
    DEREGISTERED = "deregistered"


class Phase(str, enum.Enum):
    INIT = "init"
    PLANNING = "planning"
    PRE_COPY = "pre_copy"
    FREEZE = "freeze"
    FINAL_SYNC = "final_sync"
    VERIFY = "verify"
    PUBLISH = "publish"
    CUTOVER = "cutover"
    DONE = "done"


@dataclass(frozen=True)
class DirSpec:
    """一个受维护的目录(容器实例内的挂载目录)。

    rel 是相对于实例根的路径, 例如 ``data/orders``;
    size_bytes/file_count 用于播种真实文件;
    churn_bps 是监控测得的“每仿真 tick 重写字节数”(变更速度)。
    """

    dir_id: str
    rel: str
    kind: DirKind
    size_bytes: int
    file_count: int
    churn_bps: int = 0
    label: str = ""

    @property
    def churn_mib_per_tick(self) -> float:
        return self.churn_bps / MIB


@dataclass(frozen=True)
class FileRecord:
    rel: str
    size: int
    sha256: str


@dataclass
class Manifest:
    """某一时刻目录内全部文件的哈希清单(迁移与校验的唯一事实来源)。"""

    dir_id: str
    tick: int
    files: dict[str, FileRecord] = field(default_factory=dict)

    def total_bytes(self) -> int:
        return sum(f.size for f in self.files.values())

    def digest(self) -> str:
        import hashlib

        h = hashlib.sha256()
        for rel in sorted(self.files):
            rec = self.files[rel]
            h.update(f"{rel}\t{rec.size}\t{rec.sha256}\n".encode())
        return h.hexdigest()


@dataclass
class DirPlan:
    """单个目录的分派结果与停机预估。"""

    spec: DirSpec
    strategy: Strategy
    baseline_reuse_files: int = 0
    baseline_reuse_bytes: int = 0
    cold_frozen_bytes: int = 0       # COLD 做法下冻结窗口内要传的字节
    precopy_frozen_estimate: int = 0  # PRE_COPY 末轮冻结增量的预估字节
    predicted_freeze_ticks: float = 0.0
    rounds: int = 0
    reason: str = ""


@dataclass
class Constraints:
    """迁移带宽与停机时间两类硬约束。

    仿真中 1 tick = 1 个时间单位(可理解为 1 秒)。
    """

    bandwidth_bps: int = 4 * MIB          # 迁移链路共享带宽 (字节/tick)
    downtime_budget_ticks: int = 8         # 允许的写冻结总时长预算
    overhead_ticks: int = 2               # 校验+原子切换固定开销
    precopy_rounds: int = 3               # 预拷贝轮数
    fast_churn_bps: int = 1 * MIB         # 变更速度阈值: 超过即“频繁重写”


@dataclass
class Plan:
    job_id: str
    target_node_id: str
    created_tick: int
    constraints: Constraints
    dir_plans: list[DirPlan]
    predicted_downtime_ticks: float
    feasible: bool
    notes: list[str] = field(default_factory=list)

    def dir_plan(self, dir_id: str) -> DirPlan:
        for dp in self.dir_plans:
            if dp.spec.dir_id == dir_id:
                return dp
        raise KeyError(dir_id)


@dataclass
class SimEvent:
    """按仿真时钟触发的外部事件(如中途注销/重新注册目标节点)。"""

    at_tick: int
    kind: str  # "deregister" | "register"
    node_id: str
    fired: bool = False


@dataclass
class DirTraffic:
    """单个目录在整个作业中的实际迁移计量(累计, 含多轮重传)。"""

    dir_id: str
    transferred_files: int = 0
    transferred_bytes: int = 0
    copy_events: int = 0


@dataclass
class ReuseBreakdown:
    """某一时刻(通常是中断点)可复用缓存的核算结果。

    按“恢复时与最新源清单哈希一致”严格计算, 不做乐观估计。
    """

    dir_id: str
    source_bytes: int
    source_files: int
    staging_reuse_files: int = 0   # 已在目标暂存区、此前轮次传完并校验过的文件
    staging_reuse_bytes: int = 0
    baseline_reuse_files: int = 0  # 目标节点温缓存/基线中未变化的文件
    baseline_reuse_bytes: int = 0
    delta_bytes: int = 0           # 恢复后仍需过链路的字节
    partial_parts: int = 0         # 暂存区里未完成的 .part(绝不可发布)

    @property
    def reusable_bytes(self) -> int:
        return self.staging_reuse_bytes + self.baseline_reuse_bytes

    @property
    def reusable_files(self) -> int:
        return self.staging_reuse_files + self.baseline_reuse_files


@dataclass
class DeferralRecord:
    """一次中途注销导致的延期记录。"""

    job_id: str
    at_tick: int
    phase: str
    node_id: str
    reason: str
    rounds_done: dict[str, int]
    reuse: dict[str, ReuseBreakdown]
    partial_parts_total: int
    recovered_at_tick: Optional[int] = None
    recovery_mode: Optional[str] = None
    postponement_ticks: Optional[int] = None


@dataclass
class MigrationJob:
    job_id: str
    specs: list[DirSpec]
    source_instance_id: str
    target_node_id: str
    target_instance_id: str
    created_tick: int = 0
    plan: Optional[Plan] = None
    status: JobStatus = JobStatus.PLANNED
    attempt: int = 1
    rounds_done: dict[str, int] = field(default_factory=dict)
    traffic: dict[str, DirTraffic] = field(default_factory=dict)
    freeze_started_tick: Optional[int] = None
    freeze_ended_tick: Optional[int] = None
    completed_tick: Optional[int] = None
    release_id: Optional[str] = None
    deferrals: list[DeferralRecord] = field(default_factory=list)
    timeline: list[str] = field(default_factory=list)

    def log(self, msg: str) -> None:
        self.timeline.append(msg)
