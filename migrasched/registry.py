"""目标节点注册中心与流量路由(切流闸门)。"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .model import NodeStatus
from .sandbox import Sandbox


@dataclass
class Node:
    node_id: str
    address: str
    root: Path
    status: NodeStatus = NodeStatus.REGISTERED
    registered_tick: int = 0
    deregistered_tick: Optional[int] = None
    # dir_id -> 节点本地温缓存/基线路径(INCREMENTAL 目录的复用来源)
    baseline: dict[str, Path] = field(default_factory=dict)
    history: list[str] = field(default_factory=list)

    def mark_deregistered(self, tick: int) -> None:
        self.status = NodeStatus.DEREGISTERED
        self.deregistered_tick = tick
        self.history.append(f"t{tick}: deregistered")

    def mark_registered(self, tick: int) -> None:
        self.status = NodeStatus.REGISTERED
        self.registered_tick = tick
        self.deregistered_tick = None
        self.history.append(f"t{tick}: registered")


class NodeRegistry:
    def __init__(self, sandbox: Sandbox):
        self.sandbox = sandbox
        self._nodes: dict[str, Node] = {}

    def register(
        self,
        node_id: str,
        address: str,
        tick: int,
        baseline_dirs: Optional[dict[str, str]] = None,
    ) -> Node:
        """注册(或重新注册)节点。

        baseline_dirs: ``{dir_id: 沙箱内基线目录名}``, 基线实体放在
        ``<node_root>/baseline/<dir_id>``; 调用方需先把温缓存内容放好。
        """
        root = self.sandbox.node_root(node_id)
        root.mkdir(parents=True, exist_ok=True)
        baseline: dict[str, Path] = {}
        for dir_id, _rel in (baseline_dirs or {}).items():
            bp = self.sandbox.baseline_dir(node_id, dir_id)
            if bp.exists():
                baseline[dir_id] = bp
        existing = self._nodes.get(node_id)
        if existing is not None:
            existing.root = root
            existing.baseline.update(baseline)
            existing.mark_registered(tick)
            return existing
        node = Node(
            node_id=node_id,
            address=address,
            root=root,
            registered_tick=tick,
            baseline=baseline,
            history=[f"t{tick}: registered"],
        )
        self._nodes[node_id] = node
        return node

    def deregister(self, node_id: str, tick: int) -> Node:
        node = self.require(node_id)
        node.mark_deregistered(tick)
        return node

    def require(self, node_id: str) -> Node:
        if node_id not in self._nodes:
            raise KeyError(f"未知节点: {node_id}")
        return self._nodes[node_id]

    def get(self, node_id: str) -> Optional[Node]:
        return self._nodes.get(node_id)

    def is_available(self, node_id: str) -> bool:
        node = self._nodes.get(node_id)
        return node is not None and node.status == NodeStatus.REGISTERED

    def registered_nodes(self) -> list[Node]:
        return [n for n in self._nodes.values() if n.status == NodeStatus.REGISTERED]


class CutoverBlocked(RuntimeError):
    """切流闸门未满足(目标未注册/校验未完成/存在半成品)。"""


class ServiceRouter:
    """模拟服务发现与流量入口: 切流是一次原子的路由指针切换。

    新实例在闸门通过前即使已 provision 也不承载流量;
    切流后请求才会被路由到新实例的挂载根(``live`` 符号链接)。
    """

    def __init__(self) -> None:
        self.instances: dict[str, Path] = {}
        self.serving_instance: Optional[str] = None
        self.cutover_history: list[tuple[int, str, str]] = []  # (tick, old, new)

    def add_instance(self, instance_id: str, root: Path) -> None:
        self.instances[instance_id] = root

    def current_root(self) -> Optional[Path]:
        if self.serving_instance is None:
            return None
        return self.instances[self.serving_instance]

    def cutover(self, new_instance_id: str, tick: int, *, gate_ok: bool) -> None:
        if not gate_ok:
            raise CutoverBlocked(
                f"切流被拦截: 实例 {new_instance_id} 的交付闸门未通过 "
                "(目标节点未注册或目录未完整校验)"
            )
        if new_instance_id not in self.instances:
            raise KeyError(f"未注册的实例: {new_instance_id}")
        old = self.serving_instance
        self.serving_instance = new_instance_id
        self.cutover_history.append((tick, old or "-", new_instance_id))

    def route_read(self, rel: str) -> Optional[Path]:
        """返回当前承载流量的实例上某个相对路径的真实文件路径(不做存在性保证)。"""
        root = self.current_root()
        if root is None:
            return None
        return root / rel
