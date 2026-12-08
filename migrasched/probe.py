"""新实例侧原子性探针: 逐 tick 采样新实例挂载根, 证明读者永远看不到半份目录。"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from .sandbox import RELEASE_META, sha256_file


@dataclass
class ProbeSample:
    tick: int
    state: str          # not_mounted | complete | INCOMPLETE
    problems: int
    files_checked: int


class AtomicityProbe:
    """挂到 Clock 上, 每个 tick 在时钟监听器之后采样目标节点的 live 视图。

    迁移期间 live 符号链接尚不存在(流量也仍在旧实例); 发布后 live 经
    原子 rename 一次性指向完整 release, 探针按 RELEASE.json 逐文件校验。
    """

    def __init__(self, sandbox, node_id: str):
        self.sandbox = sandbox
        self.node_id = node_id
        self.samples: list[ProbeSample] = []

    @property
    def live(self) -> Path:
        return self.sandbox.live_link(self.node_id)

    def observe(self, tick: int | None = None) -> ProbeSample:
        tick = tick if tick is not None else -1
        live = self.live
        if not live.is_symlink() and not live.exists():
            sample = ProbeSample(tick=tick, state="not_mounted", problems=0, files_checked=0)
            self.samples.append(sample)
            return sample

        meta_path = live / RELEASE_META
        expected: dict[str, dict] = {}
        if meta_path.is_file():
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            for d in meta.get("dirs", {}).values():
                for frel, rec in d.get("files", {}).items():
                    expected[f"{d['rel']}/{frel}"] = rec

        problems = 0
        checked = 0
        for p in live.rglob("*"):
            if not p.is_file() or p.name == RELEASE_META:
                continue
            if p.name.endswith(".part"):
                problems += 1
                continue
            checked += 1
            rel = p.relative_to(live).as_posix()
            rec = expected.get(rel)
            if rec is None:
                problems += 1
                continue
            if p.stat().st_size != rec["size"] or sha256_file(p) != rec["sha256"]:
                problems += 1

        state = "complete" if problems == 0 else "INCOMPLETE"
        sample = ProbeSample(tick=tick, state=state, problems=problems, files_checked=checked)
        self.samples.append(sample)
        return sample

    def attach(self, clock) -> "AtomicityProbe":
        clock.on_tick(lambda t: self.observe(t))
        return self

    def assert_never_half(self) -> None:
        bad = [s for s in self.samples if s.state == "INCOMPLETE" or s.problems > 0]
        if bad:
            raise AssertionError(
                f"探针在 {len(bad)} 个采样点看到不完整目录: "
                + ", ".join(f"t{s.tick}:{s.state}({s.problems})" for s in bad[:10])
            )

    def summary(self) -> dict:
        mounted = [s for s in self.samples if s.state != "not_mounted"]
        return {
            "samples": len(self.samples),
            "not_mounted": sum(1 for s in self.samples if s.state == "not_mounted"),
            "complete_samples": len(mounted),
            "incomplete_samples": sum(1 for s in self.samples if s.state == "INCOMPLETE"),
            "max_files_checked": max((s.files_checked for s in self.samples), default=0),
        }
