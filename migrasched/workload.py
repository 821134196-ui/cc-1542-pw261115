"""频繁重写工作负载: 在真实源目录上按 tick 重写文件。

重写内容由 (目录, 文件序号, tick) 派生, 因此每次重写都会产生新的 SHA-256,
迁移引擎必须靠清单发现脏文件; 同时写入是真实磁盘 I/O, 拷贝/校验面对的是真数据。
"""
from __future__ import annotations

import random
from pathlib import Path

from .model import DirSpec


class Workload:
    def __init__(self, sandbox, specs: list[DirSpec], seed: int = 20261208):
        self.sandbox = sandbox
        self.specs = specs
        self.rng = random.Random(seed)
        self.frozen = False
        self.total_rewritten_bytes = 0
        self.tick_log: list[tuple[int, str, int, int]] = []  # (tick, dir_id, bytes, files)

    def _payload(self, dir_id: str, file_idx: int, generation: int, size: int) -> bytes:
        seed = (hash((dir_id, file_idx)) ^ (generation * 0x9E3779B1)) & 0xFFFFFFFF
        r = random.Random(seed)
        block = r.randbytes(4096)
        reps = size // len(block) + 1
        return (block * reps)[:size]

    @staticmethod
    def _distribute(total: int, count: int) -> list[int]:
        """把 total 字节尽量均分到 count 个文件(余数分给前几个)。"""
        base, rem = divmod(total, count)
        return [base + (1 if i < rem else 0) for i in range(count)]

    def seed(self) -> None:
        """按规格播种初始文件(第 0 代内容)。"""
        for spec in self.specs:
            d = self.sandbox.source_dir(spec.rel)
            d.mkdir(parents=True, exist_ok=True)
            for i, size in enumerate(self._distribute(spec.size_bytes, spec.file_count)):
                p = d / f"f{i:04d}.dat"
                p.write_bytes(self._payload(spec.dir_id, i, 0, size))

    def freeze(self) -> None:
        """停写: 此后 tick 不再产生任何写入(进入停机窗口)。"""
        self.frozen = True

    def unfreeze(self) -> None:
        """恢复写入(中断/失败时必须调用, 避免源实例被长时间挂起)。"""
        self.frozen = False

    def tick(self, now: int) -> None:
        if self.frozen:
            return
        for spec in self.specs:
            if spec.churn_bps <= 0:
                continue
            d = self.sandbox.source_dir(spec.rel)
            files = sorted(p for p in d.iterdir() if p.is_file() and not p.name.endswith(".part"))
            if not files:
                continue
            order = list(range(len(files)))
            self.rng.shuffle(order)
            budget = spec.churn_bps
            done_bytes = 0
            done_files = 0
            for i in order:
                if done_bytes >= budget:
                    break
                p: Path = files[i]
                size = p.stat().st_size
                p.write_bytes(self._payload(spec.dir_id, i, now * 100003 + i, size))
                done_bytes += size
                done_files += 1
            self.total_rewritten_bytes += done_bytes
            self.tick_log.append((now, spec.dir_id, done_bytes, done_files))
