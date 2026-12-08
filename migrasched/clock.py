"""离散仿真时钟与带宽令牌桶。"""
from __future__ import annotations

from typing import Callable


class Clock:
    """整数 tick 时钟; advance 时按注册顺序触发监听器。"""

    def __init__(self, start: int = 0):
        self.now = start
        self._listeners: list[Callable[[int], None]] = []

    def on_tick(self, fn: Callable[[int], None]) -> None:
        self._listeners.append(fn)

    def advance(self, ticks: int = 1) -> int:
        for _ in range(ticks):
            self.now += 1
            for fn in list(self._listeners):
                fn(self.now)
        return self.now


class BandwidthMeter:
    """每个 tick 给出 ``bps`` 字节的传输预算(作业内所有目录共享一条链路)。"""

    def __init__(self, bps: int):
        self.bps = bps
        self.tick = 0
        self.used = 0
        self.total_consumed = 0

    def on_tick(self, tick: int) -> None:
        self.tick = tick
        self.used = 0

    def remaining(self) -> int:
        return max(0, self.bps - self.used)

    def consume(self, n: int) -> None:
        self.used += n
        self.total_consumed += n
