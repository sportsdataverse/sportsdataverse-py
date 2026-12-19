"""Optional pytest plugin for measuring xdist load without changing test selection."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import pytest


class WorkerTiming:
    """Aggregate each worker's setup, call and teardown durations on the controller."""

    def __init__(self) -> None:
        self.seconds: dict[str, float] = defaultdict(float)
        self.calls: dict[str, int] = defaultdict(int)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        worker = getattr(report, "worker_id", "local")
        self.seconds[worker] += report.duration
        if report.when == "call":
            self.calls[worker] += 1

    def pytest_terminal_summary(self, terminalreporter: Any) -> None:
        terminalreporter.section("worker time in test phases (setup + call + teardown)")
        for worker in sorted(self.seconds):
            terminalreporter.write_line(f"{worker}  {self.seconds[worker]:.2f}s  {self.calls[worker]} calls")


def pytest_configure(config: pytest.Config) -> None:
    if not hasattr(config, "workerinput"):
        config.pluginmanager.register(WorkerTiming())
