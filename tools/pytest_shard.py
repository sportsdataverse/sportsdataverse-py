"""Pytest plugin that runs one shard of the suite, and the check that the shards add up to all of it.

Usage: pytest -p tools.pytest_shard --shard 1/4 --shard-report=shard-1.json, then
python tools/pytest_shard.py --ignore tests/codegen shard-*.json. The check fails when a test file ran in no
shard or in two, or a shard ran fewer tests than it selected. tools/pytest_shard_seconds.json only balances the
shards: a file it leaves out still runs. Refresh it from the reports of one run with --write-seconds.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:  # the check runs on a bare Python, without pytest
    import pytest

ROOT = Path(__file__).resolve().parents[1]
SECONDS = Path(__file__).with_name("pytest_shard_seconds.json")
# Files quicker than this are not listed; each counts as DEFAULT_SECONDS.
LISTED_FROM = 5.0
DEFAULT_SECONDS = 1.0


def test_files(ignore: Iterable[str] = (), root: Path = ROOT) -> list[str]:
    """Every file under tests/ that pytest collects by default, as repository paths."""
    ignored = tuple(f"{path.rstrip('/')}/" for path in ignore)
    names = {
        p.relative_to(root).as_posix()
        for pattern in ("test_*.py", "*_test.py")
        for p in (root / "tests").rglob(pattern)
    }
    return sorted(name for name in names if not f"{name}/".startswith(ignored))


def assign(files: Iterable[str], count: int, seconds: Mapping[str, float]) -> dict[str, int]:
    """Give each file one shard (1 to count): the slowest file first, always to the emptiest shard."""
    load = [0.0] * count
    shards = {}
    for name in sorted(set(files), key=lambda f: (-seconds.get(f, DEFAULT_SECONDS), f)):
        index = load.index(min(load))
        load[index] += seconds.get(name, DEFAULT_SECONDS)
        shards[name] = index + 1
    return shards


def parse_shard(text: str) -> tuple[int, int]:
    try:
        index, count = (int(part) for part in text.split("/"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"--shard wants I/N, for example 2/4, not {text!r}") from None
    if not 1 <= index <= count:
        raise argparse.ArgumentTypeError(f"--shard {text}: the shard number runs from 1 to {count}")
    return index, count


def pytest_addoption(parser: pytest.Parser) -> None:
    group = parser.getgroup("shard")
    group.addoption("--shard", type=parse_shard, help="run shard I of N, for example 2/4")
    # Pass it as --shard-report=FILE: as two words, pytest takes a FILE that exists for a test path.
    group.addoption("--shard-report", help="write the collected files, with their tests and seconds, to this JSON file")


class Shard:
    """Leaves out the other shards' files and records what was really collected and run."""

    def __init__(self, config: pytest.Config) -> None:
        self.root = config.rootpath
        shard: tuple[int, int] = config.getoption("shard") or (1, 1)
        self.index, self.count = shard
        self.report = config.getoption("shard_report")
        ignore = [Path(p).resolve().relative_to(self.root).as_posix() for p in config.getoption("ignore") or ()]
        self.known = set(test_files(ignore, self.root))
        self.shards = assign(self.known, self.count, json.loads(SECONDS.read_text()) if SECONDS.exists() else {})
        self.collected: set[str] = set()
        self.selected = 0
        self.tests: dict[str, int] = defaultdict(int)
        self.seconds: dict[str, float] = defaultdict(float)

    def _name(self, path: Path) -> str | None:
        try:
            name = path.relative_to(self.root).as_posix()
        except ValueError:
            return None
        return name if name in self.known else None

    def pytest_ignore_collect(self, collection_path: Path) -> bool | None:
        name = self._name(collection_path)
        return True if name and self.shards[name] != self.index else None

    def pytest_collect_file(self, file_path: Path) -> None:
        name = self._name(file_path)
        if name:
            self.collected.add(name)

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        self.selected = len(session.items)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        name = report.nodeid.partition("::")[0]
        self.seconds[name] += report.duration
        if report.when == "setup":  # once for every test, a skipped one included
            self.tests[name] += 1

    def pytest_testnodedown(self, node: Any) -> None:
        sent = getattr(node, "workeroutput", {})
        self.collected |= set(sent.get("shard_files", ()))
        self.selected = max(self.selected, sent.get("shard_selected", 0))  # every worker selects the same tests

    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        if hasattr(session.config, "workeroutput"):
            session.config.workeroutput |= {"shard_files": sorted(self.collected), "shard_selected": self.selected}
        elif self.report:
            files = {f: {"tests": self.tests[f], "seconds": round(self.seconds[f], 2)} for f in sorted(self.collected)}
            report = {"shard": [self.index, self.count], "selected": self.selected, "files": files}
            Path(self.report).write_text(json.dumps(report, indent=1))


def pytest_configure(config: pytest.Config) -> None:
    if config.getoption("shard") or config.getoption("shard_report"):
        config.pluginmanager.register(Shard(config))


def problems(reports: list[dict[str, Any]], expected: Iterable[str]) -> list[str]:
    """What keeps these reports from being one whole run; empty when every test ran in exactly one shard."""
    found = []
    counts = {report["shard"][1] for report in reports}
    indexes = sorted(report["shard"][0] for report in reports)
    if len(counts) != 1 or indexes != list(range(1, max(counts) + 1)):
        found.append(f"the reports are shards {indexes} of {sorted(counts)}, not one complete set")
    ran: dict[str, list[int]] = defaultdict(list)
    for report in reports:
        tests = sum(row["tests"] for row in report["files"].values())
        if tests != report["selected"]:
            found.append(f"shard {report['shard'][0]} ran {tests} of the {report['selected']} tests it selected")
        for name in report["files"]:
            ran[name].append(report["shard"][0])
    found += [f"{name} ran in no shard" for name in sorted(set(expected) - set(ran))]
    found += [f"{name} ran in shards {shards}" for name, shards in sorted(ran.items()) if len(shards) > 1]
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports", nargs="+", type=Path)
    parser.add_argument("--ignore", action="append", default=[], help="a folder the shards ignored too")
    parser.add_argument("--write-seconds", action="store_true", help=f"rewrite {SECONDS.name} from these reports")
    args = parser.parse_args(argv)
    reports = [json.loads(path.read_text()) for path in args.reports]
    print("| Shard | Files | Tests | Test seconds |\n|---|---|---|---|")
    for report in sorted(reports, key=lambda r: r["shard"]):
        rows = report["files"].values()
        print(
            f"| {report['shard'][0]} | {len(rows)} | {sum(r['tests'] for r in rows)} | {sum(r['seconds'] for r in rows):.0f} |"
        )
    rows = [row for report in reports for row in report["files"].values()]
    print(f"| All | {len(rows)} | {sum(r['tests'] for r in rows)} | {sum(r['seconds'] for r in rows):.0f} |")
    found = problems(reports, test_files(args.ignore))
    for line in found:
        print(line, file=sys.stderr)
    if args.write_seconds and not found:
        seconds = {n: round(r["seconds"], 1) for rep in reports for n, r in rep["files"].items()}
        slow = {name: value for name, value in sorted(seconds.items()) if value >= LISTED_FROM}
        SECONDS.write_text(json.dumps(slow, indent=1) + "\n")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
