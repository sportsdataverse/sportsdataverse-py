"""Record the split live suite without logging parameters or response bodies.

Loaded only by the scheduled pytest commands. Node hashes permit a set
comparison with a local collection on the same revision. An absent inventory
cannot certify a job, even when part of its log survives.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Generator
    from http.client import HTTPResponse

    import pytest


def is_live(item: pytest.Item) -> bool:
    """Use the shared skipif metadata, independent of reason text or opt-in value."""
    return any(mark.kwargs.get("sdv_live") is True for mark in item.iter_markers("skipif"))


class Inventory:
    def __init__(self, lane: str) -> None:
        self.lane = lane
        self.selected: list[str] = []
        self.outcomes: dict[str, str] = {}
        self.live_ids: list[str] | None = None
        self.response_ids: set[str] = set()

    @staticmethod
    def identity(nodeid: str) -> str:
        return hashlib.sha256(nodeid.encode()).hexdigest()

    def pytest_collection_finish(self, session: pytest.Session) -> None:
        import pytest

        misplaced = [
            item
            for item in session.items
            if self.lane != "reference" and item.nodeid.startswith("tests/mlb/") != (self.lane == "mlb")
        ]
        if misplaced:
            raise pytest.UsageError(f"{len(misplaced)} tests outside {self.lane} partition")
        self.selected = [self.identity(item.nodeid) for item in session.items]
        # Scheduled partitions also execute offline tests. Keep the opt-in marker
        # separate from the lane so a capture replay cannot stand in for a live test.
        self.live_ids = [digest for item, digest in zip(session.items, self.selected, strict=True) if is_live(item)]
        if len(self.selected) != len(set(self.selected)):
            raise pytest.UsageError("Duplicate live test IDs")

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        node = self.identity(report.nodeid)
        if report.failed:
            self.outcomes[node] = "failed"
        elif report.skipped:
            self.outcomes.setdefault(node, "skipped")
        elif report.when == "call":
            self.outcomes.setdefault(node, "passed")

    def pytest_runtest_logfinish(self, nodeid: str) -> None:
        """Flush hashed progress to the scheduled log even if sessionfinish never runs."""
        node = self.identity(nodeid)
        count = len(self.outcomes)
        if self.lane == "reference" or node not in self.outcomes:
            return
        if count in (1, len(self.selected)) or count % 100 == 0 or self.outcomes[node] == "failed":
            print(
                f"\nlive-progress lane={self.lane} run={os.getenv('GITHUB_RUN_ID')} "
                f"attempt={os.getenv('GITHUB_RUN_ATTEMPT')} reported={count}/{len(self.selected)} "
                f"last={node} outcome={self.outcomes[node]}",
                file=sys.stderr,
                flush=True,
            )

    def pytest_sessionfinish(self, session: pytest.Session, exitstatus: int) -> None:
        if session.config.option.collectonly != (self.lane == "reference"):
            return
        # A later collection hook can add a marker after this plugin saw the items.
        if self.live_ids is not None:
            self.live_ids = [self.identity(item.nodeid) for item in session.items if is_live(item)]
        records = {key: self.outcomes.get(key, "not_run") for key in self.selected}
        with open(f"inventory-{self.lane}.json", "w", encoding="utf8") as stream:
            json.dump(
                dict(
                    lane=self.lane,
                    revision=os.getenv("GITHUB_SHA"),
                    run=os.getenv("GITHUB_RUN_ID"),
                    attempt=os.getenv("GITHUB_RUN_ATTEMPT"),
                    exit_code=int(exitstatus),
                    tests=records,
                    live_ids=self.live_ids,
                    response_ids=sorted(self.response_ids),
                ),
                stream,
                sort_keys=True,
            )


def pytest_configure(config: pytest.Config) -> None:
    import pytest

    lane = os.environ["SDV_TEST_PARTITION"]
    if lane == "reference" and not config.option.collectonly:
        raise pytest.UsageError("Use --collect-only for the reference selection")
    if lane not in ("mlb", "other", "reference"):
        raise pytest.UsageError("Expected mlb, other or reference")
    inventory = Inventory(lane)
    config.pluginmanager.register(inventory)
    if lane != "reference":
        config.pluginmanager.register(_observer(inventory))


def _observer(inventory: Inventory) -> object:
    """Observe only fresh HTTP headers during live tests, never hosts, URLs or bodies.

    This narrow stdlib probe also sees urllib3/requests. A cache hit above the
    transport, a different client, or an unlisted provider remains unverified.
    A 200 does not attest to payload correctness or freshness at the origin.
    """
    from http.client import HTTPConnection
    from threading import get_ident
    from unittest.mock import patch

    import pytest

    class Observer:
        @pytest.hookimpl(wrapper=True)
        def pytest_runtest_protocol(self, item: pytest.Item) -> Generator[None, object, object]:
            if not is_live(item):
                return (yield)
            original = HTTPConnection.getresponse
            owner = get_ident()

            def getresponse(connection: HTTPConnection) -> HTTPResponse:
                result = original(connection)
                if (
                    get_ident() == owner
                    and result.status == 200
                    and result.length != 0
                    and str(connection.host).lower().endswith((".mlb.com", ".espn.com", ".nhl.com", ".nhle.com"))
                ):
                    inventory.response_ids.add(inventory.identity(item.nodeid))
                return result

            with patch.object(HTTPConnection, "getresponse", getresponse):
                return (yield)

    return Observer()


def _validated_ids(label: str, field: str, values: list, allowed: dict | set) -> set[str]:
    if not isinstance(values, list) or any(not isinstance(k, str) or k not in allowed for k in values):
        raise ValueError(f"Invalid {label} {field}")
    if len(values) != len(set(values)):
        raise ValueError(f"Duplicate {label} {field}")
    return set(values)


def compare(mlb: dict, other: dict, reference: dict | None = None) -> dict:
    """Compare the two downloaded files. Scheduled recovery still requires live_status."""
    from collections import Counter
    import re

    for field in ("run", "revision", "attempt"):
        if not mlb.get(field) or mlb[field] != other.get(field):
            raise ValueError(f"Missing or mismatched {field}")
    summary: dict[str, object] = {field: mlb[field] for field in ("run", "revision", "attempt")}
    succeeded = True
    seen: set[str] = set()
    marked: set[str] = set()
    responses = {}
    for label, report in (("mlb", mlb), ("other", other)):
        tests = report.get("tests")
        if type(report.get("exit_code")) is not int:
            raise ValueError(f"Invalid {label} exit code")
        if report.get("lane") != label or not tests or not isinstance(tests, dict):
            raise ValueError(f"Invalid {label} inventory")
        if seen.intersection(tests):
            raise ValueError("Overlapping live test IDs")
        if any(
            not re.fullmatch("[0-9a-f]{64}", key) or value not in ("passed", "failed", "skipped", "not_run")
            for key, value in tests.items()
        ):
            raise ValueError("Unknown ID or outcome")
        seen.update(tests)
        # Pytest exits zero if every selected case was skipped.
        if (
            report["exit_code"] != 0
            or "passed" not in tests.values()
            or "not_run" in tests.values()
            or "failed" in tests.values()
        ):
            succeeded = False
        summary[label] = {
            "exit_code": report["exit_code"],
            "selected": len(tests),
            "counts": dict(Counter(tests.values())),
        }
        live_ids = report.get("live_ids")
        if live_ids is not None:
            live = _validated_ids(label, "live markers", live_ids, tests)
            marked.update(live)
            if "response_ids" in report:
                observed = _validated_ids(label, "responses", report["response_ids"], live)
                responses[label] = sum(tests[k] == "passed" for k in observed)
            live_counts = Counter(tests[k] for k in live_ids)
            summary[label + "_live_marked"] = dict(live_counts)
            if not live_counts["passed"]:
                succeeded = False
    summary["passed_with_response"] = responses
    summary["reference_checked"] = reference is not None
    summary["markers_checked"] = False
    if reference is not None:
        if (
            reference.get("lane") != "reference"
            or reference.get("revision") != mlb["revision"]
            or any(reference.get(k) is not None and reference[k] != mlb[k] for k in ("run", "attempt"))
            or type(reference.get("exit_code")) is not int
            or reference["exit_code"] != 0
            or not isinstance(reference.get("tests"), dict)
            or any(value != "not_run" for value in reference["tests"].values())
        ):
            raise ValueError("Invalid reference collection")
        expected = set(reference["tests"])
        if seen != expected:
            raise ValueError(f"Live partition mismatch: {len(expected - seen)} missing, {len(seen - expected)} extra")
        if any(report.get("live_ids") is not None for report in (reference, mlb, other)):
            if any(report.get("live_ids") is None for report in (reference, mlb, other)):
                raise ValueError("Incomplete reference live markers")
            expected_live = _validated_ids("reference", "live markers", reference["live_ids"], expected)
            if marked != expected_live:
                raise ValueError("Reference live markers disagree with the partitions")
            summary["markers_checked"] = True
    # This describes execution only. Scheduled recovery needs the job and step evidence too.
    summary["both_partitions_succeeded"] = succeeded
    return summary


if __name__ == "__main__":
    from pathlib import Path

    reports = [json.loads(Path(f"inventory-{lane}.json").read_bytes()) for lane in ("mlb", "other")]
    reference = Path("inventory-reference.json")
    print(
        json.dumps(
            compare(reports[0], reports[1], json.loads(reference.read_bytes()) if reference.exists() else None),
            indent=2,
        )
    )
