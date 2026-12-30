"""The shards of the offline suite are the whole suite: every file in one shard, none lost."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
import yaml

from tools import pytest_shard as ps

ROOT = Path(__file__).resolve().parents[2]
IGNORE = ["tests/codegen"]


def _run(root: Path, *args: str) -> str:
    done = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "tools.pytest_shard", "-p", "no:cacheprovider", *args],
        cwd=root,
        env={"PYTHONPATH": str(ROOT), "PATH": ""},
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    return done.stdout


@pytest.fixture
def small_suite(tmp_path: Path) -> Path:
    """Five files: one parametrized, one that only skips, one deselected by its marker, one ignored."""
    (tmp_path / "pytest.ini").write_text("[pytest]\ntestpaths = tests\nmarkers =\n    slow\n")
    folder = tmp_path / "tests"
    (folder / "codegen").mkdir(parents=True)
    head = "import pytest\n"
    (folder / "test_a.py").write_text(
        head + "@pytest.mark.parametrize('n', range(4))\ndef test_n(n):\n    assert n < 4\n"
    )
    (folder / "test_b.py").write_text(head + "@pytest.mark.skip\ndef test_b():\n    raise AssertionError\n")
    (folder / "test_c.py").write_text(head + "@pytest.mark.slow\ndef test_c():\n    raise AssertionError\n")
    (folder / "test_d.py").write_text("def test_one():\n    pass\n\n\ndef test_two():\n    pass\n")
    (folder / "codegen" / "test_e.py").write_text("def test_e():\n    raise AssertionError\n")
    return tmp_path


@pytest.mark.parametrize("workers", ["0", "2"])
def test_two_shards_run_the_tests_of_one_whole_run(small_suite: Path, workers: str) -> None:
    args = ["-n", workers, "-m", "not slow", "--ignore=tests/codegen"]
    _run(small_suite, *args, "--shard-report=whole.json")
    for index in (1, 2):
        _run(small_suite, *args, "--shard", f"{index}/2", f"--shard-report={index}.json")
    whole, *shards = (json.loads((small_suite / f"{name}.json").read_text()) for name in ("whole", 1, 2))
    assert {name: row["tests"] for name, row in whole["files"].items()} == {
        "tests/test_a.py": 4,
        "tests/test_b.py": 1,  # skipped, but counted
        "tests/test_c.py": 0,  # collected, its only test deselected
        "tests/test_d.py": 2,
    }
    assert whole["selected"] == 7
    assert all(shard["files"] for shard in shards)
    ran = Counter({name: row["tests"] for shard in shards for name, row in shard["files"].items()})
    assert ran == Counter({name: row["tests"] for name, row in whole["files"].items()})
    expected = ps.test_files(IGNORE, small_suite)
    assert not ps.problems(shards, expected)
    assert not ps.problems([whole], expected)

    lost = next(iter(shards[0]["files"]))
    twice = [shards[0], {**shards[1], "files": {**shards[1]["files"], lost: {"tests": 0, "seconds": 0}}}]
    assert ps.problems(twice, expected) == [f"{lost} ran in shards [1, 2]"]
    shards[0]["selected"] -= shards[0]["files"].pop(lost)["tests"]
    assert ps.problems(shards, expected) == [f"{lost} ran in no shard"]
    shards[1]["selected"] += 1  # what a worker that died leaves behind
    assert "tests it selected" in ps.problems(shards, expected)[0]


def test_a_missing_or_repeated_shard_is_not_a_whole_run() -> None:
    first, second = ({"shard": [i, 2], "selected": 1, "files": {f"tests/test_{i}.py": {"tests": 1}}} for i in (1, 2))
    assert not ps.problems([second, first], ["tests/test_1.py", "tests/test_2.py"])
    assert any("not one complete set" in line for line in ps.problems([first], ["tests/test_1.py"]))
    assert any("not one complete set" in line for line in ps.problems([first, first], ["tests/test_1.py"]))


def test_the_repository_splits_evenly_and_completely() -> None:
    seconds = json.loads(ps.SECONDS.read_text())
    files = ps.test_files(IGNORE)
    assert len(files) > 1500 and not any(name.startswith("tests/codegen/") for name in files)
    shards = ps.assign(files, 3, seconds)
    assert sorted(shards) == files
    load = Counter[int]()
    for name, index in shards.items():
        load[index] += seconds.get(name, ps.DEFAULT_SECONDS)
    assert max(load.values()) < 1.02 * min(load.values())
    # The order the files are listed in decides nothing: each machine works out the same split.
    assert ps.assign(reversed(files), 3, seconds) == shards


@pytest.mark.parametrize("text", ["0/3", "4/3", "2", "a/b", ""])
def test_a_shard_that_does_not_exist_is_refused(text: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError):
        ps.parse_shard(text)


def test_the_workflow_runs_every_shard_and_checks_them() -> None:
    jobs = yaml.safe_load((ROOT / ".github/workflows/tests.yml").read_text(encoding="utf-8"))["jobs"]
    shard, whole = jobs["offline-shard"], jobs["offline"]
    numbers = shard["strategy"]["matrix"]["shard"]
    assert numbers == list(range(1, len(numbers) + 1)) and shard["strategy"]["fail-fast"] is False
    command = next(step["run"] for step in shard["steps"] if "pytest -n" in step.get("run", ""))
    assert "--shard ${{ matrix.shard }}/${{ strategy.job-total }}" in command and "--ignore=tests/codegen" in command
    assert whole["name"] == "pytest (offline, parallel)" and whole["needs"] == "offline-shard"
    assert any("tools/pytest_shard.py --ignore tests/codegen shards/*.json" in s.get("run", "") for s in whole["steps"])
