"""Regression checks for changes hidden by a constant project-wide count."""

import shutil
import subprocess
from collections import Counter
from pathlib import Path

import pytest

from tools import changed_quality as quality
from tools import quality_scoreboard as scoreboard
from tools.changed_quality import findings


@pytest.mark.parametrize("lines, thresholds", [(100, ()), (101, (100,)), (200, (100,)), (201, (100, 200))])
def test_owner_swap_preserves_both_sides(lines, thresholds):
    # The input length must stay fixed even as real processors get smaller.
    source = "class Processor:\n    def original(self):\n" + "        pass\n" * (lines - 1)
    before = findings(source)
    after = findings(source.replace("def original(", "def replacement("))
    assert sum(before.values()) == sum(after.values()) == len(thresholds)
    assert after - before == {f"Processor.replacement exceeds {n} lines": 1 for n in thresholds}
    assert before - after == {f"Processor.original exceeds {n} lines": 1 for n in thresholds}


def test_broad_catches_and_suppressions_are_scoped():
    assert findings(
        "def load():\n    try: pass\n    except (ValueError,Exception): pass  # type: ignore[attr-defined]\n"
    ) == {"load catches broad exceptions": 1, "load uses # type: ignore[attr-defined]": 1}


def test_named_findings_match_scoreboard_and_skip_generated_modules(tmp_path):
    # Use live parser sources so this test follows the actual scoreboard as functions shrink.
    root = Path(__file__).resolve().parents[2]
    pkg = tmp_path / "sportsdataverse"
    pkg.mkdir()
    shutil.copyfile(root / "pyproject.toml", tmp_path / "pyproject.toml")
    for source in ("nfl/nfl_pbp.py", "analytics/chain_maps.py"):
        target = pkg / source
        target.parent.mkdir()
        shutil.copyfile(root / "sportsdataverse" / source, target)
    original = pkg / "analytics/chain_maps.py"
    shutil.copyfile(original, pkg / "nhl_espn_ext.py")
    (pkg / "parsed").mkdir()
    shutil.copyfile(original, pkg / "parsed/nhl.py")
    (pkg / "generated.py").write_text(
        f"# {scoreboard.CODEGEN_MARKER}\n" + original.read_text(encoding="utf-8"), encoding="utf-8"
    )
    measured = quality.inventory(tmp_path)
    actual = Counter()
    for (path, name, rule), count in measured.items():
        assert path in {"sportsdataverse/nfl/nfl_pbp.py", "sportsdataverse/analytics/chain_maps.py"}
        actual[rule] += count
    files = scoreboard.handwritten_files(tmp_path)
    size = scoreboard.measure_size(files)
    lint, _ = scoreboard.measure_lint(tmp_path, files)
    assert actual["over 100 lines"] == size["functions_over_100"]
    assert actual["over 200 lines"] == size["functions_over_200"]
    assert actual["C901"] == lint["C901"]
    attributed = Counter()
    for (path, owner, rule), count in quality.lint_inventory(tmp_path).items():
        assert path in files and owner
        family = rule if rule in scoreboard.NOQA_BUCKETS else scoreboard.lint_family(rule)
        attributed[family] += count
    assert attributed == Counter(lint)


def test_report_shows_both_sides_of_an_unchanged_total_and_prioritizes_module_edits():
    before = Counter({("old.py", "Processor.step", "C901"): 2, ("old.py", "Processor.step", "over 100 lines"): 1})
    after = Counter({("a.py", "Processor.step", "C901"): 1, ("z.py", "Processor.step", "C901"): 1})
    assert list(quality._compare(before, after, Counter({"z.py": 4, "a.py": 1}))) == [
        "over 100 lines: 1 -> 0",
        "over 200 lines: 0 -> 0",
        "C901: 2 -> 2",
        "+  4 | z.py | Processor.step | C901 (1)",
        "+  1 | a.py | Processor.step | C901 (1)",
        "-  0 | old.py | Processor.step | C901 (2)",
        "-  0 | old.py | Processor.step | over 100 lines (1)",
    ]


def test_path_move_preserves_owner_and_ignores_staged_edits(tmp_path, monkeypatch):
    source = Path(__file__).resolve().parents[2] / "sportsdataverse/dl_utils.py"
    old = "sportsdataverse/dl_utils.py"
    new = "sportsdataverse/shared/dl_utils.py"
    monkeypatch.chdir(tmp_path)

    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "user.name=t", "-c", "user.email=t@x", "-c", "commit.gpgsign=false", *args],
            text=True,
        ).strip()

    git("init", "-q")
    project = source.parents[1]
    for config in ("pyproject.toml", ".gitignore"):
        shutil.copyfile(project / config, config)
        git("add", config)
    Path(new).parent.mkdir(parents=True)
    shutil.copyfile(source, old)
    git("add", old)
    git("commit", "--no-verify", "-qm", "original")
    baseline = quality._snapshot(quality._commit("HEAD"), quality.function_inventory)
    git("mv", old, new)
    git("commit", "--no-verify", "-qm", "relocate")
    Path(new).write_bytes(b"")
    git("add", new)
    observed = set(quality.changes("HEAD^"))
    labels = findings(source.read_text(encoding="utf-8"))
    assert any("." in label.split()[0] for label in labels)
    assert observed == {
        f"{sign} {path} | {label} ({count})"
        for sign, path in (("-", old), ("+", new))
        for label, count in labels.items()
    }
    assert not list(quality.changes("HEAD^", "HEAD^"))
    moved = quality._snapshot(quality._commit("HEAD"), quality.function_inventory)
    moves = list(quality.function_changes(baseline, moved))
    assert len(moves) == baseline.total() == moved.total()
    assert all(line.startswith(f"move | {new} | ") and f" | from {old} | " in line for line in moves)

    # Copy exactly one real source, retaining its original path as well.
    copies = list(quality.function_changes(baseline, baseline + moved))
    assert len(copies) == baseline.total()
    assert all(line.startswith(f"copy | {new} | ") for line in copies)
