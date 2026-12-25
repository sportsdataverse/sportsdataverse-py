"""The #1946 repair and its actual base, head and landed revision."""

import json

import pytest

from tools.merge_inputs import check_live, check_revision

BASE = "7dc4e3c6cc748f89cb0be61d7b12e2e0840554d0"
HEAD = "014e69a7b73f7f5d0d5855960367018619075573"
MERGED = "62bc7df86db2efcbf50c61562db63eb7b58f2cea"


def test_only_the_combined_checkout_can_use_the_reviewed_base():
    pr = {"pull_request": {"number": 1946, "base": {"sha": BASE}, "head": {"sha": HEAD}}}
    command = check_revision("pull_request", pr, MERGED, BASE, [BASE, HEAD])
    assert command.endswith(f"--pr 1946 {BASE} {HEAD}")
    for parents in ([BASE], [BASE, MERGED], [MERGED, HEAD]):
        with pytest.raises(ValueError):
            check_revision("pull_request", pr, MERGED, BASE, parents)


def test_queue_uses_the_group_base_even_with_shallow_history():
    event = {"merge_group": {"head_sha": MERGED, "base_sha": BASE}}
    assert check_revision("merge_group", event, MERGED, BASE, []) is None
    for revision, base in ((HEAD, BASE), (MERGED, HEAD)):
        with pytest.raises(ValueError):
            check_revision("merge_group", event, revision, base, [])


def test_invalidates_after_either_tip_moves_or_the_pr_closes(monkeypatch):
    observed = {"baseRef": {"target": {"oid": BASE}}, "headRef": {"target": {"oid": HEAD}}, "state": "OPEN"}
    payload = {"data": {"repository": {"pullRequest": observed}}}
    monkeypatch.setattr("tools.merge_inputs.subprocess.check_output", lambda *a, **kw: json.dumps(payload))
    check_live(1946, BASE, HEAD)
    moved = {"target": {"oid": MERGED}}
    for key, value in (("baseRef", moved), ("headRef", moved), ("headRef", None), ("state", "MERGED")):
        old = observed[key]
        observed[key] = value
        with pytest.raises(SystemExit, match="Recheck"):
            check_live(1946, BASE, HEAD)
        observed[key] = old


def test_merge_checkout_preserves_pinned_replay_sources():
    """Validate the actual merged files even if neither PR touches the replay tool."""
    from pathlib import Path
    from tools.pr_data_diff import verify_replay_sources

    root = Path(__file__).resolve().parents[2]
    manifest = json.loads((root / "tests/fixtures/replay_sources.json").read_bytes())
    verify_replay_sources(root, manifest)


def test_quality_runs_for_numbered_and_unversioned_stack_bases():
    from fnmatch import fnmatchcase
    from pathlib import Path

    import yaml

    path = Path(__file__).resolve().parents[2] / ".github/workflows/quality.yml"
    # PyYAML's default schema parses an unquoted "on" as True.
    triggers = yaml.load(path.read_bytes(), Loader=yaml.BaseLoader)["on"]
    assert "merge_group" in triggers
    patterns = triggers["pull_request"]["branches"]
    for branch in ("main", "codex/sdv-stack", "codex/sdv23-142", "refactor/sdv-types"):
        assert any(fnmatchcase(branch, pattern) for pattern in patterns)
    assert not any(fnmatchcase("codex/unrelated", pattern) for pattern in patterns)
