import subprocess
from pathlib import Path

import pytest

from tools.worktree_recovery import inspect_tree, reconcile


def test_interrupted_cleanup_and_reused_branch(tmp_path, monkeypatch):
    repo = tmp_path / "repo"
    repo.mkdir()
    monkeypatch.chdir(repo)

    def git(*args):
        return subprocess.check_output(["git", *args], text=True).strip()

    git("init", "-b", "main")
    (repo / ".gitignore").write_text(".venv/\n")
    (repo / "source").write_text("original\n")
    git("add", ".")
    git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "-m", "capture")
    head = git("rev-parse", "HEAD")
    git("branch", "topic")
    bundle = tmp_path / "before.bundle"
    git("bundle", "create", str(bundle), "topic")
    path = tmp_path / "former checkout"
    record = {"pr": {"headRefName": "topic"}, "worktrees": [{"path": str(path), "head": head}]}
    assert reconcile([record], bundle)[0]["state"] == "absent"
    detached_record = dict(record, local=head, worktrees=[])
    row = reconcile([detached_record], bundle)[0]
    assert row["recorded_tip"] == row["current_tip"] == head
    assert row["path"] is None and row["separate_approval_required"]
    git("worktree", "add", str(path), "topic")
    absent, late, live = reconcile([dict(detached_record, local=None), detached_record, record], bundle)
    assert absent["recovery_ref"] is None and absent["separate_approval_required"]
    assert late["registered"] and Path(late["registered_path"]) == path and late["path"] is None
    assert live["registered"] and live["registered_tip"] == head
    assert live["registered_ref"] == "refs/heads/topic"
    path.rename(tmp_path / "interrupted")
    assert reconcile([record], bundle)[0]["state"] == "registered missing"
    path.parent.joinpath("interrupted").rename(path)
    git("worktree", "remove", str(path))
    path.mkdir()
    (path / "source").write_text("changed\n")
    (path / "notes").touch()
    (path / ".gitignore").write_text(".venv/\n")
    (path / ".venv").mkdir()
    (path / ".venv" / "cache").touch()
    git("switch", "topic")
    git("-c", "user.name=Test", "-c", "user.email=test@example.org", "commit", "--allow-empty", "-m", "reuse")
    before = git("status", "--porcelain")
    row = reconcile([record], bundle)[0]
    assert row["branch_reused"] and row["separate_approval_required"]
    assert row["recorded_tip"] == head and row["current_tip"] == git("rev-parse", "topic")
    assert row["bundle"] == str(bundle.resolve()) and not row["registered"]
    assert row["state"] == "residual"
    assert row["changed"] == ["source"]
    assert row["unknown"] == ["notes"]
    assert row["ignored"] == [".venv/"]
    assert git("status", "--porcelain") == before
    assert (path / "source").read_text() == "changed\n"
    (path / "source").unlink()
    assert reconcile([record], bundle)[0]["missing_count"] == 1
    (path / ".git").touch()
    assert reconcile([record], bundle)[0]["state"] == "occupied"
    record["worktrees"][0]["head"] = git("rev-parse", "HEAD")
    with pytest.raises(ValueError, match="missing exact"):
        reconcile([record], bundle)


def test_link_stops_scan(tmp_path):
    link = tmp_path / "loop"
    try:
        link.symlink_to(tmp_path, target_is_directory=True)
    except OSError as exc:
        pytest.skip(str(exc))
    assert inspect_tree(tmp_path, "unused") == {"state": "link", "link": str(link)}
