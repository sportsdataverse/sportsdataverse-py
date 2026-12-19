"""Exercise the preview against real Git refs without depending on a GitHub account."""

from pathlib import Path

from tools.preview_worktrees import git, preview, verify_file, verify_removal


def test_unmerged_or_foreign_pr_is_blocked(tmp_path):
    pr = dict(number=1, headRefName="topic", mergedAt=None, isCrossRepository=False)
    assert "blocked" in preview(tmp_path, pr)
    assert "blocked" in preview(tmp_path, {**pr, "isCrossRepository": True, "mergedAt": "today"})


def test_squash_history_and_untracked_files_are_reported_without_removal(tmp_path, monkeypatch):
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"):
        monkeypatch.delenv(key, raising=False)
    for role in ("AUTHOR", "COMMITTER"):
        monkeypatch.setenv(f"GIT_{role}_NAME", "Fixture")
        monkeypatch.setenv(f"GIT_{role}_EMAIL", "fixture@example.invalid")
    repo = tmp_path / "local"
    repo.mkdir()
    git(repo, "init", "-b", "main")
    git(repo, "remote", "add", "origin", str(repo))
    tree = git(repo, "write-tree")
    parent = git(repo, "commit-tree", tree, "-m", "base")
    (repo / ".gitignore").write_text("cache/\n", encoding="utf-8")
    git(repo, "add", ".gitignore")
    updated = git(repo, "write-tree")
    head = git(repo, "commit-tree", updated, "-p", parent, "-m", "topic")
    squash = git(repo, "commit-tree", updated, "-p", parent, "-m", "squashed")
    git(repo, "update-ref", "refs/heads/main", squash)
    checkout = tmp_path / "linked checkout"
    git(repo, "worktree", "add", "-b", "topic", str(checkout), head)
    (checkout / "cache").mkdir()
    (checkout / "cache" / "ignored").touch()
    pending = checkout / "draft"
    pending.touch()
    pr = dict(
        number=2,
        headRefName="topic",
        headRefOid=head,
        mergedAt="today",
        isCrossRepository=False,
        mergeCommit={"oid": squash},
    )
    before = git(repo, "show-ref")
    result = preview(repo, pr, "main")
    assert result["local"] == result["remote"] == head
    (info,) = result["trees"]
    assert Path(info["path"]).resolve() == checkout.resolve()
    assert info["dirty"] and info["ignored"] == ["cache/"]
    assert "manual review" in result["blocked"]
    wrong = git(repo, "commit-tree", tree, "-p", parent, "-m", "different tree")
    changed = {**pr, "mergeCommit": {"oid": wrong}}
    assert preview(repo, changed, wrong)["blocked"] == "merge tree differs"
    assert "blocked" in preview(repo, {**pr, "headRefOid": parent}, "main")
    assert "blocked" in preview(repo, pr, parent)
    assert git(repo, "show-ref") == before and pending.exists()

    # Check a saved preview after both ref changes and a failed directory removal.
    audit = verify_removal(repo, result, "main")
    assert set(audit["refs"]) == {"refs/heads/topic", "origin:refs/heads/topic"}
    assert len(audit["registered"]) == 1
    assert pending.exists()
    pending.unlink()
    (checkout / "cache" / "ignored").unlink()
    (checkout / "cache").rmdir()
    git(repo, "worktree", "remove", str(checkout))
    git(repo, "update-ref", "refs/remotes/origin/topic", head)
    git(repo, "update-ref", "-d", "refs/heads/topic", head)
    # Windows can leave a directory with locked libraries after deregistration.
    checkout.mkdir()
    leftover = checkout / "locked.pyd"
    leftover.touch()
    audit = verify_removal(repo, result, "main")
    assert audit["refs"] == ["refs/remotes/origin/topic"]
    assert audit["paths"] == [str(checkout)] and not audit["registered"]
    git(repo, "update-ref", "-d", "refs/remotes/origin/topic", head)
    assert "blocked" in verify_removal(repo, result, "main")
    leftover.unlink()
    checkout.rmdir()
    assert verify_removal(repo, result, "main")["status"] == "removed"
    assert "blocked" in verify_removal(repo, result, parent)


def test_invalid_preview_is_not_a_successful_audit(tmp_path):
    saved = tmp_path / "preview.jsonl"
    saved.write_text('{"blocked":"not merged"}\ninvalid\n', encoding="utf-8")
    assert verify_file(tmp_path, saved) == 1
