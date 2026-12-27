"""Replay independent, local commits without touching a developer's index."""

from pathlib import Path
import subprocess

import pytest

from tools.preview_series import export_series


def test_isolated_series(tmp_path, monkeypatch):
    # Use the same Git setup on CI, in a worktree and during a pre-commit run.
    for key in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_COMMON_DIR"):
        monkeypatch.delenv(key, raising=False)
    root = tmp_path / "repo"
    root.mkdir()

    def git(*args):
        return subprocess.check_output(
            [
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "-c",
                "commit.gpgsign=false",
                *args,
            ],
            cwd=root,
        ).strip()

    def record(message):
        git("add", ".")
        git("commit", "-qm", message)
        return git("rev-parse", "HEAD").decode()

    git("init", "-q")
    f = root / "tracked.txt"
    f.write_text("published")
    base = record("base")
    f.write_text("candidate")
    first = record("first")
    git("checkout", "--detach", base)
    raw = (Path(__file__).parents[1] / "cfb/fixtures/overtime_feed/401641021_trimmed.json.gz").read_bytes()
    (root / "capture.gz").write_bytes(raw)
    second = record("second")
    f.write_text("other")
    conflict = record("conflict")
    f.write_text("staged")
    git("add", ".")
    f.write_text("unstaged")
    index = git("ls-files", "-s")
    out = tmp_path / "candidate directory"
    evidence = export_series(root, out, base, [first, second])
    assert evidence["paths"] == ["capture.gz", "tracked.txt"]
    assert evidence["patches"] == [{"head": head, "merge_base": base} for head in [first, second]]
    assert (out / "capture.gz").read_bytes() == raw
    assert (out / "tracked.txt").read_text() == "candidate"
    assert not (out / ".git").exists()
    with pytest.raises(FileExistsError):
        export_series(root, out, base, [second])
    with pytest.raises(ValueError, match="outside"):
        export_series(root, root / "nested", base, [first])
    rejected = tmp_path / "rejected"
    for heads in ([first, first], [base], []):
        with pytest.raises(ValueError):
            export_series(root, rejected, base, heads)
    with pytest.raises(subprocess.CalledProcessError):
        export_series(root, rejected, base, [first, conflict])
    assert not rejected.exists()
    assert git("ls-files", "-s") == index
    assert git("rev-parse", "HEAD").decode() == conflict
    assert f.read_text() == "unstaged"
