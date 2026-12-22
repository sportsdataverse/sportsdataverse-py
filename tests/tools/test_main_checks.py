"""The main marker requires both independent checks on one push."""

from tools.main_checks import REQUIRED, history


def test_superseded_or_partial_jobs_cannot_advance_main():
    commits = ["waiting", "cancelled", "partial", "verified"]
    runs = [
        dict(event="push", head_branch="main", id=i, head_sha=sha, status="queued", conclusion=state)
        for i, (sha, state) in enumerate(zip(commits, [None, "cancelled", "success", "success"]))
    ]

    def jobs(run):
        sha = run["head_sha"]
        return [
            dict(name=name, head_sha=sha, conclusion="skipped" if sha == "partial" and i else "success")
            for i, name in enumerate(sorted(REQUIRED))
        ]

    assert [(distance, state) for distance, _, state, _ in history(commits, runs, jobs)] == [
        (0, "queued"),
        (1, "cancelled"),
        (2, "missing or unsuccessful job"),
        (3, "verified"),
    ]
    runs[-1]["event"] = "pull_request"
    assert list(history(commits, runs, jobs))[-1][2] == "no push run in window"
