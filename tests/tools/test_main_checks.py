"""The main marker requires both independent checks on one push."""

from tools.main_checks import REQUIRED, history


def test_superseded_or_partial_jobs_cannot_advance_main():
    commits = ["waiting", "cancelled", "partial", "verified"]
    runs = [
        dict(
            event="push",
            head_branch="main",
            id=i,
            head_sha=sha,
            status="completed" if state else "queued",
            run_attempt=1,
            conclusion=state,
        )
        for i, (sha, state) in enumerate(zip(commits, [None, "cancelled", "success", "success"]))
    ]

    def jobs(run):
        sha = run["head_sha"]
        return [
            dict(
                name=name,
                head_sha=sha,
                run_id=run["id"],
                run_attempt=1,
                conclusion="skipped" if sha == "partial" and i else "success",
            )
            for i, name in enumerate(sorted(REQUIRED))
        ]

    assert [(distance, state) for distance, _, state, _ in history(commits, runs, jobs)] == [
        (0, "queued"),
        (1, "cancelled"),
        (2, "missing or unsuccessful job"),
        (3, "verified"),
    ]
    runs[-1]["run_attempt"] = 2
    assert list(history(commits, runs, jobs))[-1][2] == "missing or unsuccessful job"
    runs[-1]["run_attempt"] = 1
    runs[-1]["event"] = "pull_request"
    assert list(history(commits, runs, jobs))[-1][2] == "no push run in window"


def test_first_full_push_after_matrix_repair_keeps_the_quality_failure():
    """GitHub Actions push and attempt IDs from #1946 through #1951."""
    from tools.main_checks import first_integration

    merge = "62bc7df86db2efcbf50c61562db63eb7b58f2cea"
    checked = "a9d19d9407d893b04c237c273d6329fb25f1b2b7"
    url = "https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/"
    runs = [
        dict(
            id=rid,
            head_sha=sha,
            path=f".github/workflows/{name}.yml",
            head_branch="main",
            event="push",
            status="completed",
            run_attempt=1,
            conclusion=state,
            html_url=url + str(rid),
        )
        for sha, name, rid, state in (
            (merge, "tests", 51717874907, "cancelled"),
            (merge, "quality", 51717874840, "success"),
            (checked, "tests", 51720663987, "success"),
            (checked, "quality", 51720663935, "failure"),
        )
    ]
    jobs = [
        dict(
            run_id=51720663987,
            run_attempt=1,
            head_sha=checked,
            name=name,
            conclusion="success",
            html_url=url + "51720663987/job/" + str(jid),
        )
        for name, jid in [("pytest (whole-game oracles)", 159888407131), ("pytest (offline, parallel)", 159888407136)]
    ]
    commits = [merge, checked]
    result = first_integration(commits, runs, lambda _: jobs)
    assert result["revision"] == checked
    assert result["checks"]["quality"] == {"status": "failure", "url": url + "51720663935"}
    assert result["checks"]["docs-deploy"] == {"status": "not observed"}
    assert first_integration(commits, runs, lambda _: jobs[:1]) is None
    jobs[1]["run_attempt"] = 2
    assert first_integration(commits, runs, lambda _: jobs) is None
