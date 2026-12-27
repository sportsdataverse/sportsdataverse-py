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
        for i, (sha, state) in enumerate(zip(commits, [None, "cancelled", "success", "success"]), 1)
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
    for key in ("run_id", "run_attempt"):
        incomplete = jobs(runs[-1])
        del incomplete[0][key]
        assert list(history(["verified"], runs, lambda _: incomplete))[0][2] == "missing or unsuccessful job"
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
    for key in ("run_id", "run_attempt"):
        incomplete = [dict(j) for j in jobs]
        del incomplete[0][key]
        assert first_integration(commits, runs, lambda _: incomplete) is None
    from tools.main_checks import integration_history

    # Preserve the first failed attempt while seeking a complete replacement.
    failed = dict(runs[0], conclusion="failure")
    failed_jobs = [dict(job, head_sha=merge, run_id=failed["id"], conclusion="failure") for job in jobs]
    first, recovery = integration_history(
        commits, [failed, *runs[1:]], lambda r: failed_jobs if r["head_sha"] == merge else jobs
    )
    assert first["revision"] == merge and first["run"] == failed["id"]
    assert recovery["revision"] == checked and recovery["attempt"] == 1
    assert recovery["checks"]["quality"]["status"] == "failure"
    assert integration_history(commits, runs, lambda _: jobs[:1]) == (None, None)
    jobs[1]["run_attempt"] = 2
    assert first_integration(commits, runs, lambda _: jobs) is None


def test_docs_filters_fail_closed_on_changed_paths_and_unrecognized_syntax():
    from pathlib import Path
    from tools.main_checks import _docs_filter

    workflows = Path(__file__).parents[2] / ".github/workflows"
    deploy = (workflows / "docs-deploy.yml").read_bytes()
    index = (workflows / "docs-index.yml").read_bytes()
    test = "tests/nfl/test_nfl_receiver_targets.py"
    for source in [deploy, index]:
        assert _docs_filter(source, [test])
        assert not _docs_filter(source, [test, "docs/docs/architecture/model-lineage.md"])
        assert not _docs_filter(source, [])
    assert not _docs_filter(deploy, ["changelog.d/cfb-early-points.fixed.md"])
    assert not _docs_filter(index, ["sportsdataverse/cfb/_scores.py"])
    assert not _docs_filter('on: {push: {paths: ["docs/*.md"]}}', [test])


def test_test_only_push_after_2020_keeps_previous_docs_evidence_separate(monkeypatch):
    from pathlib import Path
    from tools import main_checks

    parent = "d902d65528e68c6095c1c9d15167378967f5152f"
    head = "09e60cea1eff5d49b5c810a6d4af1f8977f477a3"
    result = {
        "revision": head,
        "checks": {"docs-index": {"status": "not observed"}, "docs-deploy": {"status": "not observed"}},
    }
    pushes = [
        dict(
            head_sha=parent,
            head_branch="main",
            event="push",
            path=f".github/workflows/{name}.yml",
            id=number,
            html_url=f"https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/{number}",
            conclusion=status,
        )
        for name, number, status in [
            ("tests", 51789707373, "cancelled"),
            ("docs-index", 51789707488, "success"),
            ("docs-deploy", 51789707367, "success"),
        ]
    ]

    def read_git(*args):
        if args[0] == "diff":
            assert args[-2:] == (parent, head)
            return "tests/nfl/test_nfl_receiver_targets.py\0"
        return (Path(__file__).parents[2] / args[1].split(":", 1)[1]).read_text(encoding="utf8")

    monkeypatch.setattr(main_checks, "_git", read_git)
    main_checks.explain_docs(result, [head], pushes)
    main_checks.explain_docs(result, [head, parent], pushes[1:])
    assert result["checks"]["docs-index"]["status"] == "not observed"
    main_checks.explain_docs(result, [head, parent], pushes)
    for check in result["checks"].values():
        assert check["status"] == "path-filtered"
        assert check["previous_run"]["revision"] == parent
        assert "url" not in check


def test_waiting_and_superseded_pushes_are_visible_without_certifying_either():
    from tools.main_checks import integration_history, observed_test_runs

    # GitHub push listing while #2185 waited behind the previous main job.
    earlier = "10f466f0e0862e6531ab651316b3780c46745d26"
    later = "ddf2ed08f50184b037a57a70eb82721d6e284084"
    runs = [
        dict(
            event="push",
            head_branch="main",
            head_sha=sha,
            id=rid,
            run_attempt=1,
            path=".github/workflows/tests.yml",
            status=status,
            conclusion=conclusion,
        )
        for sha, rid, status, conclusion in (
            (later, 52138257157, "pending", None),
            (earlier, 52137496096, "completed", "cancelled"),
        )
    ]
    commits = [earlier, later]
    assert integration_history(commits, runs, lambda _: []) == (None, None)
    assert observed_test_runs(commits, runs) == [
        dict(revision=earlier, run=52137496096, attempt=1, workflow_status="cancelled"),
        dict(revision=later, run=52138257157, attempt=1, workflow_status="pending"),
    ]
    assert not observed_test_runs(commits, runs + runs)
