"""The PR gate must catch the CFB and validation changes that once escaped it."""

from tools.hooks.run_cfb_regressions import ROOT, SUITE, needs_replay, selected_tests


def test_cfb_regression_inputs():
    for path in (
        "sportsdataverse/cfb/cfb_pbp.py",
        "sportsdataverse/cfb/cfb_wp_overtime.py",
        "sportsdataverse/football/espn_text.py",
        "sportsdataverse/validation/pbp_invariants.py",
        "tests/cfb/fixtures/score_attribution/401858278.json.gz",
        "tests/cfb/test_cfb_pbp_offline.py",
        ".github/workflows/quality.yml",
        "tools/hooks/run_cfb_regressions.py",
    ):
        assert needs_replay(["docs/index.md", path]), path
    assert not needs_replay(["docs/index.md", "changelog.d/football.fixed.md"])
    assert not needs_replay([])


def test_cfb_regression_suite_includes_both_test_partitions():
    assert "tests/cfb/test_cfb_pbp_offline.py" in SUITE
    assert "tests/cfb/test_cfb_end_state_ex34.py" in SUITE
    assert "tests/cfb/test_cfb_ot_wp_continuity.py" in SUITE
    assert "tests/cfb/test_cfb_ot_timeout_windows.py" in SUITE
    assert "tests/cfb/test_cfb_drive_summary.py" in SUITE
    matrix = "tests/test_play_matrix_fields.py"
    assert matrix + "::test_processors_read_the_shared_patterns" in selected_tests([matrix])
    for path in SUITE:
        assert (ROOT / path.partition("::")[0]).is_file(), path


def test_selected_tests_include_only_current_cfb_modules_once(tmp_path):
    added = "tests/cfb/provider/test_added.py"
    moved = "tests/cfb/new_test.py"
    old = "tests/cfb/old_test.py"
    unrelated = "tests/nfl/test_other.py"
    helper = "tests/cfb/provider/helper.py"
    for name in (added, moved, unrelated, SUITE[0], helper):
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True, parents=True)
        path.touch()
    # With rename detection off, a move is a deletion and an addition.
    paths = [old, moved, added, added, unrelated, helper, SUITE[0]]
    assert selected_tests(paths, tmp_path) == (*SUITE, moved, added)
    assert selected_tests([old], tmp_path) == SUITE
    assert selected_tests([".github/workflows/quality.yml"], tmp_path) == SUITE
    assert selected_tests(["docs/index.md", unrelated], tmp_path) == ()
