"""The PR gate must catch the CFB and validation changes that once escaped it."""

from tools.hooks.run_cfb_regressions import ROOT, SUITE, needs_replay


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
    for path in SUITE:
        assert (ROOT / path).is_file(), path
