"""Regression checks for changes hidden by a constant project-wide count."""

from pathlib import Path

from tools.changed_quality import findings


def test_owner_swap_preserves_both_sides():
    path = Path(__file__).resolve().parents[2] / "sportsdataverse/cfb/cfb_pbp.py"
    source = path.read_text(encoding="utf8")
    before = findings(source)
    after = findings(source.replace("def __helper_cfb_pbp_features(", "def replacement("))
    assert sum(before.values()) == sum(after.values())
    assert "CFBPlayProcess.replacement exceeds 200 lines" in after - before
    assert "CFBPlayProcess.__helper_cfb_pbp_features exceeds 100 lines" in before - after


def test_broad_catches_and_suppressions_are_scoped():
    assert findings(
        "def load():\n    try: pass\n    except (ValueError,Exception): pass  # type: ignore[attr-defined]\n"
    ) == {"load catches broad exceptions": 1, "load uses # type: ignore[attr-defined]": 1}
