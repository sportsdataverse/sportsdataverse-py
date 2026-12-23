"""Regression checks for changes hidden by a constant project-wide count."""

import pytest

from tools.changed_quality import findings


@pytest.mark.parametrize("lines, thresholds", [(100, ()), (101, (100,)), (200, (100,)), (201, (100, 200))])
def test_owner_swap_preserves_both_sides(lines, thresholds):
    # The input length must stay fixed even as real processors get smaller.
    source = "class Processor:\n    def original(self):\n" + "        pass\n" * (lines - 1)
    before = findings(source)
    after = findings(source.replace("def original(", "def replacement("))
    assert sum(before.values()) == sum(after.values()) == len(thresholds)
    assert after - before == {f"Processor.replacement exceeds {n} lines": 1 for n in thresholds}
    assert before - after == {f"Processor.original exceeds {n} lines": 1 for n in thresholds}


def test_broad_catches_and_suppressions_are_scoped():
    assert findings(
        "def load():\n    try: pass\n    except (ValueError,Exception): pass  # type: ignore[attr-defined]\n"
    ) == {"load catches broad exceptions": 1, "load uses # type: ignore[attr-defined]": 1}
