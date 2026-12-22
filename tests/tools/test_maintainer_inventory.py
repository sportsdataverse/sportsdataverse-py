"""An inventory refresh may only replace its marked section."""

import pytest

from tools.maintainer_inventory import END, ROOT, START, render, update


def test_refresh_is_idempotent_and_preserves_history():
    before = f"Dated review\n{START}\nold\n{END}\nOriginal notes\n"
    current = render(ROOT)
    refreshed = update(before, current)
    assert refreshed == f"Dated review\n{current}\nOriginal notes\n"
    assert "package root" in current
    assert update(refreshed, current) == refreshed


@pytest.mark.parametrize("body", [START, END, END + START, START + END + START])
def test_ambiguous_markers_are_rejected(body):
    with pytest.raises(ValueError, match="markers"):
        update(body, "replacement")
