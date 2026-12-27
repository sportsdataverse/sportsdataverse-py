"""Check the odds warning of a captured game without silencing other warnings."""

import re
import warnings
from collections.abc import Iterator
from contextlib import contextmanager

import pytest

from sportsdataverse.errors import DefaultOddsWarning


@contextmanager
def captured_odds(game_id: int, *, has_market: bool = False) -> Iterator[None]:
    """Require this fixture's exact default warning, or no warning for games with odds."""
    # test_cfb_pbp_offline.py::test_default_odds_warn covers the persisted-odds path too.
    if has_market:
        with warnings.catch_warnings():
            warnings.simplefilter("error", DefaultOddsWarning)
            yield
        return
    expected = (
        f"CFB game {game_id}: no pregame spread is available (odds_source='default', gameSpreadAvailable=False); "
        "EPA/WP use spread 2.5 / total 55.5, which no market set. Make it an error with "
        "warnings.simplefilter('error', DefaultOddsWarning)."
    )
    with pytest.warns(DefaultOddsWarning, match=r"\A" + re.escape(expected) + r"\Z"):
        yield
