"""A run that drew the offense's foul enforced behind its end is credited to the spot of the foul (ESPN's box)."""

from functools import lru_cache

import polars as pl
import pytest

from tests.cfb.test_cfb_text_features import _processed

pytestmark = pytest.mark.filterwarnings(
    r"ignore:CFB game \d+. no pregame spread is available:sportsdataverse.errors.DefaultOddsWarning"
)

# play id -> yds_rushed, read from the 2025 vendor text of summary_401752753.json (ESPN's box agrees)
_PINNED = {
    # "#4 M.Washington rush right for 14 yards gain (7) to the ARK39 ... PENALTY ARK Holding ... 10 yards from
    # ARK32 to ARK22": 7 to the spot of the foul, not 14
    401752753727: 7,
    # "#10 T.Green rush right for 13 yards gain (3) to the ARK45 ... PENALTY ARK Holding ...": 3
    401752753801: 3,
    # "#4 M.Washington rush left for 10 yards gain ...", no foul: unchanged
    40175275319: 10,
}


@lru_cache(maxsize=None)
def _plays() -> pl.DataFrame:
    return _processed("summary_401752753.json")


def test_rush_is_credited_to_the_spot_of_the_foul():
    rows = _plays().filter(pl.col("id").cast(pl.Int64).is_in(list(_PINNED)))
    assert {int(i): y for i, y in rows.select("id", "yds_rushed").iter_rows()} == _PINNED
