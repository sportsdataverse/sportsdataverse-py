"""Era-aware clock/half regression tests for espn_wbb_pbp (wehoop#39 sibling).

NCAA women's basketball played 2x20-minute halves through 2014-15 and
10-minute quarters from 2015-16 (ESPN season year 2016).
"""

import polars as pl
import pytest

from sportsdataverse.wbb import espn_wbb_pbp
from tests.conftest import skip_if_no_live


def _plays(game_id: int) -> pl.DataFrame:
    plays = espn_wbb_pbp(game_id=game_id, return_parsed=False)["plays"]
    if not plays:
        pytest.skip(f"ESPN returned no plays for {game_id}")
    return pl.from_dicts(plays)


@skip_if_no_live
def test_wbb_pre2016_halves_model() -> None:
    df = _plays(400595044)  # 2014-15 season game
    p1 = df.filter(pl.col("period.number") == 1)
    p2 = df.filter(pl.col("period.number") == 2)
    assert p1.get_column("half").unique().to_list() == [1]
    assert p2.get_column("half").unique().to_list() == [2]
    assert p1.get_column("start.game_seconds_remaining").max() == 2400
    assert p2.get_column("start.game_seconds_remaining").max() <= 1200
    assert p1.get_column("start.half_seconds_remaining").max() <= 1200
    assert p1.get_column("start.quarter_seconds_remaining").max() <= 1200


@skip_if_no_live
def test_wbb_2016plus_quarters_model_unchanged() -> None:
    df = _plays(401596715)  # 2023-24 season game
    p2 = df.filter(pl.col("period.number") == 2)
    assert p2.get_column("half").unique().to_list() == [1]
    assert p2.get_column("start.game_seconds_remaining").max() <= 1800


def test_recorded_wbb_periods_and_season_fallback():
    import gzip
    import json
    from pathlib import Path
    from sportsdataverse._espn_basketball_pbp import _uses_halves
    from sportsdataverse.wbb.wbb_pbp import helper_wbb_pbp

    path = Path(__file__).parents[1] / "basketball/fixtures/ncaa_parity/espn_wbb_401906979.json.gz"
    raw = json.loads(gzip.decompress(path.read_bytes()))
    assert not _uses_halves(raw, 2016)
    raw["format"]["regulation"]["periods"] = "4"
    assert not _uses_halves(raw, 2016)
    raw["format"]["regulation"]["periods"] = "2"
    with pytest.warns(UserWarning, match="explicit format"):
        assert _uses_halves(raw, 2016)
    del raw["format"]
    plays = helper_wbb_pbp(401906979, raw)["plays"]
    assert max(p["qtr"] for p in plays) == 4
    for p in plays:
        clock = p["clock.minutes"] * 60 + p["clock.seconds"]
        assert p["start.game_seconds_remaining"] == clock + 600 * max(0, 4 - p["qtr"])
