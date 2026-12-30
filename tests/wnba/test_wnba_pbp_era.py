"""Era-aware clock/half regression tests for espn_wnba_pbp (wehoop#39).

WNBA played 2x20-minute halves through 2005 and 10-minute quarters from 2006.
"""

import polars as pl
import pytest

from sportsdataverse.wnba import espn_wnba_pbp
from tests.conftest import skip_if_no_live


def _plays(game_id: int) -> pl.DataFrame:
    plays = espn_wnba_pbp(game_id=game_id, return_parsed=False)["plays"]
    if not plays:
        pytest.skip(f"ESPN returned no plays for {game_id}")
    return pl.from_dicts(plays)


@skip_if_no_live
def test_wnba_pre2006_halves_model() -> None:
    df = _plays(250506017)  # 2005 regular-season game
    p1 = df.filter(pl.col("period.number") == 1)
    p2 = df.filter(pl.col("period.number") == 2)
    assert p1.get_column("half").unique().to_list() == [1]
    assert p2.get_column("half").unique().to_list() == [2]
    assert p1.get_column("start.game_seconds_remaining").max() == 2400
    assert p2.get_column("start.game_seconds_remaining").max() <= 1200
    assert p1.get_column("start.half_seconds_remaining").max() <= 1200
    assert p1.get_column("start.quarter_seconds_remaining").max() <= 1200


@skip_if_no_live
def test_wnba_2006plus_quarters_model_unchanged() -> None:
    df = _plays(401649378)  # 2024 regular-season game
    p2 = df.filter(pl.col("period.number") == 2)
    assert p2.get_column("half").unique().to_list() == [1]
    assert p2.get_column("start.game_seconds_remaining").max() <= 1800


def test_recorded_wnba_periods_and_season_fallback():
    import gzip
    import json
    from pathlib import Path
    from sportsdataverse._espn_basketball_pbp import _uses_halves
    from sportsdataverse.wnba.wnba_pbp import helper_wnba_pbp

    path = Path(__file__).parents[1] / "basketball/fixtures/parity/espn_wnba_401918020.json.gz"
    raw = json.loads(gzip.decompress(path.read_bytes()))
    assert not _uses_halves(raw, 2006)
    raw["format"]["regulation"]["periods"] = "4"
    assert not _uses_halves(raw, 2006)
    raw["format"]["regulation"]["periods"] = "2"
    with pytest.warns(UserWarning, match="explicit format"):
        assert _uses_halves(raw, 2006)
    del raw["format"]
    plays = helper_wnba_pbp(401918020, raw)["plays"]
    assert max(p["qtr"] for p in plays) == 5
    for p in plays:
        clock = p["clock.minutes"] * 60 + p["clock.seconds"]
        assert p["start.game_seconds_remaining"] == clock + 600 * max(0, 4 - p["qtr"])
