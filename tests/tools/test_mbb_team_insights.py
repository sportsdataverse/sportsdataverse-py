"""Most needed player, keys to victory, neutral court (``tools/models/mbb_team_insights``), on the blended rating's real fixtures.

One conference's games say nothing about the forecast itself: ``result.json`` does. These hold the table to the tested formula.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from tools.models.cbb_blended_rating import run
from tools.models.cbb_blended_rating.data import DATASETS, build_season, person_bridge
from tools.models.cbb_blended_rating.fit import look_at
from tools.models.cbb_blended_rating.model import blend
from tools.models.mbb_team_insights import needed, study

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures/cbb_blended_rating"


@pytest.fixture(scope="module")
def rated():
    frames = {d: pl.read_parquet(FIXTURES / f"{d}_2019.parquet") for d in DATASETS}
    changes = run.name_changes("mens")
    season = build_season(2019, frames, person_bridge([frames["team_rosters"]], changes), changes)
    k = study.constants()
    look = look_at(season, season, k, None, [])
    return season, blend(season, look.features, look.team, k.starting, k)


def test_the_table_is_the_tested_formula(rated):
    season, rating = rated
    teams = season.box.select("team").unique().with_columns(espn_team_id=pl.col("team"), poss=pl.lit(70.0))
    table = needed.need_table(season, rating, 0.75, teams)
    assert table.height > 50 and table["team"].n_unique() == 10
    assert table["person_id"].is_unique().all() and table["points"].is_sorted(descending=True)
    assert table["mpg"].min() >= 15 and (table["games"] * 2 >= table["team_games"]).all()

    # the top man by hand: every teammate counts, by his room under 36 minutes
    top = table.row(0, named=True)
    played = season.box.filter(pl.col("team") == top["team"]).group_by("person_id").agg(pl.col("minutes").mean())
    mates = played.join(rating.players.select("person_id", "rapm_net"), on="person_id").filter(
        (pl.col("minutes") >= 5) & (pl.col("person_id") != top["person_id"])
    )
    room = np.clip(36 - mates["minutes"].to_numpy(), 0, None)
    theirs = float((room * mates["rapm_net"].to_numpy()).sum() / room.sum())
    assert top["per_100"] == pytest.approx(0.75 * top["mpg"] / 40 * (top["rating"] - theirs), abs=1e-9)
    assert top["points"] == pytest.approx(0.7 * top["per_100"], abs=1e-9)


def test_the_check_cannot_be_scored_twice():
    """A second look at 2023 to 2026 would be choosing on them."""
    assert study.RESULT.exists()
    with pytest.raises(SystemExit):
        study.check(Path("nowhere"))
    with pytest.raises(SystemExit):
        study.tune(Path("nowhere"))


def test_what_the_page_uses_is_what_passed():
    frozen, result = (json.loads(p.read_text(encoding="utf-8")) for p in (study.FROZEN, study.RESULT))
    assert frozen["player"]["chosen"] == result["player"]["chosen"] == "room"
    assert [result[k]["pass"] for k in ("player", "keys", "court")] == [True, False, True]
    assert result["court"]["crowd"]["log"]["pass"] and not result["court"]["crowd"]["fill"]["pass"]


def test_a_team_without_room_still_has_a_forecast(rated):
    """Seven regulars at 36 minutes or more leave no teammate with room: their minutes weigh them instead."""
    season, rating = rated
    known = study.known_players(season).join(
        rating.players.select("person_id", "team", "rapm_net"), on=["person_id", "team"]
    )
    one = known.filter(pl.col("team") == known["team"].sort()[0]).with_columns(
        mpg=pl.lit(36.5), season=pl.lit(2019), cutoff=pl.lit(None, dtype=pl.Date)
    )
    out = study.losses(one)
    assert out["room_"].is_finite().all()
    assert out["room_"].to_list() == pytest.approx(out["team_"].to_list())
