"""BB-D3: men's and women's college season team rates from possessions, on committed real captures.

Fixtures (``tests/fixtures/bb_team_season_rates``, README there; none synthetic): every 2024-25
game of a Big Ten team (18 men's, 18 women's) from the ``ncaa_{mbb,wbb}_possessions`` and
``ncaa_{mbb,wbb}_team_box`` releases, and those games' rows of the ESPN schedule
(``neutral_site``). The non-conference opponents play one to three of these games each, so they
are in the table but below the ranking gate.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.rate_gates import TEAM_MIN_N
from sportsdataverse._common.team_season_rates import SPLITS, TEAM_GAME_POSSESSIONS_SCHEMA, TEAM_SEASON_RATES_SCHEMA

RATES = Path(__file__).resolve().parents[1] / "fixtures" / "bb_team_season_rates"
# The package re-exports the function under the module's name, so import the module itself.
mod = importlib.import_module("sportsdataverse.mbb.mbb_team_season_rates")
FOUR_FACTORS = ("efg_pct", "tov_pct", "orb_pct", "ft_rate", "opp_efg_pct", "opp_tov_pct", "opp_orb_pct", "opp_ft_rate")


def _loader(name: str):  # type: ignore[no-untyped-def]
    frame = pl.read_parquet(RATES / name)

    def load(seasons: object) -> pl.DataFrame:
        assert seasons == 2025, seasons
        return frame

    return load


def _rates(lg: str) -> pl.DataFrame:
    with pytest.MonkeyPatch.context() as mp:
        if lg == "mbb":
            mp.setattr(mod, "load_ncaa_mbb_possessions", _loader("ncaa_mbb_possessions_2025.parquet"))
            mp.setattr(mod, "load_ncaa_mbb_team_box", _loader("ncaa_mbb_team_box_2025.parquet"))
            mp.setattr(mod, "load_mbb_schedule", _loader("mbb_schedule_2025.parquet"))
            return mod.mbb_team_season_rates(2025)
        from sportsdataverse.wbb import wbb_loaders
        from sportsdataverse.wbb.wbb_team_season_rates import wbb_team_season_rates

        mp.setattr(wbb_loaders, "load_ncaa_wbb_possessions", _loader("ncaa_wbb_possessions_2025.parquet"))
        mp.setattr(wbb_loaders, "load_ncaa_wbb_team_box", _loader("ncaa_wbb_team_box_2025.parquet"))
        mp.setattr(wbb_loaders, "load_wbb_schedule", _loader("wbb_schedule_2025.parquet"))
        return wbb_team_season_rates(2025)


@pytest.fixture(scope="module", params=["mbb", "wbb"])
def college(request: pytest.FixtureRequest) -> tuple[str, pl.DataFrame]:
    return request.param, _rates(request.param)


def _big_ten(lg: str) -> pl.Series:
    """The 18 Big Ten teams: in every fixture game is one, so only they have 20+ team-box rows."""
    box = pl.read_parquet(RATES / f"ncaa_{lg}_team_box_2025.parquet")
    games = box.group_by(pl.col("team_espn_team_id").cast(pl.Int64).alias("team_id")).agg(pl.len().alias("n"))
    return games.filter(pl.col("n") >= 20)["team_id"].sort()


def test_schema_and_cohort(college: tuple[str, pl.DataFrame]) -> None:
    lg, rates = college
    assert dict(rates.schema) == TEAM_SEASON_RATES_SCHEMA
    assert rates.group_by("split").len().height == len(SPLITS)
    big_ten = _big_ten(lg)
    assert big_ten.len() == 18
    ranked = rates.filter((pl.col("split") == "all") & pl.col("net_rtg_rank").is_not_null())
    # Only the Big Ten teams clear the half-the-most-games gate; their opponents get null ranks.
    assert ranked["team_id"].sort().to_list() == big_ten.to_list()
    assert ranked["net_rtg_pct"].max() == pytest.approx(100 * 18 / 19)
    assert rates.filter(split="all").height > 18


def test_neutral_site_games_are_neither_home_nor_away(college: tuple[str, pl.DataFrame]) -> None:
    lg, rates = college
    wide = rates.pivot(on="split", index="team_id", values="games").filter(
        pl.col("team_id").is_in(_big_ten(lg).implode())
    )
    sched = pl.read_parquet(RATES / f"{lg}_schedule_2025.parquet").filter(pl.col("neutral_site"))
    neutral = pl.concat(
        [sched.select(pl.col("home_id").alias("team_id")), sched.select(pl.col("away_id").alias("team_id"))]
    )
    neutral = neutral.group_by(pl.col("team_id").cast(pl.Int64)).agg(pl.len().alias("neutral"))
    j = wide.join(neutral, on="team_id", how="left").with_columns(pl.col("neutral").fill_null(0))
    assert j["neutral"].sum() > 18  # every Big Ten tournament game is neutral
    assert (j["home"] + j["away"] + j["neutral"] == j["all"]).all()


def test_four_factors_are_game_level(college: tuple[str, pl.DataFrame]) -> None:
    lg, rates = college
    bt = rates.filter(pl.col("team_id").is_in(_big_ten(lg).implode()))
    clutch = bt.filter(split="clutch")
    assert clutch.select(pl.col(c).is_null().all() for c in FOUR_FACTORS).row(0) == (True,) * len(FOUR_FACTORS)
    assert (clutch["efg_pct_n"] == 0).all()
    for split in ("all", "home", "away", "close"):
        s = bt.filter(split=split)
        assert s.select(pl.col(c).is_not_null().all() for c in FOUR_FACTORS).row(0) == (True,) * len(FOUR_FACTORS)
    all_ = bt.filter(split="all")
    assert all_["efg_pct"].is_between(0.40, 0.62).all()
    assert all_["tov_pct"].is_between(0.10, 0.30).all()
    assert all_["orb_pct"].is_between(0.15, 0.45).all()


def test_clutch_window_uses_the_final_period(college: tuple[str, pl.DataFrame]) -> None:
    """~6-9 clutch possessions per clutch game: the last 5:00 of the 2nd half / 4th quarter and OT."""
    lg, rates = college
    bt = rates.filter(pl.col("team_id").is_in(_big_ten(lg).implode()))
    clutch = bt.filter(split="clutch")
    per_game = clutch["poss"].sum() / clutch["games"].sum()
    assert 5.0 <= per_game <= 10.0, (lg, per_game)
    wide = bt.pivot(on="split", index="team_id", values="games")
    assert (wide["close"] == wide["clutch"]).all()
    assert (wide["close"] < wide["all"]).all()


def test_for_and_against_balance(college: tuple[str, pl.DataFrame]) -> None:
    lg, rates = college
    all_ = rates.filter(split="all")
    poss = pl.read_parquet(RATES / f"ncaa_{lg}_possessions_2025.parquet")
    # A team's points are the possessions it had the ball, its opponents' the ones it defended.
    by_team = poss.group_by(pl.col("poss_team_espn_team_id").cast(pl.Int64).alias("team_id")).agg(
        pl.col("pts").sum().alias("scored"), pl.len().alias("n")
    )
    j = all_.join(by_team, on="team_id", validate="1:1")
    assert j.height == all_.height
    assert (j["pts"] == j["scored"]).all() and (j["poss"] == j["n"]).all()
    bt = all_.filter(pl.col("team_id").is_in(_big_ten(lg).implode()))
    assert (bt["opp_pts"] != bt["pts"]).all()
    assert bt["net_rtg"].mean() > 0  # the Big Ten outscores its schedule, non-conference included


def test_bad_league_raises() -> None:
    with pytest.raises(ValueError, match="league"):
        mod.mbb_team_season_rates(2025, league="coed")


#: BB-G8's scoring bases -> the rating whose sample and gate rank them.
_BASIS_RATING = {
    "pts_pg": "off_rtg",
    "opp_pts_pg": "def_rtg",
    "plus_minus_pg": "net_rtg",
    "pts_per75": "off_rtg",
    "opp_pts_per75": "def_rtg",
    "plus_minus_per75": "net_rtg",
}


def test_sample_gates_and_level_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each adapter passes its own level, and a rate under that level's gate gets no rank."""
    seen: list[str] = []
    real = mod.team_season_rates

    def spy(*args: object, **kwargs: object) -> pl.DataFrame:
        seen.append(str(kwargs["level"]))
        return real(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(mod, "team_season_rates", spy)
    rated = [c.removesuffix("_rank") for c in TEAM_SEASON_RATES_SCHEMA if c.endswith("_rank")]
    for lg in ("mbb", "wbb"):
        rates = _rates(lg)
        # a BB-G8 scoring basis is gated where its rating is
        gates = {**TEAM_MIN_N[lg], **{m: TEAM_MIN_N[lg][r] for m, r in _BASIS_RATING.items()}}
        for m in rated:
            under = rates.filter(pl.col(f"{m}_n") < gates[m])
            assert under[f"{m}_rank"].null_count() == under.height, (lg, m)
        # the Big Ten's clutch possessions (dozens a team) clear no rating gate
        clutch = rates.filter(split="clutch")
        assert clutch["off_rtg_rank"].null_count() == clutch.height
        assert rates.filter(split="all")["off_rtg_rank"].is_not_null().sum() == 18
    assert seen == ["mbb", "wbb"]


@pytest.mark.parametrize("lg", ["mbb", "wbb"])
def test_scoring_bases_on_the_box_count_path(lg: str) -> None:
    """BB-G8 on college (box four factors): per game over games played, per 75 = 0.75 x per 100."""
    rates = _rates(lg)
    assert (rates["plus_minus"] == rates["pts"] - rates["opp_pts"]).all()
    assert ((rates["plus_minus_pg"] - rates["plus_minus"] / rates["games"]).abs() < 1e-9).all()
    for m, r in (("pts_per75", "off_rtg"), ("opp_pts_per75", "def_rtg"), ("plus_minus_per75", "net_rtg")):
        assert ((rates[m] - 0.75 * rates[r]).abs() < 1e-9).all(), m
        assert rates[m].null_count() == rates[r].null_count(), m  # .all() skips nulls
        assert rates[f"{m}_rank"].equals(rates[f"{r}_rank"]), m
    ranked = rates.filter(pl.col("split") == "all", pl.col("opp_pts_pg_rank").is_not_null())
    assert ranked.height == 18  # the fixture's Big Ten, every one past the def_rtg gate
    assert ranked.filter(pl.col("opp_pts_pg_rank") == 1)["opp_pts_pg"].item() == ranked["opp_pts_pg"].min()


@pytest.mark.parametrize("lg", ["mbb", "wbb"])
def test_games_add_up_to_the_season(lg: str) -> None:
    """Q21 on college: the per-game possession rows summed over a split are the season row."""
    from tests.nba.test_nba_team_season_rates import assert_games_add_up

    with pytest.MonkeyPatch.context() as mp:
        if lg == "mbb":
            mp.setattr(mod, "load_ncaa_mbb_possessions", _loader("ncaa_mbb_possessions_2025.parquet"))
            mp.setattr(mod, "load_mbb_schedule", _loader("mbb_schedule_2025.parquet"))
            games = mod.mbb_team_game_possessions(2025)
        else:
            from sportsdataverse.wbb import wbb_loaders
            from sportsdataverse.wbb.wbb_team_season_rates import wbb_team_game_possessions

            mp.setattr(wbb_loaders, "load_ncaa_wbb_possessions", _loader("ncaa_wbb_possessions_2025.parquet"))
            mp.setattr(wbb_loaders, "load_wbb_schedule", _loader("wbb_schedule_2025.parquet"))
            games = wbb_team_game_possessions(2025)
    # college games carry no season_type column (only the NBA / WNBA frame reads both season types)
    assert_games_add_up(games, _rates(lg), 40, TEAM_GAME_POSSESSIONS_SCHEMA)
    # a Big Ten team's every game is in the fixture: its all rows are its season games
    team = _big_ten(lg)[0]
    assert (
        games.filter(team_id=team, split="all").height == _rates(lg).filter(team_id=team, split="all")["games"].item()
    )


_CANON = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"


def test_possession_box_counts_fill_every_split_clutch_included(monkeypatch: pytest.MonkeyPatch) -> None:
    """With the pbp, each possession carries its own box, so clutch has four factors (null from the team box)."""
    from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_possessions_canonical

    poss = pl.read_parquet(_CANON / "possessions_mbb.parquet")
    pbp = pl.read_parquet(_CANON / "possessions_mbb_pbp.parquet")
    sched = (
        poss.select(pl.col("espn_game_id").cast(pl.Int64).alias("game_id"))
        .unique()
        .with_columns(pl.lit(False).alias("neutral_site"))
    )
    rows = mod.ncaa_possession_rate_rows(poss, sched, pbp=pbp)
    box = ncaa_possessions_canonical(poss, pbp)
    # the counts are each possession's own box, row by row
    want = box.select(
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("poss_num").cast(pl.Int64).alias("possession_number"),
        (pl.col("fg2a") + pl.col("fg3a")).cast(pl.Float64).alias("fga"),
        (pl.col("fg2m") + pl.col("fg3m")).cast(pl.Float64).alias("fgm"),
        *[pl.col(c).cast(pl.Float64) for c in ("fg3m", "fta", "ftm", "oreb", "dreb", "tov")],
    )
    cols = ["game_id", "possession_number", "fga", "fgm", "fg3m", "fta", "ftm", "oreb", "dreb", "tov"]
    assert rows.select(cols).sort("game_id", "possession_number").equals(want.sort("game_id", "possession_number"))
    assert (rows["ff_poss"] == 1.0).all()
    # without the pbp there are none
    assert mod.ncaa_possession_rate_rows(poss, sched)["fga"].null_count() == poss.height
    # wired through: pbp_counts reads the pbp and passes no team-box counts, so clutch gets four factors
    monkeypatch.setattr(mod, "load_ncaa_mbb_possessions", lambda seasons: poss)
    monkeypatch.setattr(mod, "load_mbb_schedule", lambda seasons: sched)
    monkeypatch.setattr(mod, "load_ncaa_mbb_team_box", lambda seasons: pytest.fail("the team box is not read"))
    monkeypatch.setattr(mod, "_league_pbp_loader", lambda league: lambda seasons: pbp)
    rates = mod.mbb_team_season_rates(2026, pbp_counts=True)
    clutch = rates.filter(split="clutch")
    assert clutch.height > 0
    # every clutch team with an attempt has its four factors
    assert clutch.filter(pl.col("efg_pct_n") > 0)["efg_pct"].null_count() == 0
    # the all split's eFG% and TOV% are the pbp's own counts, as the team box's are
    fg = pbp.filter(pl.col("event_result").is_in(["made", "missed"]) & pl.col("shot_value").is_in([2, 3]))
    own = fg.join(
        poss.select("contest_id", "poss_num", pl.col("poss_team_espn_team_id").cast(pl.Int64).alias("team_id")),
        left_on=["contest_id", "possession_number"]
        if "possession_number" in fg.columns
        else ["contest_id", "poss_num"],
        right_on=["contest_id", "poss_num"],
        how="inner",
    ).filter(pl.col("event_team") == pl.col("poss_team"))
    want = own.group_by("team_id").agg(
        (
            (pl.col("event_result") == "made").sum()
            + 0.5 * ((pl.col("event_result") == "made") & (pl.col("shot_value") == 3)).sum()
        )
        .truediv(pl.len())
        .alias("want_efg")
    )
    got = rates.filter(split="all").join(want, on="team_id", how="inner")
    assert got.height > 0
    assert ((got["efg_pct"] - got["want_efg"]).abs() < 1e-12).all()


def test_each_league_reads_its_own_pbp(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
    from sportsdataverse.wbb.wbb_loaders import load_ncaa_wbb_pbp

    assert mod._league_pbp_loader("mens") is load_ncaa_mbb_pbp
    assert mod._league_pbp_loader("womens") is load_ncaa_wbb_pbp
    seen: dict[str, object] = {}

    def spy(seasons: object, **kwargs: object) -> pl.DataFrame:
        seen.update(kwargs)
        return pl.DataFrame()

    monkeypatch.setattr(
        importlib.import_module("sportsdataverse.wbb.wbb_team_season_rates"), "mbb_team_season_rates", spy
    )
    importlib.import_module("sportsdataverse.wbb.wbb_team_season_rates").wbb_team_season_rates(2026, pbp_counts=True)
    assert seen["pbp_counts"] is True and seen["league"] == "womens"


def test_a_pbp_matching_no_possession_raises() -> None:
    poss = pl.read_parquet(_CANON / "possessions_mbb.parquet")
    pbp = pl.read_parquet(_CANON / "possessions_mbb_pbp.parquet")
    sched = (
        poss.select(pl.col("espn_game_id").cast(pl.Int64).alias("game_id"))
        .unique()
        .with_columns(pl.lit(False).alias("neutral_site"))
    )
    other = pbp.with_columns(
        (pl.col("contest_id").cast(pl.Utf8) + "0").cast(pbp.schema["contest_id"]).alias("contest_id")
    )
    with pytest.raises(ValueError, match="matches none of the possessions"):
        mod.ncaa_possession_rate_rows(poss, sched, pbp=other)


def test_a_possession_without_pbp_rows_is_out_of_the_four_factors() -> None:
    poss = pl.read_parquet(_CANON / "possessions_mbb.parquet")
    pbp = pl.read_parquet(_CANON / "possessions_mbb_pbp.parquet")
    sched = (
        poss.select(pl.col("espn_game_id").cast(pl.Int64).alias("game_id"))
        .unique()
        .with_columns(pl.lit(False).alias("neutral_site"))
    )
    gone = poss["contest_id"][0]
    # one contest's pbp missing: its possessions have no box, so no counts and no turnover denominator
    with pytest.warns(UserWarning, match="have no play-by-play rows"):
        rows = mod.ncaa_possession_rate_rows(poss, sched, pbp=pbp.filter(pl.col("contest_id") != gone))
    mine = pl.col("game_id") == str(gone)
    assert rows.filter(mine)["ff_poss"].null_count() == rows.filter(mine).height > 0
    assert rows.filter(mine == False)["ff_poss"].null_count() == 0
