"""BB-D21: college situational splits, on committed real captures.

Fixtures (none synthetic; README in ``tests/fixtures/bb_situational``): every 2024-25 game of
Michigan State and Purdue (``ncaa_mbb_possessions_2025``, 72 contests) and of UCLA and USC
(``ncaa_wbb_possessions_2025``, 69 contests, 10-minute quarters), the published 2025 ratings of
both leagues (``ncaa_ratings_2025``), and BB-D3's ESPN schedules
(``bb_team_season_rates/{mbb,wbb}_schedule_2025``) for ``neutral_site``.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.situational_splits import FAMILIES, SHOOTING_COUNTS, situational_team_schema
from sportsdataverse.mbb import mbb_loaders
from sportsdataverse.mbb.mbb_situational import (
    COUNT_COLUMNS,
    _qualified_ratings,
    mbb_situational_lineup,
    mbb_situational_player,
    mbb_situational_team,
    mbb_situational_team_games,
    ncaa_situation_rows,
    ncaa_team_game_counts,
)
from sportsdataverse.mbb.mbb_team_season_rates import ncaa_possession_rate_rows, ncaa_team_box_count_rows
from sportsdataverse.wbb import wbb_loaders
from sportsdataverse.wbb.wbb_situational import wbb_situational_team, wbb_situational_team_games

# The package re-exports the functions under the modules' names, so import the modules themselves.
mbb_team_season_rates = importlib.import_module("sportsdataverse.mbb.mbb_team_season_rates")
mbb_team_strength = importlib.import_module("sportsdataverse.mbb.mbb_team_strength")
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SIT = FIXTURES / "bb_situational"
SUMS = ["poss", "opp_poss", "pts", "opp_pts", "seconds"]
SHOOTING = [*SHOOTING_COUNTS, *(f"opp_{c}" for c in SHOOTING_COUNTS)]
#: league -> the two teams whose every game the fixture holds (ESPN ids).
TEAMS = {"mens": (127, 2509), "womens": (26, 30)}
_LG = {"mens": "mbb", "womens": "wbb"}


def _releases(league: str) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    lg = _LG[league]
    poss = pl.read_parquet(SIT / f"ncaa_{lg}_possessions_2025.parquet")
    sched = pl.read_parquet(FIXTURES / "bb_team_season_rates" / f"{lg}_schedule_2025.parquet")
    ratings = pl.read_parquet(SIT / "ncaa_ratings_2025.parquet").filter(league=league).drop("league")
    return poss, sched, ratings


def _pbp(league: str) -> pl.DataFrame:
    return pl.read_parquet(SIT / f"ncaa_{_LG[league]}_pbp_2025.parquet")


def _patch(mp: pytest.MonkeyPatch, league: str) -> None:
    poss, sched, ratings = _releases(league)
    pbp = _pbp(league)

    def frame(f: pl.DataFrame):  # type: ignore[no-untyped-def]
        def load(seasons: int | list[int]) -> pl.DataFrame:
            assert seasons in (2025, [2025]), seasons
            return f

        return load

    if league == "mens":
        mp.setattr(mbb_team_season_rates, "load_ncaa_mbb_possessions", frame(poss))
        mp.setattr(mbb_team_season_rates, "load_mbb_schedule", frame(sched))
        mp.setattr(mbb_team_strength, "load_mbb_ratings", frame(ratings))
        mp.setattr(mbb_loaders, "load_ncaa_mbb_pbp", frame(pbp))
    else:
        mp.setattr(wbb_loaders, "load_ncaa_wbb_possessions", frame(poss))
        mp.setattr(wbb_loaders, "load_wbb_schedule", frame(sched))
        mp.setattr(wbb_loaders, "load_wbb_ratings", frame(ratings))
        mp.setattr(wbb_loaders, "load_ncaa_wbb_pbp", frame(pbp))


@pytest.fixture(scope="module")
def mens() -> dict[str, pl.DataFrame]:
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, "mens")
        return {
            "team": mbb_situational_team(2025),
            "player": mbb_situational_player(2025),
            "lineup": mbb_situational_lineup(2025),
        }


@pytest.fixture(scope="module")
def womens() -> pl.DataFrame:
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, "womens")
        return wbb_situational_team(2025)


def _ours(team: pl.DataFrame, league: str) -> pl.DataFrame:
    return team.filter(pl.col("team_id").is_in(TEAMS[league]))


def test_families_and_periods(mens: dict[str, pl.DataFrame], womens: pl.DataFrame) -> None:
    """Men play halves, women quarters (no overtime in these 69); the play-by-play gives teams the ``chance`` family."""
    for team, periods in ((mens["team"], {"p1", "p2", "ot"}), (womens, {"p1", "p2", "p3", "p4"})):
        assert dict(team.schema) == situational_team_schema()
        assert set(team["family"]) == set(FAMILIES)
        assert set(team.filter(family="period")["split"]) == periods
    for name in ("player", "lineup"):  # these don't read the play-by-play, and the possessions have no flag
        assert set(mens[name]["family"]) == set(FAMILIES) - {"chance"}
    # both teams played neutral-site games (conference tournament, November events)
    for team, league in ((mens["team"], "mens"), (womens, "womens")):
        neutral = _ours(team, league).filter(split="neutral")
        assert neutral.height == 2 and (neutral["games"] > 0).all()


@pytest.mark.parametrize(
    ("name", "entity"),
    [("team", ["team_id"]), ("player", ["team_id", "player_id"]), ("lineup", ["team_id", "lineup_id"])],
)
def test_every_family_adds_up_to_all(mens: dict[str, pl.DataFrame], name: str, entity: list[str]) -> None:
    frame = mens[name]
    keys = ["season", *entity]
    parts = frame.filter(pl.col("family") != "all").group_by([*keys, "family"]).agg(pl.col(SUMS).sum())
    whole = frame.filter(family="all").select(*keys, *[pl.col(c).alias(f"{c}_all") for c in SUMS])
    j = parts.join(whole, on=keys, how="left", validate="m:1")
    assert j.height == whole.height * (len(FAMILIES) - (1 if name == "team" else 2))  # chance is the team's only
    for c in SUMS:
        assert (j[c] - j[f"{c}_all"]).abs().max() <= 1e-6, (name, c)


def test_womens_family_adds_up(womens: pl.DataFrame) -> None:
    parts = womens.filter(pl.col("family") != "all").group_by("team_id", "family").agg(pl.col(SUMS).sum())
    whole = womens.filter(family="all").select("team_id", *[pl.col(c).alias(f"{c}_all") for c in SUMS])
    j = parts.join(whole, on="team_id", validate="m:1")
    assert j.height == whole.height * (len(FAMILIES) - 1)
    for c in SUMS:
        assert (j[c] - j[f"{c}_all"]).abs().max() <= 1e-6, c


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_shots_and_turnovers_are_the_team_box(mens: dict[str, pl.DataFrame], womens: pl.DataFrame, league: str) -> None:
    """The ``all`` row's counts are stats.ncaa.org's own team box, and every family's add up to them.

    All but a few free throws (at most 8 a team-season): a technical's belong to no possession.
    """
    team = mens["team"] if league == "mens" else womens
    box = ncaa_team_box_count_rows(
        pl.read_parquet(FIXTURES / "bb_team_season_rates" / f"ncaa_{_LG[league]}_team_box_2025.parquet")
    )
    contests = _pbp(league)["contest_id"].cast(pl.Utf8).unique()
    counts = ["fga", "fgm", "fg3m", "tov", "fta", "ftm"]
    box = box.filter(pl.col("game_id").is_in(contests.implode()))
    whole = team.filter(family="all")
    allowed = box.group_by(pl.col("defense_team_id").alias("team_id")).agg(pl.col(counts).sum())
    theirs = whole.join(allowed, on="team_id", suffix="_box", validate="1:1")
    assert theirs.height == whole.height
    for c in counts[:4]:
        assert (theirs[f"opp_{c}"] == theirs[f"{c}_box"]).all(), c
    own = box.group_by(pl.col("offense_team_id").alias("team_id")).agg(pl.col(counts).sum())
    j = whole.join(own, on="team_id", suffix="_box", validate="1:1")
    assert j.height == whole.height == {"mens": 45, "womens": 44}[league]
    for c in counts[:4]:
        assert (j[c] == j[f"{c}_box"]).all(), c
    for c in counts[4:]:
        gap = j[f"{c}_box"] - j[c]
        assert 0 <= gap.min() <= gap.max() <= {"mens": 8, "womens": 2}[league], c
    parts = team.filter(pl.col("family") != "all").group_by("team_id", "family").agg(pl.col(SHOOTING).sum())
    k = parts.join(whole, on="team_id", suffix="_all", validate="m:1")
    for c in SHOOTING:
        assert (k[c] == k[f"{c}_all"]).all(), c
    # a second chance takes a miss, so more shots than possessions; a first chance can't have two
    chance = team.filter(family="chance").group_by("split").agg(pl.col("poss", "fga").sum())
    shots = {r["split"]: r["fga"] / r["poss"] for r in chance.iter_rows(named=True)}
    assert shots["second_chance"] > 1.5 and shots["first_chance"] < 1


def test_without_play_by_play_the_shots_are_null() -> None:
    """A season whose play-by-play is not published keeps its splits: null shots and turnovers, no ``chance``."""
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, "mens")
        full = mbb_situational_team(2025)
        mp.setattr(mbb_loaders, "load_ncaa_mbb_pbp", lambda seasons: pl.DataFrame())
        bare = mbb_situational_team(2025)
        games = mbb_situational_team_games(2025)
    rest = full.filter(pl.col("family") != "chance")
    assert bare.drop(SHOOTING).equals(rest.drop(SHOOTING))
    assert all(bare.filter(family="all")[c].null_count() == 45 for c in SHOOTING)
    assert games.height > 0 and games["fga"].null_count() == games.height


def test_all_is_bb_d3s_possessions(mens: dict[str, pl.DataFrame]) -> None:
    """The ``all`` row counts exactly BB-D3's possession rows, and the flag families the release's flags."""
    poss, sched, _ = _releases("mens")
    rows = ncaa_possession_rate_rows(poss, sched)
    team = _ours(mens["team"], "mens")
    for tid in TEAMS["mens"]:
        whole = team.filter(team_id=tid, split="all").row(0, named=True)
        assert whole["poss"] == rows.filter(offense_team_id=tid).height
        assert whole["pts"] == rows.filter(offense_team_id=tid)["points"].sum()
        assert whole["opp_poss"] == rows.filter(defense_team_id=tid).height
    flags = ncaa_situation_rows(poss, sched)
    league = mens["team"].group_by("split").agg(pl.col("poss").sum())
    got = {r["split"]: r["poss"] for r in league.iter_rows(named=True)}
    on = flags.filter(pl.col("offense_team_id").is_not_null())
    assert got["transition"] == on["is_transition"].sum() > 0
    assert got["garbage_time"] == on["is_garbage_time"].sum() > 0


def test_players_are_five_times_the_team(mens: dict[str, pl.DataFrame]) -> None:
    keys = ["team_id", "family", "split"]
    players = mens["player"].group_by(keys).agg(pl.col("poss", "opp_poss").sum())
    team = _ours(mens["team"], "mens").filter(pl.col("family") != "chance")
    j = players.join(team, on=keys, how="inner", validate="1:1", suffix="_team")
    assert j.height == team.height
    ratio = (j["poss"] + j["opp_poss"]).sum() / (j["poss_team"] + j["opp_poss_team"]).sum()
    assert 4.99 <= ratio <= 5.0, ratio
    assert mens["player"].schema["player_id"] == pl.Utf8
    # each side's own players: Michigan State used 13 and Purdue 16, not their opponents' hundreds
    roster = mens["player"].filter(split="all").group_by("team_id").agg(pl.col("player_id").n_unique().alias("n"))
    assert dict(roster.filter(pl.col("team_id").is_in(TEAMS["mens"])).iter_rows()) == {127: 13, 2509: 16}


def test_vs_top_is_the_qualified_top_25() -> None:
    """``vs_top`` is a published top-25 team; a team with under half the most games is never ranked."""
    poss, sched, ratings = _releases("mens")
    q = _qualified_ratings(ratings)
    assert q.height == 364 < ratings.height  # the 336 non-D1 rows (a game or two each) are out
    top = q.sort("adj_net_rtg", descending=True).head(25)["team_id"]
    rows = ncaa_situation_rows(poss, sched)
    for tid in TEAMS["mens"]:
        opp = rows.filter(offense_team_id=tid).select("game_id", "defense_team_id").unique()
        expect = opp["defense_team_id"].is_in(top.implode()).sum()
        with pytest.MonkeyPatch.context() as mp:
            _patch(mp, "mens")
            team = mbb_situational_team(2025)
        got = team.filter(team_id=tid, split="vs_top")["games"].item()
        assert got == expect > 0


def test_errors() -> None:
    with pytest.raises(ValueError, match="league"):
        mbb_situational_team(2025, league="coed")
    with pytest.raises(ValueError, match="top_n"):
        mbb_situational_player(2025, top_n=0)


def test_team_games_add_up_to_the_season(mens: dict[str, pl.DataFrame], womens: pl.DataFrame) -> None:
    """Q27 on college: the per-game situational rows summed over a split are the season row."""
    from tests.nba.test_nba_situational import assert_situational_games_add_up

    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, "mens")
        men = mbb_situational_team_games(2025)
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, "womens")
        women = wbb_situational_team_games(2025)
    assert_situational_games_add_up(men.drop(COUNT_COLUMNS), mens["team"])
    assert_situational_games_add_up(women.drop(COUNT_COLUMNS), womens)
    # every game of the two fixture teams has an all row for them
    for league, frame in (("mens", men), ("womens", women)):
        for team in TEAMS[league]:
            season_games = _ours(mens["team"] if league == "mens" else womens, league)
            n = season_games.filter(team_id=team, family="all")["games"].item()
            assert frame.filter(team_id=team, family="all").height == n


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_event_counts_are_the_team_box(league: str) -> None:
    """Q6: the events summed per team-game are stats.ncaa.org's own team box, every count, every game."""
    counts = ncaa_team_game_counts(_pbp(league))
    box = ncaa_team_box_count_rows(
        pl.read_parquet(FIXTURES / "bb_team_season_rates" / f"ncaa_{_LG[league]}_team_box_2025.parquet")
    )
    whole = counts.filter(family="all")
    j = whole.join(
        box.rename({"offense_team_id": "team_id"}), on=["season", "game_id", "team_id"], suffix="_box", validate="1:1"
    )
    assert j.height == whole.height  # every team-game the events have: 144 men's, 138 women's
    for c in ("fga", "fgm", "fg3m", "fta", "oreb", "tov"):
        assert (j[c] == j[f"{c}_box"]).all(), c
    # garbage time out and in add up to the whole game (every fixture event is flagged)
    assert _pbp(league)["is_garbage_time"].null_count() == 0
    split = counts.filter(family="garbage").group_by("season", "game_id", "team_id").agg(pl.col(COUNT_COLUMNS).sum())
    k = whole.join(split, on=["season", "game_id", "team_id"], suffix="_g", validate="1:1")
    assert k.height == whole.height
    for c in COUNT_COLUMNS:
        assert (k[c] == k[f"{c}_g"]).all(), c
    assert counts.filter(split="garbage_time").height > 0  # some of these games had garbage time


@pytest.mark.parametrize("league", ["mens", "womens"])
def test_team_games_carry_garbage_out_counts(league: str) -> None:
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, league)
        games = (mbb_situational_team_games if league == "mens" else wbb_situational_team_games)(2025)
    assert list(games.columns[-len(COUNT_COLUMNS) :]) == list(COUNT_COLUMNS)
    counted = pl.col("family").is_in(["all", "garbage"])
    assert games.filter(~counted).select(pl.col(COUNT_COLUMNS).is_null().all()).row(0) == (True,) * 9
    ours = _ours(games.filter(counted), league)
    assert ours.select(pl.col(COUNT_COLUMNS).is_not_null().all()).row(0) == (True,) * 9
    # the published row is the event sum for that team, game and split
    want = ncaa_team_game_counts(_pbp(league))
    j = ours.join(want, on=["season", "game_id", "team_id", "family", "split"], suffix="_w", validate="1:1")
    assert j.height == ours.height
    for c in COUNT_COLUMNS:
        assert (j[c] == j[f"{c}_w"]).all(), c
    # the counts' points are the team's own scoring; the possession credit can differ by a basket
    pts = 2 * pl.col("fgm") + pl.col("fg3m") + pl.col("ftm")
    gap = ours.filter(family="all").select((pts - pl.col("pts")).abs())
    assert gap.to_series().max() <= 3


def test_counts_input_errors() -> None:
    with pytest.raises(KeyError, match="shot_value"):
        ncaa_team_game_counts(_pbp("mens").drop("shot_value"))
    assert dict(ncaa_team_game_counts(_pbp("mens").head(0)).schema)["fga"] == pl.Int64
