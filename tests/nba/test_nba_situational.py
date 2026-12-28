"""BB-D21: NBA / WNBA situational splits, on committed real captures.

Fixtures (none synthetic; README in ``tests/fixtures/bb_situational``):

* The 2023-24 NBA regular season, 1,230 games: BB-D7's ``bb_possession_flags/nba_possessions_2024``
  (lineups, start types, clocks) and ``nba_pbp_2024``, BB-D3's ``bb_team_season_rates/nba_possessions_2024``
  (made-shot counts) and ``nba_schedule_2024``, and ``bb_situational/nba_second_chance_2024``: the
  same release rows, column-split across the three files.
* Oracles, stats.nba.com 2023-24 Regular Season: the team clutch dashboard
  (``nba_prediction/clutch_team_2024``), the player clutch dashboard (``nba_player_clutch_2024``),
  team points by quarter (``nba_team_period_2024``), second-chance points
  (``nba_team_misc_2024``) and the team totals (``nba_team_base_2024``).
* WNBA 2002, 30 games of the two-halves era (``wnba_possessions_2002`` / ``wnba_schedule_2002`` and
  BB-D7's ``wnba_pbp_2002``).

Every gate is the value observed on these files (the fixture README's last section), rounded toward
the observed value; never lower one to make a change pass. The ``bb-situational`` rows of
``tests/mutants/registry.yaml`` go red here.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.situational_splits import (
    FAMILIES,
    SHOOTING_COUNTS,
    situation_row_schema,
    situational_lineup_schema,
    situational_player_schema,
    situational_team,
    situational_team_game_schema,
    situational_team_games,
    situational_team_schema,
)
from sportsdataverse._common.team_season_rates import _with_clutch, team_season_rates
from sportsdataverse._common.team_strength import RIDGE_LAMBDA, possession_ridge_ratings
from sportsdataverse.nba import nba_loaders
from sportsdataverse.nba.nba_possession_flags import add_possession_flags
from sportsdataverse.nba.nba_situational import (
    nba_situation_rows,
    nba_situational_lineup,
    nba_situational_player,
    nba_situational_team,
    nba_situational_team_games,
)
from sportsdataverse.nba.nba_team_season_rates import nba_possession_rate_rows
from sportsdataverse.wnba import wnba_loaders
from sportsdataverse.wnba.wnba_situational import wnba_situational_team

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SIT = FIXTURES / "bb_situational"
KEY = ["game_id", "period", "possession_number"]
SUMS = ["poss", "opp_poss", "pts", "opp_pts", "seconds"]
SHOOTING = [*SHOOTING_COUNTS, *(f"opp_{c}" for c in SHOOTING_COUNTS)]
_FG = ["fg2a", "fg2m", "fg3a", "fg3m", "fta", "ftm", "oreb", "dreb", "tov"]


def _nba_2024_releases() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """The 2023-24 possessions, pbp and schedule, the possession columns joined back together."""
    flags = pl.read_parquet(FIXTURES / "bb_possession_flags" / "nba_possessions_2024.parquet")
    counts = pl.read_parquet(FIXTURES / "bb_team_season_rates" / "nba_possessions_2024.parquet").select(*KEY, *_FG)
    second = pl.read_parquet(SIT / "nba_second_chance_2024.parquet")
    poss = flags.join(counts, on=KEY, how="inner", validate="1:1").join(second, on=KEY, how="inner", validate="1:1")
    assert poss.height == flags.height == counts.height == second.height
    pbp = pl.read_parquet(FIXTURES / "bb_possession_flags" / "nba_pbp_2024.parquet")
    sched = pl.read_parquet(FIXTURES / "bb_team_season_rates" / "nba_schedule_2024.parquet")
    return poss, pbp, sched


def _patch(
    mp: pytest.MonkeyPatch, module, releases: tuple[pl.DataFrame, ...], names: tuple[str, ...], expect: list[int]
):  # type: ignore[no-untyped-def]
    for name, frame in zip(names, releases):

        def load(seasons: list[int], _frame: pl.DataFrame = frame, _name: str = name) -> pl.DataFrame:
            assert list(seasons) == expect, f"{_name}: called with {seasons}, expected {expect}"
            return _frame

        mp.setattr(module, name, load)


_NBA_LOADERS = ("load_nba_stats_possessions", "load_nba_stats_pbp", "load_nba_stats_schedules")


@pytest.fixture(scope="module")
def releases() -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    return _nba_2024_releases()


@pytest.fixture(scope="module")
def tables(releases: tuple[pl.DataFrame, ...]) -> dict[str, pl.DataFrame]:
    """The three public tables for 2023-24, through the loaders (the NBA loaders take the start year)."""
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, nba_loaders, releases, _NBA_LOADERS, [2023])
        return {
            "team": nba_situational_team(2024),
            "player": nba_situational_player(2024),
            "lineup": nba_situational_lineup(2024),
        }


def test_schemas_and_families(tables: dict[str, pl.DataFrame]) -> None:
    team, player, lineup = tables["team"], tables["player"], tables["lineup"]
    assert dict(team.schema) == situational_team_schema()
    assert dict(player.schema) == situational_player_schema(pl.Int64())
    assert dict(lineup.schema) == situational_lineup_schema(pl.Int64())
    got = team.group_by("family").agg(pl.col("split").unique().sort())
    want = {f: sorted(s) for f, s in FAMILIES.items()}
    # 2023-24's neutral games (Mexico City, Paris, the two Cup semifinals in Las Vegas) make the
    # neutral split; no 2023-24 regular-season game reached a 2nd overtime
    want["venue"] = ["away", "home", "neutral"]
    assert {r["family"]: r["split"] for r in got.iter_rows(named=True)} == want
    assert team.filter(family="all").height == 30
    assert (team.filter(family="all")["games"] == 82).all()


@pytest.mark.parametrize(
    ("name", "entity"),
    [("team", ["team_id"]), ("player", ["team_id", "player_id"]), ("lineup", ["team_id", "lineup_id"])],
)
def test_every_family_adds_up_to_all(tables: dict[str, pl.DataFrame], name: str, entity: list[str]) -> None:
    """leading + tied + trailing = all, p1..p4 + ot = all, ... for every team, player and unit."""
    frame = tables[name]
    keys = ["season", *entity]
    parts = frame.filter(pl.col("family") != "all").group_by([*keys, "family"]).agg(pl.col(SUMS).sum())
    whole = frame.filter(family="all").select(*keys, *[pl.col(c).alias(f"{c}_all") for c in SUMS])
    j = parts.join(whole, on=keys, how="left", validate="m:1")
    assert j.height == whole.height * (len(FAMILIES) - 1)
    for c in SUMS:
        assert (j[c] - j[f"{c}_all"]).abs().max() <= 1e-6, (name, c)


def test_players_are_five_times_the_team(tables: dict[str, pl.DataFrame], releases: tuple[pl.DataFrame, ...]) -> None:
    """Five players on the floor: their sums are five times the team's, but for the sides the source lists short.

    269 offensive sides of 2023-24 name a player twice (four distinct players): each is one
    player-possession short of five, and has no five-man unit.
    """
    slots = [f"off_player_{i}" for i in range(1, 6)]
    distinct = releases[0].select(pl.concat_list(slots).list.drop_nulls().list.unique().list.len().alias("n"))["n"]
    short = int((5 - distinct).sum())
    assert short == 269
    keys = ["team_id", "family", "split"]
    players = tables["player"].group_by(keys).agg(pl.col("poss", "opp_poss", "pts", "opp_pts").sum())
    j = players.join(tables["team"], on=keys, how="inner", validate="1:1", suffix="_team")
    assert j.height == tables["team"].height
    for c in ("poss", "opp_poss", "pts", "opp_pts"):
        assert (j[c] <= 5 * j[f"{c}_team"]).all(), c
    whole = j.filter(split="all")
    assert int((5 * whole["poss_team"] - whole["poss"]).sum()) == short
    units = tables["lineup"].filter(split="all")["poss"].sum()
    assert tables["team"].filter(split="all")["poss"].sum() - units == (distinct < 5).sum()


def test_halves_are_their_quarters(tables: dict[str, pl.DataFrame]) -> None:
    """h1 is the 1st and 2nd quarters, h2 the 3rd and 4th, team by team."""
    wide = (
        tables["team"]
        .filter(pl.col("family").is_in(["period", "half"]))
        .pivot(on="split", index="team_id", values="poss", aggregate_function="first")
    )
    assert (wide["h1"] == wide["p1"] + wide["p2"]).all()
    assert (wide["h2"] == wide["p3"] + wide["p4"]).all()


def test_lineup_ids(tables: dict[str, pl.DataFrame]) -> None:
    unit = tables["lineup"].row(0, named=True)
    ids = [unit[f"player_{i}"] for i in range(1, 6)]
    assert ids == sorted(ids) and len(set(ids)) == 5
    assert unit["lineup_id"] == "-".join(str(i) for i in ids)


def test_clutch_and_venue_are_bb_d3s(tables: dict[str, pl.DataFrame], releases: tuple[pl.DataFrame, ...]) -> None:
    """The clutch, home and away splits are BB-D3's, possession for possession."""
    poss, _, sched = releases
    d3 = team_season_rates(nba_possession_rate_rows(poss, sched), minutes_per_game=48)
    team = tables["team"].filter(pl.col("split").is_in(["clutch", "home", "away"]))
    j = team.join(d3, on=["season", "team_id", "split"], how="inner", validate="1:1", suffix="_d3")
    assert j.height == 90
    for c in ("games", "poss", "opp_poss", "pts", "opp_pts"):
        assert (j[c] == j[f"{c}_d3"]).all(), c


def test_team_clutch_against_stats_nba(tables: dict[str, pl.DataFrame]) -> None:
    """stats.nba.com's team clutch dashboard (last 5:00, within 5): observed 0.997 / 0.992."""
    oracle = pl.read_parquet(FIXTURES / "nba_prediction" / "clutch_team_2024.parquet").with_columns(
        pl.col("team_id").cast(pl.Int64)
    )
    clutch = tables["team"].filter(split="clutch")
    assert clutch.schema["team_id"] == oracle.schema["team_id"]
    j = clutch.join(oracle, on="team_id", how="inner", validate="1:1")
    assert j.height == 30
    assert j.select(pl.corr("poss", "clutch_poss")).item() >= 0.996
    assert j.select(pl.corr("net_rtg", "clutch_net_rating")).item() >= 0.99
    # the level, not only the order. Counting the possession live at 5:00 took stats.nba.com's lead
    # from 23 a team (14 to 29) to 12 (5 to 20); most of the rest is the margin moving inside a
    # possession, which stats.nba.com tracks event by event and we take as the possession starts
    gap = j["clutch_poss"] - j["poss"]
    assert 10.0 <= gap.mean() <= 14.0
    assert gap.min() >= 5 and gap.max() <= 20
    assert abs((j["net_rtg"] - j["clutch_net_rating"]).mean()) <= 0.1


def test_possession_live_at_five_minutes_is_clutch(releases: tuple[pl.DataFrame, ...]) -> None:
    """The possession in play at the 5:00 mark is in the window (owner decision, 2026-11-06).

    2023-24 regular season: 1,154 games have a 4th-quarter possession that starts before 5:00 and
    ends after it; the 328 of them within 5 as they start are clutch, and so 328 of the 8,401
    clutch possessions. A possession that ends exactly at 5:00 (76 of them) is not: the next one
    starts the window.
    """
    poss, _, sched = releases
    rows = _with_clutch(nba_possession_rate_rows(poss, sched))
    late = rows.filter(pl.col("late") & (pl.col("start_clock") > 300))
    live = late.filter(pl.col("end_clock") < 300)
    assert live.height == live["game_id"].n_unique() == 1154
    within = live["start_margin"].abs() <= 5
    assert (live["clutch"] == within).all()
    assert int(within.sum()) == 328
    assert late.filter(pl.col("end_clock") == 300)["clutch"].sum() == 0
    assert late.filter(pl.col("end_clock") == 300).height == 76
    assert rows["clutch"].sum() == 8401


def test_player_clutch_against_stats_nba(tables: dict[str, pl.DataFrame]) -> None:
    """stats.nba.com's player clutch dashboard: observed 443 matched, poss r 0.965, net r 0.937 (150+ poss)."""
    oracle = pl.read_parquet(SIT / "nba_player_clutch_2024.parquet")
    clutch = tables["player"].filter(split="clutch")
    for k in ("season", "player_id", "team_id"):
        assert clutch.schema[k] == oracle.schema[k], k
    j = clutch.join(oracle, on=["season", "team_id", "player_id"], how="inner", validate="1:1")
    assert j.height >= 440
    assert j.select(pl.corr("poss", "poss_right")).item() >= 0.96
    # the oracle's min is per game
    assert j.select(pl.corr("minutes", pl.col("min") * pl.col("gp"))).item() >= 0.96
    regulars = j.filter(pl.col("poss_right") >= 150)
    assert regulars.height >= 130
    assert regulars.select(pl.corr("net_rtg", "net_rating")).item() >= 0.93
    assert (regulars["net_rtg"] - regulars["net_rating"]).abs().median() <= 3.0


def test_quarter_points_against_stats_nba(tables: dict[str, pl.DataFrame]) -> None:
    """Team points by quarter vs stats.nba.com Period=1..4: observed mean |diff| 2.79, max 8 of ~2,400."""
    oracle = pl.read_parquet(SIT / "nba_team_period_2024.parquet")
    mine = (
        tables["team"]
        .filter(family="period")
        .filter(pl.col("split") != "ot")
        .with_columns(pl.col("split").str.slice(1).cast(pl.Int64).alias("period"))
    )
    for k in ("season", "team_id", "period"):
        assert mine.schema[k] == oracle.schema[k], k
    j = mine.join(oracle, on=["season", "team_id", "period"], how="inner", validate="1:1")
    assert j.height == 120
    diff = (j["pts"] - j["pts_right"]).abs()
    assert diff.mean() <= 2.8
    assert diff.max() <= 8
    assert (j["games"] == j["gp"]).all()


def test_second_chance_against_stats_nba(tables: dict[str, pl.DataFrame]) -> None:
    """Second-chance possessions vs stats.nba.com PTS_2ND_CHANCE: observed r 0.998 / 0.997, ratio 1.022.

    The possession's points include any it scored before its offensive rebound (a made first free
    throw), so the split runs about 2% over the official second-chance points.
    """
    oracle = pl.read_parquet(SIT / "nba_team_misc_2024.parquet")
    sc = tables["team"].filter(split="second_chance")
    for k in ("season", "team_id"):
        assert sc.schema[k] == oracle.schema[k], k
    j = sc.join(oracle, on=["season", "team_id"], how="inner", validate="1:1")
    assert j.height == 30
    assert j.select(pl.corr("pts", "pts_2nd_chance")).item() >= 0.995
    assert j.select(pl.corr("opp_pts", "opp_pts_2nd_chance")).item() >= 0.995
    ratio = j["pts"].sum() / j["pts_2nd_chance"].sum()
    assert 1.0 <= ratio <= 1.03, ratio


def test_situational_readback(tables: dict[str, pl.DataFrame]) -> None:
    """Reaggregate raw game sides independently and check all fourteen counts."""
    from tools.validation.situational_readback import assess

    table = tables["team"]
    raw = FIXTURES / "bb_team_season_rates"
    games = pl.read_parquet(raw / "nba_schedule_2024.parquet")
    finals = pl.concat(
        [games.select("season", "game_id", pl.col(side + "_team_id").alias("team_id")) for side in ("home", "away")]
    )
    box = (
        pl.read_parquet(raw / "nba_possessions_2024.parquet")
        .group_by("season", "game_id", pl.col("offense_team_id").alias("team_id"))
        .agg(
            (pl.col("fg2a") + pl.col("fg3a")).sum().alias("fga"),
            (pl.col("fg2m") + pl.col("fg3m")).sum().alias("fgm"),
            pl.col("fg3a", "fg3m", "fta", "ftm", "tov").sum(),
        )
    )
    result = assess(table, box, finals, 2024)
    assert result["games"] == 1230
    assert result["differences"] == []
    # Withhold one real opponent from the audited league, retaining both
    # game-box sides. Missing an eligible team must still fail.
    other = table["team_id"][0]
    eligible = pl.col("team_id") != other
    scope = finals.with_columns(eligible.alias("audit_team"))
    subset = table.filter(eligible)
    assert not assess(subset, box, scope, 2024, scoped=True)["differences"]
    mask = pl.when(eligible).then(pl.col("team_id")).alias("team_id")
    unknown = scope.with_columns(mask)
    masked = box.with_columns(mask)
    assert not assess(subset, masked, unknown, 2024, scoped=True)["differences"]
    with pytest.raises(ValueError, match="coverage"):
        assess(subset.filter(pl.col("team_id") != subset["team_id"][0]), masked, unknown, 2024, scoped=True)
    with pytest.raises(ValueError, match="identity"):
        assess(subset, masked, unknown.with_columns(pl.lit(True).alias("audit_team")), 2024, scoped=True)
    with pytest.raises(ValueError, match="audit_team"):
        assess(subset, box, finals, 2024, scoped=True)
    with pytest.raises(ValueError, match="null"):
        assess(subset, masked, unknown, 2024)
    with pytest.raises(ValueError, match="duplicate"):
        assess(table, pl.concat([box, box.head(1)]), finals, 2024)
    with pytest.raises(ValueError, match="disagree"):
        assess(table, box.slice(1), finals, 2024)
    with pytest.raises(ValueError, match="missing"):
        assess(table.drop("opp_fg3a"), box, finals, 2024)
    with pytest.raises(ValueError, match="null"):
        assess(table.with_columns(pl.lit(None).alias("tov")), box, finals, 2024)
    with pytest.raises(ValueError, match="families"):
        assess(table.filter(pl.col("family") != "clutch"), box, finals, 2024)
    for c in ("pts", "opp_pts"):
        with pytest.raises(ValueError, match="shooting totals"):
            assess(table.with_columns((pl.col(c) + 1).alias(c)), box, finals, 2024)
    with pytest.raises(ValueError, match="impossible split"):
        assess(table.with_columns(pl.lit(0).alias("games")), box, finals, 2024)
    reduced = table.filter(pl.col("split") != "clutch")
    differences = assess(reduced, box, finals, 2024)["differences"]
    assert {d["family"] for d in differences} == {"clutch"}
    assert {d["stat"] for d in differences} == set(SHOOTING)


def test_shots_and_turnovers_against_stats_nba(tables: dict[str, pl.DataFrame]) -> None:
    """The ``all`` row's counts vs the season totals: at most 9 of a team's 7,000 shots short, never over.

    The free throws run 4 to 21 a team short: a technical's belong to no possession.
    """
    oracle = pl.read_parquet(SIT / "nba_team_base_2024.parquet")
    whole = tables["team"].filter(family="all").with_columns(pl.col("season").cast(oracle.schema["season"]))
    j = whole.join(oracle, on=["season", "team_id"], suffix="_o", validate="1:1")
    assert j.height == 30
    short = {"fga": 9, "fgm": 4, "fg3a": 5, "fg3m": 2, "fta": 21, "ftm": 15, "tov": 2}
    for c in SHOOTING_COUNTS:
        gap = j[f"{c}_o"] - j[c]
        assert 0 <= gap.min() <= gap.max() <= short[c], c


def test_shots_and_turnovers_add_up(tables: dict[str, pl.DataFrame]) -> None:
    """Every family's counts sum to the ``all`` row, make its points, and are the opponents' other way round."""
    team = tables["team"]
    parts = team.filter(pl.col("family") != "all").group_by("team_id", "family").agg(pl.col(SHOOTING).sum())
    j = parts.join(team.filter(family="all"), on="team_id", suffix="_all", validate="m:1")
    assert j.height == 30 * (len(FAMILIES) - 1)
    for c in SHOOTING:
        assert (j[c] == j[f"{c}_all"]).all(), c
    assert (team["pts"] == 2 * team["fgm"] + team["fg3m"] + team["ftm"]).all()
    league = team.filter(family="play_type").group_by("split").agg(pl.col(SHOOTING).sum())
    for c in SHOOTING_COUNTS:
        assert (league[c] == league[f"opp_{c}"]).all(), c
    # a fast break is a better shot and hardly ever a turnover (it takes a shot in 8 seconds to be one)
    efg = pl.col("fgm") + pl.col("fg3m") / 2
    rate = {
        r["split"]: (r["efg"], r["tov"])
        for r in league.select("split", (efg / pl.col("fga")).alias("efg"), "tov").iter_rows(named=True)
    }
    assert rate["transition"][0] > rate["half_court"][0] + 0.05
    assert rate["transition"][1] < rate["half_court"][1] / 20


def test_counts_a_source_lacks_are_null(releases: tuple[pl.DataFrame, ...]) -> None:
    """No count is null, not zero shots; a split without a possession on that end is zero."""
    rows = nba_situation_rows(*releases).filter(pl.col("game_id").is_in(["0022300061", "0022300062"]))
    bare = rows.with_columns(pl.lit(None, dtype=pl.Float64).alias(c) for c in SHOOTING_COUNTS)
    none_rated = pl.DataFrame(schema={"season": pl.Int64, "team_id": pl.Int64, "adj_net_rtg": pl.Float64})
    team = situational_team(bare, none_rated, top_n=10)
    assert team.height > 0
    for c in SHOOTING_COUNTS:
        assert team.filter(pl.col("poss") > 0)[c].null_count() == team.filter(pl.col("poss") > 0).height, c
        assert (team.filter(poss=0)[c] == 0).all(), c


def test_score_family_is_the_two_sides(tables: dict[str, pl.DataFrame]) -> None:
    """A possession its offense leads is one its defense trails, league-wide."""
    score = tables["team"].filter(family="score").group_by("split").agg(pl.col("poss", "opp_poss").sum())
    by = {r["split"]: r for r in score.iter_rows(named=True)}
    assert by["leading"]["poss"] == by["trailing"]["opp_poss"]
    assert by["trailing"]["poss"] == by["leading"]["opp_poss"]
    assert by["tied"]["poss"] == by["tied"]["opp_poss"]


def test_flag_families_are_bb_d7s(tables: dict[str, pl.DataFrame], releases: tuple[pl.DataFrame, ...]) -> None:
    """Garbage time, transition and second chance count exactly the flagged possessions."""
    poss, pbp, _ = releases
    flagged = add_possession_flags(poss.drop("is_transition", "is_garbage_time", strict=False), pbp)
    team = tables["team"].group_by("split").agg(pl.col("poss").sum())
    got = {r["split"]: r["poss"] for r in team.iter_rows(named=True)}
    assert got["garbage_time"] == flagged["is_garbage_time"].sum() > 0
    assert got["transition"] == flagged["is_transition"].sum() > 0
    assert got["second_chance"] == poss["is_second_chance"].sum() > 0


def test_a_release_that_carries_the_flags_is_reflagged(releases: tuple[pl.DataFrame, ...]) -> None:
    """The producers publish BB-D7's flags on the possessions release; the rows re-flag them with this
    version's window (here a release flagged at the old 10 s), never raise on the clash."""
    poss, pbp, sched = releases
    stale = add_possession_flags(poss, pbp, transition_seconds=10.0)
    assert stale["is_transition"].sum() != add_possession_flags(poss, pbp)["is_transition"].sum()
    assert nba_situation_rows(stale, pbp, sched).equals(nba_situation_rows(poss, pbp, sched))


def test_vs_top_is_the_bb_d19_top_ten(tables: dict[str, pl.DataFrame], releases: tuple[pl.DataFrame, ...]) -> None:
    """``vs_top`` games are the games against the ten best teams by BB-D19's adjusted net rating."""
    poss, _, sched = releases
    ratings = possession_ridge_ratings(nba_possession_rate_rows(poss, sched), lam=RIDGE_LAMBDA["00"])
    top = ratings.sort("adj_net_rtg", descending=True).head(10)["team_id"]
    games = pl.concat(
        [
            sched.select(pl.col(us).alias("team_id"), pl.col(them).alias("opp"))
            for us, them in (("home_team_id", "away_team_id"), ("away_team_id", "home_team_id"))
        ]
    )
    expect = games.group_by("team_id").agg(pl.col("opp").is_in(top.implode()).sum().alias("vs_top_games"))
    vs_top = tables["team"].filter(split="vs_top")
    assert vs_top.schema["team_id"] == expect.schema["team_id"]
    got = vs_top.join(expect, on="team_id", validate="1:1")
    assert got.height == 30
    assert (got["games"] == got["vs_top_games"]).all()


def test_top_n_and_errors(releases: tuple[pl.DataFrame, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_a: object) -> None:
        raise AssertionError("loaded before the arguments were checked")

    for name in _NBA_LOADERS:
        monkeypatch.setattr(nba_loaders, name, boom)
    with pytest.raises(ValueError, match="top_n"):
        nba_situational_team(2024, top_n=0)
    with pytest.raises(ValueError, match="league_id"):
        nba_situational_player(2024, league_id="20")
    rows = nba_situation_rows(*releases)
    with pytest.raises(KeyError, match="reg_periods"):
        situational_team(rows.drop("reg_periods"), pl.DataFrame(), top_n=10)
    empty = nba_situation_rows(releases[0].head(0), releases[1], releases[2])
    assert dict(empty.schema) == situation_row_schema(pl.Int64()) and empty.height == 0


def test_empty_season_returns_the_schemas(releases: tuple[pl.DataFrame, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    """A season type with no games (a play-in before 2021) gives each table its schema, no rows."""
    _patch(monkeypatch, nba_loaders, tuple(f.head(0) for f in releases), _NBA_LOADERS, [2023])
    for fn, schema in (
        (nba_situational_team, situational_team_schema()),
        (nba_situational_player, situational_player_schema(pl.Int64())),
        (nba_situational_lineup, situational_lineup_schema(pl.Int64())),
    ):
        out = fn(2024)
        assert dict(out.schema) == schema and out.height == 0, fn.__name__


def test_wnba_two_halves_2002(monkeypatch: pytest.MonkeyPatch) -> None:
    """Through 2005 the WNBA played two 20-minute halves: periods p1, p2 and ot, clutch in the 2nd half."""
    poss = pl.read_parquet(SIT / "wnba_possessions_2002.parquet")
    pbp = pl.read_parquet(FIXTURES / "bb_possession_flags" / "wnba_pbp_2002.parquet")
    sched = pl.read_parquet(SIT / "wnba_schedule_2002.parquet")
    rows = nba_situation_rows(poss, pbp, sched, league_id="10")
    assert (rows["reg_periods"] == 2).all()
    # the clock: a half's first possession starts at 20:00, and the 2nd half is the late period
    assert rows.filter(pl.col("period") <= 2)["start_clock"].max() == 1200.0
    assert rows.filter(pl.col("late"))["period"].min() == 2
    assert rows.filter(pl.col("late") & (pl.col("period") == 2)).height > 0
    _patch(
        monkeypatch,
        wnba_loaders,
        (poss, pbp, sched),
        ("load_wnba_stats_possessions", "load_wnba_stats_pbp", "load_wnba_stats_schedules"),
        [2002],
    )
    team = wnba_situational_team(2002)
    assert set(team.filter(family="period")["split"]) <= {"p1", "p2", "ot"}
    assert set(team.filter(family="half")["split"]) <= {"h1", "h2", "ot"}
    whole = team.filter(family="all")
    # 40 minutes a game plus the overtimes: the possessions cover the game clock
    per_game = whole["minutes"].sum() / whole["games"].sum()
    assert 40.4 <= per_game <= 40.5, per_game  # observed 40.44
    assert team.filter(split="clutch")["poss"].sum() > 0


def test_only_the_requested_season_type_is_flagged() -> None:
    """A game of another season type with no play-by-play does not fail the requested one."""
    poss = pl.read_parquet(SIT / "wnba_possessions_2002.parquet")
    pbp = pl.read_parquet(FIXTURES / "bb_possession_flags" / "wnba_pbp_2002.parquet")
    sched = pl.read_parquet(SIT / "wnba_schedule_2002.parquet")
    other = sched["game_id"].sort()[0]
    # one game relabelled a playoff game and its play-by-play dropped
    sched = sched.with_columns(
        pl.when(pl.col("game_id") == other).then(pl.lit("playoffs")).otherwise("season_type").alias("season_type")
    )
    pbp = pbp.filter(pl.col("game_id") != other)
    with pytest.raises(ValueError, match="pbp has no events"):
        add_possession_flags(poss.drop("is_second_chance"), pbp)
    rows = nba_situation_rows(poss, pbp, sched, league_id="10")
    assert rows["game_id"].n_unique() == 29 and other not in rows["game_id"]
    assert nba_situation_rows(poss, pbp, sched, league_id="10", season_type="play-in").height == 0


_SIT_SUMS = ("games", "poss", "opp_poss", "pts", "opp_pts")


def assert_situational_games_add_up(games: pl.DataFrame, season: pl.DataFrame) -> None:
    """Per-game situational rows summed over a team-season's split reproduce the season row."""
    assert dict(games.schema) == situational_team_game_schema()
    assert (games["games"] == 1).all()
    keys = ["season", "team_id", "family", "split"]
    assert games.select(*keys, "game_id").is_duplicated().sum() == 0
    summed = games.group_by(keys).agg(*[pl.col(c).sum() for c in (*_SIT_SUMS, "seconds")])
    j = season.join(summed, on=keys, how="full", coalesce=True, suffix="_g", validate="1:1")
    assert j.height == season.height == summed.height
    for c in _SIT_SUMS:
        assert (j[c] == j[f"{c}_g"]).all(), c
    assert ((j["seconds"] - j["seconds_g"]).abs() < 1e-6).all()


def test_team_games_add_up_to_the_season(tables: dict[str, pl.DataFrame], releases: tuple[pl.DataFrame, ...]) -> None:
    """Q27: the per-game situational rows are the season table's, one game at a time (every family)."""
    with pytest.MonkeyPatch.context() as mp:
        _patch(mp, nba_loaders, releases, _NBA_LOADERS, [2023])
        games = nba_situational_team_games(2024)
    assert_situational_games_add_up(games, tables["team"])
    # within a game a family still adds up to the game's all row
    all_rows = games.filter(family="all").select("team_id", "game_id", *SUMS)
    score = games.filter(family="score").group_by("team_id", "game_id").agg(pl.col(c).sum() for c in SUMS)
    j = all_rows.join(score, on=["team_id", "game_id"], suffix="_s", validate="1:1")
    assert j.height == all_rows.height
    for c in ("poss", "opp_poss", "pts", "opp_pts"):
        assert (j[c] == j[f"{c}_s"]).all(), c
    assert games["game_id"].n_unique() == 1230


def test_wnba_team_games_add_up(monkeypatch: pytest.MonkeyPatch) -> None:
    from sportsdataverse.wnba.wnba_situational import wnba_situational_team_games

    poss = pl.read_parquet(SIT / "wnba_possessions_2002.parquet")
    pbp = pl.read_parquet(FIXTURES / "bb_possession_flags" / "wnba_pbp_2002.parquet")
    sched = pl.read_parquet(SIT / "wnba_schedule_2002.parquet")
    names = ("load_wnba_stats_possessions", "load_wnba_stats_pbp", "load_wnba_stats_schedules")
    _patch(monkeypatch, wnba_loaders, (poss, pbp, sched), names, [2002])
    assert_situational_games_add_up(wnba_situational_team_games(2002), wnba_situational_team(2002))


def test_team_games_empty_input() -> None:
    empty = situational_team_games(pl.DataFrame(schema=situation_row_schema(pl.Int64())), pl.DataFrame(), top_n=10)
    assert dict(empty.schema) == situational_team_game_schema() and empty.height == 0
