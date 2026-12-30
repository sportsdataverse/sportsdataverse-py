"""Per-36 box rates and the usage-adjusted box expectation, on real one-team-season captures."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.player_box_expected import (
    EXHIBITION_TYPES,
    EXPECTED_COEFS,
    MODEL_FIRST_SEASON,
    PER36_MIN_N,
    PLAYER_GAME_EXPECTED_SCHEMA,
    PLAYER_SEASON_BOX_RATES_SCHEMA,
    player_game_box_rows,
    player_game_expected_box,
    player_season_box_rates,
)

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_player_box_expected"
CAPTURES = {"nba": "nba_player_box_2025_team2", "wnba": "wnba_player_box_2025_team17",
            "mbb": "mbb_player_box_2026_team150", "wbb": "wbb_player_box_2026_team41"}  # fmt: skip
LEAGUES = list(CAPTURES)
# Every team of the WNBA's 2025 season (the team-17 capture is a slice of it), with the All-Star game ESPN
# files as season_type 2: TEAM CLARK v TEAM COLLIER, game 401781604.
LEAGUE_SEASON = "wnba_player_box_2025_league"
ALL_STAR = 401781604
ALL_STAR_TEAMS = ["TEAM CLARK", "TEAM COLLIER"]
# Every game of the NBA's 2024 season: the All-Star game (401623259) and the In-Season Tournament final,
# Lakers v Pacers (401607495). LeBron James (1966) played both: 73 season_type 2 games, 71 in the record.
NBA_SEASON = "nba_player_box_2024_league"
LEBRON = 1966
# ESPN's schedule type of every pro season_type 2 game, NBA 2002-2027 and WNBA 2002-2026 (README).
PRO_TYPES = "pro_schedule_types"
# Every NBA Cup and WNBA Commissioner's Cup final, one a season (the leagues' own records; 2024 WNBA:
# Liberty v Lynx, 2024-06-25)
CUP_FINALS = {
    ("nba", 2024): 401607495, ("nba", 2025): 401734908, ("nba", 2026): 401809839, ("nba", 2027): 401909456,
    ("wnba", 2021): 401353913, ("wnba", 2022): 401430112, ("wnba", 2023): 401507376, ("wnba", 2024): 401677672,
    ("wnba", 2025): 401736430, ("wnba", 2026): 401857321,
}  # fmt: skip


def _rows(league: str) -> pl.DataFrame:
    return player_game_box_rows(pl.read_parquet(FIX / f"{CAPTURES[league]}.parquet"), league=league)


def _fit(league: str) -> dict:
    return json.loads((FIX / f"{league}_fit.json").read_text())


@pytest.mark.parametrize("league", LEAGUES)
def test_constants_are_the_committed_fit(league: str) -> None:
    fit = _fit(league)
    assert {s: tuple(v) for s, v in fit["coefs"].items()} == EXPECTED_COEFS[league]
    assert fit["per36_gates"] == PER36_MIN_N[league]
    # published only from the first holdout season: every expectation comes from earlier seasons' fit
    assert MODEL_FIRST_SEASON[league] == int(fit["holdout"].split("-")[0])
    assert int(fit["train"].split("-")[1]) < MODEL_FIRST_SEASON[league]


@pytest.mark.parametrize("league", LEAGUES)
def test_holdout_model_beats_the_per_minute_baseline_on_points(league: str) -> None:
    sc = _fit(league)["holdout_scores"]
    assert sc["pts"]["exp_mae"] < 0.85 * sc["pts"]["base_mae"]
    assert sc["pts"]["exp_rmse"] < sc["pts"]["base_rmse"]
    for s in ("reb", "ast"):  # usage says little about these: the model is at worst level with the baseline
        assert sc[s]["exp_mae"] <= sc[s]["base_mae"] * 1.005


@pytest.mark.parametrize("league", LEAGUES)
def test_usage_shares_add_up_per_team_game(league: str) -> None:
    r = _rows(league).filter(pl.col("usg_pct").is_not_null())
    assert r.height > 0
    tot = r.group_by("game_id").agg((pl.col("usg_pct") * pl.col("minutes") / (pl.col("team_minutes") / 5)).sum())
    assert tot["usg_pct"].min() == pytest.approx(100.0) and tot["usg_pct"].max() == pytest.approx(100.0)


@pytest.mark.parametrize("league", LEAGUES)
def test_baseline_leaves_the_game_out(league: str) -> None:
    rows = _rows(league)
    e = player_game_expected_box(rows, league=league)
    reg = rows.filter(pl.col("in_rate"))
    star = reg.group_by("athlete_id").agg(pl.col("minutes").sum()).sort("minutes").tail(1)["athlete_id"].item()
    g = reg.filter(pl.col("athlete_id") == star).sort("game_id").row(3, named=True)
    season = reg.filter(pl.col("athlete_id") == star)
    rate = (season["points"].sum() - g["points"]) / (season["minutes"].sum() - g["minutes"])
    row = e.filter((pl.col("game_id") == g["game_id"]) & (pl.col("athlete_id") == star)).row(0, named=True)
    assert row["rate_games"] == season.height - 1
    assert row["pts_base"] == pytest.approx(g["minutes"] * rate)
    # the game's own points never move its baseline
    bumped = rows.with_columns(
        pl.when((pl.col("game_id") == g["game_id"]) & (pl.col("athlete_id") == star))
        .then(pl.col("points") + 30)
        .otherwise(pl.col("points"))
        .alias("points")
    )
    again = player_game_expected_box(bumped, league=league)
    key = (pl.col("game_id") == g["game_id"]) & (pl.col("athlete_id") == star)
    assert again.filter(key)["pts_base"].item() == pytest.approx(row["pts_base"])
    assert (
        again.filter(~key & (pl.col("athlete_id") == star))["pts_base"].sum()
        > e.filter(~key & (pl.col("athlete_id") == star))["pts_base"].sum()
    )


@pytest.mark.parametrize("league", LEAGUES)
def test_postseason_is_measured_against_the_season(league: str) -> None:
    rows = _rows(league)
    e = player_game_expected_box(rows, league=league).filter(pl.col("season_type") == 3)
    assert e.height > 0
    games = rows.filter(pl.col("in_rate")).group_by("athlete_id").len()
    j = e.join(games, on="athlete_id")
    if league in ("nba", "wnba"):  # the pros' postseason is not in the rate, so nothing is left out
        assert (j["rate_games"] == j["len"]).all()
    else:  # college: every game is the season
        assert (j["rate_games"] == j["len"] - 1).all()


@pytest.mark.parametrize("league", LEAGUES)
def test_model_is_applied_from_its_first_season_only(league: str) -> None:
    rows = _rows(league)
    e = player_game_expected_box(rows, league=league)
    on = e.filter(pl.col("pts_exp").is_not_null())
    assert on.height > 0.5 * e.height
    assert (on["pts_exp"] - on["pts_base"]).abs().max() > 1.0  # the coefficients changed the output
    season = rows["season"].max()
    late = player_game_expected_box(rows, league=league, first_season=season + 1)
    assert late["pts_exp"].null_count() == late.height and late["pts_base"].null_count() < late.height


@pytest.mark.parametrize("league", LEAGUES)
def test_season_rates_and_ranks(league: str) -> None:
    s = player_season_box_rates(_rows(league), league=league)
    assert s.schema == pl.Schema(PLAYER_SEASON_BOX_RATES_SCHEMA)
    assert s["athlete_id"].is_unique().all()
    assert (s["pts_per36"] - 36 * s["pts"] / s["minutes"]).abs().max() < 1e-9
    gate = PER36_MIN_N[league]["pts_per36"]
    assert (
        s.filter(pl.col("pts_per36_n") < gate)["pts_per36_rank"].null_count()
        == s.filter(pl.col("pts_per36_n") < gate).height
    )
    ranked = s.filter(pl.col("pts_per36_rank").is_not_null())
    if s.filter(pl.col("pts_per36_n") >= gate).height < 10:  # one team's rotation can sit under the cohort floor
        assert ranked.height == 0
        return
    assert ranked.height >= 10
    best = ranked.sort("pts_per36_rank").row(0, named=True)
    assert best["pts_per36"] == ranked["pts_per36"].max() and best["pts_per36_pct"] > 90


def test_empty_frames_keep_the_schema() -> None:
    rows = player_game_box_rows(pl.DataFrame(), league="nba")
    assert player_game_expected_box(rows, league="nba").schema == pl.Schema(PLAYER_GAME_EXPECTED_SCHEMA)
    assert player_season_box_rates(rows, league="nba").schema == pl.Schema(PLAYER_SEASON_BOX_RATES_SCHEMA)
    with pytest.raises(ValueError, match="league"):
        player_game_box_rows(pl.DataFrame(), league="nhl")


def _league_season() -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{LEAGUE_SEASON}.parquet")


def _games(rows: pl.DataFrame) -> set[int]:
    return set(rows["game_id"].unique().to_list())


def test_all_star_game_is_dropped_for_the_pros() -> None:
    box = _league_season()
    star = box.filter(pl.col("team_display_name").is_in(ALL_STAR_TEAMS))
    assert _games(star) == {ALL_STAR} and (star["season_type"] == 2).all()
    rows = player_game_box_rows(box, league="wnba")
    assert ALL_STAR not in _games(rows)
    # every franchise game stays: 13 teams, 44 games each (45 for the Commissioner's Cup finalists)
    reg = rows.filter(pl.col("season_type") == 2).group_by("team_id").agg(pl.col("game_id").n_unique().alias("n"))
    assert reg.height == 13 and set(reg["n"].to_list()) == {44, 45}
    assert _games(rows) == _games(box) - {ALL_STAR}
    # the season line counts a player's franchise games only and never names the All-Star team
    played = (pl.col("minutes").fill_null(0.0) > 0) & (pl.col("did_not_play").fill_null(False) == False)  # noqa: E712
    want = (
        box.filter(played & (pl.col("season_type") == 2) & (pl.col("team_display_name").is_in(ALL_STAR_TEAMS) == False))  # noqa: E712
        .group_by("athlete_id")
        .agg(pl.col("game_id").n_unique().alias("want"))
        .with_columns(pl.col("athlete_id").cast(pl.Int64))
    )
    rates = player_season_box_rates(rows, league="wnba")
    j = rates.join(want, on="athlete_id", how="full", coalesce=True)
    assert j.height == rates.height == want.height and (j["games"] == j["want"]).all()
    assert set(rates["team_id"].to_list()).isdisjoint(set(star["team_id"].to_list()))
    e = player_game_expected_box(rows, league="wnba")
    assert ALL_STAR not in _games(e) and e.height == rows.height


def test_early_season_and_one_game_inputs_keep_every_game() -> None:
    box = _league_season()
    # the season as it stood on each day: before the All-Star game nothing is dropped (on the first days
    # every team has played only a game or two), from it on only that game
    star_day = box.filter(pl.col("game_id") == ALL_STAR)["game_date"].min()
    for day in box["game_date"].unique().sort().to_list():
        so_far = box.filter(pl.col("game_date") <= day)
        got = _games(player_game_box_rows(so_far, league="wnba"))
        assert got == _games(so_far) - ({ALL_STAR} if day >= star_day else set()), day
    # one game is kept whole, whichever it is (alone, the All-Star game has no season to stand out in)
    for game in (box["game_id"].min(), ALL_STAR):
        one = box.filter(pl.col("game_id") == game)
        assert player_game_box_rows(one, league="wnba").height == player_game_box_rows(one, league="wbb").height > 0


def test_college_keeps_every_game() -> None:
    # the same rows read as college keep the All-Star game: a college season's non-Division I
    # opponents play a game or two in it, so nothing there is cut on game counts
    box = _league_season()
    rows = player_game_box_rows(box, league="wbb")
    assert _games(rows) == _games(box) and rows.filter(pl.col("game_id") == ALL_STAR).height > 0
    pro = player_game_box_rows(box, league="wnba")
    assert rows.height - pro.height == rows.filter(pl.col("game_id") == ALL_STAR).height


def _types(league: str, season: int) -> pl.DataFrame:
    t = pl.read_parquet(FIX / f"{PRO_TYPES}.parquet")
    return t.filter((pl.col("league") == league) & (pl.col("season") == season))


def test_the_schedule_types_every_cup_final_cc_and_nothing_else() -> None:
    t = pl.read_parquet(FIX / f"{PRO_TYPES}.parquet")
    cc = t.filter(pl.col("type_abbreviation") == "CC")
    assert {(lg, s): g for lg, s, g in cc.select("league", "season", "game_id").iter_rows()} == CUP_FINALS
    assert set(t["type_abbreviation"].unique().to_list()) == {"STD", "ALLSTAR", "CC"}
    assert set(EXHIBITION_TYPES) == {"ALLSTAR", "CC"}


@pytest.mark.parametrize(
    ("league", "season", "capture", "exhibitions"),
    [
        ("wnba", 2025, LEAGUE_SEASON, {ALL_STAR, CUP_FINALS["wnba", 2025]}),
        ("nba", 2024, NBA_SEASON, {401623259, CUP_FINALS["nba", 2024]}),
    ],
)
def test_the_cup_final_and_the_all_star_game_are_all_that_drops(
    league: str, season: int, capture: str, exhibitions: set[int]
) -> None:
    box = pl.read_parquet(FIX / f"{capture}.parquet")
    rows = player_game_box_rows(box, league=league, schedule=_types(league, season))
    assert _games(box) - _games(rows) == exhibitions
    # every franchise plays the same number of games once the final is out
    n = rows.filter(pl.col("season_type") == 2).group_by("team_id").agg(pl.col("game_id").n_unique().alias("n"))
    assert n["n"].n_unique() == 1
    # without the schedule only the All-Star game drops: game counts can't tell the final from the
    # finalists' other meetings
    assert _games(box) - _games(player_game_box_rows(box, league=league)) == exhibitions - {CUP_FINALS[league, season]}


def test_lebron_2024_reads_71_games() -> None:
    box = pl.read_parquet(FIX / f"{NBA_SEASON}.parquet")
    played = (pl.col("minutes").fill_null(0.0) > 0) & (pl.col("did_not_play").fill_null(False) == False)  # noqa: E712
    assert box.filter(played & (pl.col("athlete_id") == LEBRON) & (pl.col("season_type") == 2)).height == 73
    rates = player_season_box_rates(player_game_box_rows(box, league="nba", schedule=_types("nba", 2024)), league="nba")
    lebron = rates.filter(pl.col("athlete_id") == LEBRON).row(0, named=True)
    assert lebron["games"] == 71 and lebron["team_id"] == 13


def test_the_count_rule_keeps_a_thin_team_opposite_a_franchise() -> None:
    # five teams' rows, plus another team's rows in two of its games against them (as a traded player's
    # rows bring his old team into a cut of the season): that team is thin, but a franchise is opposite,
    # so only the All-Star game (thin on both sides) drops
    box = pl.read_parquet(FIX / f"{LEAGUE_SEASON}.parquet")
    reg = box.filter(pl.col("season_type") == 2)
    keep = reg["team_id"].unique().sort().head(5)
    kept_games = reg.filter(pl.col("team_id").is_in(keep.implode()))["game_id"].unique().implode()
    other = reg.filter(pl.col("game_id").is_in(kept_games) & (pl.col("team_id").is_in(keep.implode()) == False))
    thin_team = other["team_id"][0]
    thin_games = other.filter(pl.col("team_id") == thin_team)["game_id"].unique().sort().head(2)
    assert thin_games.len() == 2
    cut = box.filter(
        pl.col("team_id").is_in(keep.implode())
        | (pl.col("game_id") == ALL_STAR)
        | ((pl.col("team_id") == thin_team) & pl.col("game_id").is_in(thin_games.implode()))
    )
    rows = player_game_box_rows(cut, league="wnba")
    assert _games(cut) - _games(rows) == {ALL_STAR}
    assert rows.filter(pl.col("team_id") == thin_team)["game_id"].n_unique() == 2


def test_the_nba_wrapper_loads_the_schedule_so_lebron_2024_reads_71(monkeypatch: pytest.MonkeyPatch) -> None:
    # the published table's path: nba_player_season_box_rates loads the box and the schedule itself
    from sportsdataverse.nba import nba_loaders
    from sportsdataverse.nba.nba_player_box_expected import nba_player_season_box_rates

    box = pl.read_parquet(FIX / f"{NBA_SEASON}.parquet")
    monkeypatch.setattr(nba_loaders, "load_nba_player_boxscore", lambda seasons: box)
    monkeypatch.setattr(nba_loaders, "load_nba_schedule", lambda seasons: _types("nba", 2024))
    rates = nba_player_season_box_rates(2024)
    assert rates.filter(pl.col("athlete_id") == LEBRON)["games"].to_list() == [71]


def test_a_season_without_a_schedule_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    # its Cup final could not be found, so the wrapper refuses rather than publish an extra game
    from sportsdataverse.nba import nba_loaders
    from sportsdataverse.nba.nba_player_box_expected import nba_player_season_box_rates

    box = pl.read_parquet(FIX / f"{NBA_SEASON}.parquet")
    two = pl.concat([box, box.with_columns(pl.lit(2025, dtype=box.schema["season"]).alias("season"))])
    monkeypatch.setattr(nba_loaders, "load_nba_player_boxscore", lambda seasons: two)
    monkeypatch.setattr(nba_loaders, "load_nba_schedule", lambda seasons: _types("nba", 2024))
    with pytest.raises(ValueError, match=r"no nba schedule for season\(s\) \[2025\]"):
        nba_player_season_box_rates([2024, 2025])


def test_a_game_the_schedule_lacks_is_kept_with_a_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    # a schedule asset a day behind the box: the Cup final it lacks stays in, and the wrapper says so
    from sportsdataverse.nba import nba_loaders
    from sportsdataverse.nba.nba_player_box_expected import nba_player_season_box_rates

    box = pl.read_parquet(FIX / f"{NBA_SEASON}.parquet")
    behind = _types("nba", 2024).filter(pl.col("game_id") != CUP_FINALS["nba", 2024])
    monkeypatch.setattr(nba_loaders, "load_nba_player_boxscore", lambda seasons: box)
    monkeypatch.setattr(nba_loaders, "load_nba_schedule", lambda seasons: behind)
    with pytest.warns(UserWarning, match=f"1 nba regular-season game.*{CUP_FINALS['nba', 2024]}"):
        rates = nba_player_season_box_rates(2024)
    assert rates.filter(pl.col("athlete_id") == LEBRON)["games"].to_list() == [72]


def test_expectation_requires_other_minutes_and_both_usage_inputs() -> None:
    rows = _rows("nba").filter(pl.col("in_rate"))
    game_id = rows["game_id"].min()
    game = rows.filter(game_id=game_id)
    only = player_game_expected_box(game, league="nba")
    assert only.height > 0 and (only["rate_games"] == 0).all()
    assert only["pts_base"].null_count() == only["pts_exp"].null_count() == only.height
    # Omit the game's usage estimates, retaining the measured stats and minutes.
    partial = rows.with_columns(pl.when(pl.col("game_id") != game_id).then(pl.col("usg_pct")).alias("usg_pct"))
    out = player_game_expected_box(partial, league="nba").filter(game_id=game_id)
    assert out["pts_base"].count() > 0 and out["pts_exp"].null_count() == game.height
    assert out["pts"].sum() == game["points"].sum()
