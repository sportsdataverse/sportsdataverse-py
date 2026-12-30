"""MLB player value on real games: 44 of June 7 to 9, 2024 and 27 of June 10 to 11, 1995.

``tests/fixtures/mlb_player_value/README.md`` says where the rows come from. Whole-season results
(39 seasons, the pass rule) are in ``tools/models/mlb_player_value/pass_rule.json``.
"""

from __future__ import annotations

import importlib
import itertools
import json
import statistics
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import mlb

# The package exports the function under the module's own name, so the module is imported by path.
value = importlib.import_module("sportsdataverse.mlb.mlb_player_value")
ROOT = Path(__file__).resolve().parents[2]
PASS_RULE = ROOT / "tools/models/mlb_player_value/pass_rule.json"
FIELDING = ["range", "double_plays", "arm", "framing", "throwing", "blocking"]


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(f"tests/fixtures/mlb_player_value/{name}.parquet")


@pytest.fixture(scope="module")
def june_2024() -> dict[str, pl.DataFrame]:
    """The inputs of the 2024 games, by argument name."""
    return {
        "pbp": _read("pbp_2024"),
        "runners": _read("runners_2024"),
        "schedule": _read("schedule_2024"),
        "pitches": _read("statcast_2024"),
        "expected_era": _read("xera"),
        "leverage": _read("leverage_index"),
    }


@pytest.fixture(scope="module")
def parts_2024(june_2024) -> pl.DataFrame:
    return mlb.mlb_player_value_parts(**june_2024, min_fit=20)


@pytest.fixture(scope="module")
def june_1995() -> dict[str, pl.DataFrame]:
    inputs = {"pbp": _read("pbp_1995"), "runners": _read("runners_1995"), "schedule": _read("schedule_1995")}
    time = mlb.retrosheet_fielding_time(
        _read("retrosheet_fielding_1995"), _read("register"), inputs["pbp"], inputs["schedule"]
    )
    return {**inputs, "fielding_time": time}


@pytest.fixture(scope="module")
def parts_1995(june_1995) -> pl.DataFrame:
    return mlb.mlb_player_value_parts(**june_1995)


def _played(inputs: dict[str, pl.DataFrame]) -> pl.DataFrame:
    return inputs["schedule"].join(inputs["pbp"].select("game_pk").unique(), on="game_pk", how="semi")


def _run_difference(games: pl.DataFrame) -> pl.DataFrame:
    margin = pl.col("home_score") - pl.col("away_score")
    sides = [games.select(team_id="home_team_id", margin=margin), games.select(team_id="away_team_id", margin=-margin)]
    return pl.concat(sides).group_by("team_id").agg(pl.col("margin").sum().cast(pl.Float64))


# ---- the parts add up ----


def test_every_part_adds_to_zero(parts_2024, parts_1995):
    """Observed: 12 parts in 2024 and 5 in 1995, each within 1e-14 of zero."""
    for parts, names in ((parts_2024, value.ALL_PARTS), (parts_1995, value._NO_FIELDING)):
        totals = parts.group_by("part").agg(pl.col("runs").sum(), pl.col("runs").abs().sum().alias("size"))
        assert set(totals["part"]) == set(names)
        assert totals["runs"].abs().max() < 1e-6
        assert totals["size"].min() > 5.0  # a part of zeros would pass the line above


@pytest.mark.parametrize(("season", "scored"), [("june_2024", 400), ("june_1995", 237)])
def test_runs_on_the_plays_are_the_final_scores(season, scored, request):
    inputs = request.getfixturevalue(season)
    plays = value._plate_appearances(inputs["pbp"], inputs["runners"], value._final_games(inputs["schedule"]))
    games = _played(inputs)
    assert plays["runs_on_play"].sum() == games["home_score"].sum() + games["away_score"].sum() == scored


def test_extra_innings_start_with_a_runner_on_second(june_2024, june_1995):
    """The 12 extra half-innings of 2024's five extra-inning games, and none of 1995's.

    In game 746297 one runner stays for a bunt to third (at bat 69) and another scores on a home run (76).
    """
    plays = value._plate_appearances(june_2024["pbp"], june_2024["runners"], value._final_games(june_2024["schedule"]))
    opening = plays.filter(pl.col("at_bat_index") == pl.col("at_bat_index").min().over(value._HALF))
    extra = pl.col("inning") > 9
    assert opening.filter(extra).height == 12
    assert opening.filter(extra)["base_state"].unique().to_list() == ["_2_"]
    assert opening.filter(~extra)["base_state"].unique().to_list() == ["___"]
    named = dict(opening.filter(pl.col("game_pk") == 746297, extra).select("at_bat_index", "placed").iter_rows())
    assert named == {69: 668942, 76: 666023}
    # He has a chance to score when the opening batter singles (game 745491, at bat 92).
    chances = value._extra_bases(plays, june_2024["pbp"], june_2024["runners"])
    his = chances.filter(pl.col("game_pk") == 745491, pl.col("at_bat_index") == 92)
    assert his.select(pl.col("runner_id").cast(pl.Int64), "opp_type").rows() == [(656582, "second_to_home")]
    old = value._plate_appearances(june_1995["pbp"], june_1995["runners"], value._final_games(june_1995["schedule"]))
    assert old.filter(extra).height > 0 and old["placed"].null_count() == old.height


@pytest.mark.parametrize(
    ("season", "clubs", "ceiling", "observed_if_blind"), [("2024", 30, 2.6, 7.72), ("1995", 28, 1.9, 5.52)]
)
def test_clubs_track_their_run_difference(season, clubs, ceiling, observed_if_blind, request):
    """Observed typical miss: 2.45 runs a club in 2024 and 1.79 in 1995; saying 0 for everyone misses by 7.72 and 5.52."""
    inputs, parts = request.getfixturevalue(f"june_{season}"), request.getfixturevalue(f"parts_{season}")
    in_total = value._TOTAL if season == "2024" else value._NO_FIELDING
    runs = parts.filter(pl.col("part").is_in(in_total)).group_by("team_id").agg(pl.col("runs").sum())
    both = runs.join(_run_difference(_played(inputs)), on="team_id")
    assert both.height == clubs
    miss = both.select(((pl.col("runs") - pl.col("margin")) ** 2).mean().sqrt()).item()
    assert miss < ceiling
    assert both.select((pl.col("margin") ** 2).mean().sqrt()).item() == pytest.approx(observed_if_blind, abs=0.01)


def test_the_same_inputs_in_another_order_give_the_same_parts(june_2024, parts_2024):
    """The range model stopped up to 0.0008 runs elsewhere before the pitches were sorted."""
    shuffled = {
        name: frame.sample(fraction=1.0, shuffle=True, seed=7) if name not in ("pbp", "runners") else frame
        for name, frame in june_2024.items()
    }
    again = mlb.mlb_player_value_parts(**shuffled, min_fit=20)
    key = ["game_pk", "player_id", "team_id", "part"]
    both = parts_2024.join(again, on=key, how="full", suffix="_again")
    assert both.null_count().sum_horizontal().item() == 0
    assert both.select((pl.col("runs") - pl.col("runs_again")).abs().max()).item() < 1e-9


def test_blocking_is_the_blocking_function(june_2024, parts_2024):
    """Catcher for catcher what ``mlb_catcher_blocking`` says of the same games (55 catchers)."""
    whole = mlb.mlb_catcher_blocking(june_2024["pitches"], june_2024["runners"]).select(
        pl.col("catcher_id").cast(pl.Int64).alias("player_id"), "blocking_runs", "block_opps"
    )
    mine = parts_2024.filter(pl.col("part") == "blocking").group_by("player_id")
    both = whole.join(mine.agg(pl.col("runs", "opportunities").sum()), on="player_id", how="full", coalesce=True)
    assert both.height == whole.height == 55 and both.null_count().sum_horizontal().item() == 0
    assert both.select((pl.col("runs") - pl.col("blocking_runs")).abs().max()).item() < 1e-9
    assert (both["opportunities"] == both["block_opps"]).all()


# ---- pitching ----


def test_a_reliever_in_extra_innings_gets_their_leverage(june_2024):
    plays = value._plate_appearances(june_2024["pbp"], june_2024["runners"], value._final_games(june_2024["schedule"]))
    assert plays["scheduled_innings"].unique().to_list() == [9]
    late = pl.read_parquet("tests/fixtures/mlb_game_state/leverage_index_2024_inning9.parquet")
    old = june_2024["leverage"]
    entry = value._entry_leverage(plays, late).join(
        value._entry_leverage(plays, old), on=["game_pk", "entered"], suffix="_old"
    )
    assert entry.height == plays.height
    state = plays.select(
        "game_pk",
        pl.col("at_bat_index").alias("entered"),
        "inning",
        "half_inning",
        "base_state",
        "outs_start",
        "score_diff",
    )
    opened = entry.join(state, on=["game_pk", "entered"]).filter(
        (pl.col("inning") > 9) & (pl.col("half_inning") == "top") & (pl.col("base_state") == "_2_")
        & (pl.col("outs_start") == 0) & (pl.col("score_diff") == 0)
    )  # fmt: skip
    assert opened.height > 0
    expected = late.filter(
        (pl.col("inning_capped") == 10) & (pl.col("half") == "top") & (pl.col("base_state") == "_2_")
        & (pl.col("outs_start") == 0) & (pl.col("score_diff_bucket") == 0)
    )["leverage_index"].item()  # fmt: skip
    assert opened["leverage_index"].unique().to_list() == [expected]
    # a table from before extra innings had their own cells is still read, by the 9th they were pooled with
    pooled = old.filter(
        (pl.col("inning_capped") == 9) & (pl.col("half") == "top") & (pl.col("base_state") == "_2_")
        & (pl.col("outs_start") == 0) & (pl.col("score_diff_bucket") == 0)
    )["leverage_index"].item()  # fmt: skip
    assert opened["leverage_index_old"].unique().to_list() == [pooled]


def _pitching(june: dict[str, pl.DataFrame], flat: bool, traded: int | None = None) -> pl.DataFrame:
    """Pitching runs by pitcher, club and game; ``flat`` gives every game no contact to tell it apart."""
    plays = value._plate_appearances(june["pbp"], june["runners"], value._final_games(june["schedule"]))
    values = value._event_values(plays)
    games = value._pitcher_games(plays, june["runners"], mlb.mlb_park_run_factors(june["schedule"]), values)
    if traded is not None:
        latest = pl.col("game_pk") == pl.col("game_pk").max().over("player_id")
        moved = pl.when((pl.col("player_id") == traded) & latest).then(-1).otherwise("team_id")
        games = games.with_columns(moved.cast(pl.Int64).alias("team_id"))
    pitches = june["pitches"].with_columns(
        pl.col("game_pk").cast(pl.Int64), (pl.col("at_bat_number") - 1).cast(pl.Int64).alias("at_bat_index")
    )
    last = pitches.sort([*value._PA, "pitch_number"]).unique(value._PA, keep="last", maintain_order=True)
    contact = value._contact_by_game(plays, values, last)
    if flat:
        contact = contact.with_columns(pl.lit(0.0).alias("contact"))
    fielding = pl.DataFrame(schema=value._PARTS_SCHEMA)
    return value._pitching(games, fielding, june["expected_era"], contact, plays, june["leverage"])


def test_a_games_contact_changes_the_range_and_no_total(june_2024):
    """A pitcher who changed clubs keeps each club's runs, and one who got nobody out has none to spread.

    The trade is made up (one pitcher's second game goes to another club); the games and pitches are
    real. Three pitchers of these games got no out.
    """
    twice = (
        june_2024["pbp"]
        .group_by("pitcher_id")
        .agg(pl.col("game_pk").n_unique().alias("games"), pl.len())
        .filter(pl.col("games") == 2)
        .sort("len", "pitcher_id", descending=True)["pitcher_id"][0]
    )
    real = _pitching(june_2024, flat=False, traded=twice)
    flat = _pitching(june_2024, flat=True, traded=twice)
    stint = ["player_id", "team_id"]
    for part, (one, other) in zip(("pitching", "leverage"), zip(real, flat)):
        assert one["part"].unique().to_list() == [part]
        assert one["runs"].is_finite().all()  # the maximums below pass over a NaN
        both = one.join(other, on=["game_pk", *stint], suffix="_flat")
        assert both.height == one.height
        sums = both.group_by(stint).agg(pl.col("runs", "runs_flat").sum())
        assert sums.filter(pl.col("player_id") == twice).height == 2
        assert sums.select((pl.col("runs") - pl.col("runs_flat")).abs().max()).item() < 1e-9
        moved = both.select((pl.col("runs") - pl.col("runs_flat")).abs().max()).item()
        assert (moved > 0.5) if part == "pitching" else (moved < 1e-9)


# ---- replacement, wins and the range ----


@pytest.fixture(scope="module")
def seasons() -> tuple[pl.DataFrame, pl.DataFrame]:
    """2024's season sums and the playing time of the two seasons before it."""
    sums = _read("season_parts_2022_2024")
    return sums.filter(pl.col("season") == 2024), sums.filter(pl.col("season") < 2024)


def test_replacement_is_everyone_outside_the_regulars(seasons):
    """Counted again by hand. Observed: -10.6 runs per 600 plate appearances, and pitchers all but average (-0.05)."""
    now, earlier = seasons
    observed = {}
    for part, names, regulars in (("batting", value.HITTER_PARTS, 13), ("pitching", value.PITCHER_PARTS, 12)):
        clubs: dict[int, dict[int, float]] = {}
        for player, club, played in (
            earlier.filter(pl.col("part") == part).select("player_id", "team_id", "opportunities").iter_rows()
        ):
            clubs.setdefault(club, {}).setdefault(player, 0.0)
            clubs[club][player] += played
        first = {p for club in clubs.values() for p in sorted(club, key=club.__getitem__, reverse=True)[:regulars]}
        time = now.filter((pl.col("part") == part) & (pl.col("opportunities") > 0))
        fill_ins = [(p, n) for p, n in time.select("player_id", "opportunities").iter_rows() if p not in first]
        who = {p for p, _ in fill_ins}
        counted = now.filter(pl.col("part").is_in([p for p in names if p in value._TOTAL]))
        runs = sum(r for p, r in counted.select("player_id", "runs").iter_rows() if p in who)
        observed[part] = runs / sum(n for _, n in fill_ins)

    out = mlb.mlb_player_value(now, _read("schedule_2024"), earlier=earlier, by_team=False)
    by_hand = pl.col("plate_appearances") * -observed["batting"] + pl.col("batters_faced") * -observed["pitching"]
    assert out.select((pl.col("replacement_runs") - by_hand).abs().max()).item() < 1e-6
    assert observed["batting"] * 600 == pytest.approx(-10.56, abs=0.02)
    assert observed["pitching"] * 800 == pytest.approx(-0.05, abs=0.02)


def test_the_2024_leaders(seasons):
    """Observed: Aaron Judge 10.2 wins, Shohei Ohtani 10.1, then Juan Soto 7.8; the league holds 334."""
    now, earlier = seasons
    out = mlb.mlb_player_value(now, _read("schedule_2024"), earlier=earlier, by_team=False)
    assert out["player_id"].head(3).to_list() == [592450, 660271, 665742]
    assert out["wins_above_replacement"].head(3).to_list() == pytest.approx([10.24, 10.14, 7.84], abs=0.02)
    assert out["wins_above_replacement"].sum() == pytest.approx(333.5, abs=0.5)
    assert out["runs_above_average"].sum() == pytest.approx(0.0, abs=1e-6)
    assert out.select(pl.struct("season", "player_id").is_duplicated().any()).item() is False


def test_no_replacement_without_two_seasons_before(seasons):
    now, earlier = seasons
    out = mlb.mlb_player_value(now, _read("schedule_2024"), earlier=earlier.filter(pl.col("season") == 2023))
    assert out["wins_above_replacement"].null_count() == out.height
    assert out["runs_above_average"].null_count() == 0


def test_the_range_is_what_resampling_games_gives(june_2024, parts_2024, seasons):
    """Every one of the 27 ways to redraw a hitter's three games, against the range's width."""
    games = parts_2024.filter(pl.col("part").is_in(value._TOTAL)).group_by("player_id", "game_pk")
    games = games.agg(pl.col("runs").sum())
    hitter = games.group_by("player_id").len().filter(pl.col("len") == 3)["player_id"].min()
    runs = games.filter(pl.col("player_id") == hitter)["runs"].to_list()
    spread = statistics.pstdev(sum(draw) for draw in itertools.product(runs, repeat=3))

    both = [seasons[1], parts_2024]  # playing time of 2022 and 2023 gives these games a replacement level
    out = mlb.mlb_player_value(both[1], june_2024["schedule"], earlier=both[0], by_team=False)
    row = out.filter(pl.col("player_id") == hitter).row(0, named=True)
    per_win = mlb.mlb_runs_per_win(june_2024["schedule"]).filter(pl.col("season") == 2024)["runs_per_win"].item()
    # A redraw divides by the number of games, the sample's own spread by one less.
    assert (row["wins_high"] - row["wins_low"]) / 2 * per_win == pytest.approx(1.2816 * spread * (3 / 2) ** 0.5)
    assert row["wins_low"] < row["wins_above_replacement"] < row["wins_high"]
    assert out.filter(pl.col("games") == 1)["wins_low"].null_count() == out.filter(pl.col("games") == 1).height


# ---- the pieces ----


def test_event_run_values_order(june_2024):
    """Observed: home run +1.31, double +0.73, single +0.51, walk +0.39, strikeout -0.27, double play -0.97."""
    out = mlb.mlb_event_run_values(june_2024["pbp"], june_2024["runners"], june_2024["schedule"])
    runs = dict(out.select("event_type", "run_value").iter_rows())
    order = ["home_run", "double", "single", "walk", "strikeout", "grounded_into_double_play"]
    assert [runs[e] for e in order] == sorted((runs[e] for e in order), reverse=True)
    assert runs["home_run"] == pytest.approx(1.306, abs=0.005)
    # An ending seen under 25 times is not worth a value of its own.
    rare = out.filter(pl.col("n") < 25)
    assert rare.height > 3 and rare["run_value"].n_unique() == 1


def test_park_factors_of_2022_to_2024(june_2024):
    """Observed: Coors Field (19) 1.224, the next park 1.093, T-Mobile Park (680) last at 0.893."""
    out = mlb.mlb_park_run_factors(june_2024["schedule"]).filter(pl.col("season") == 2024).sort("park_factor")
    assert (out["venue_id"][0], out["venue_id"][-1]) == (680, 19)
    assert out["park_factor"][-1] == pytest.approx(1.224, abs=0.002)
    alone = mlb.mlb_park_run_factors(june_2024["schedule"], prior_games=0.0).filter(pl.col("season") == 2024)
    both = out.join(alone, on="venue_id", suffix="_alone")
    toward_one = (pl.col("park_factor") - 1).abs() <= (pl.col("park_factor_alone") - 1).abs() + 1e-12
    assert both.height == out.height and both.select(toward_one.all()).item()


def test_runs_per_win_is_the_slope_of_the_win_formula(june_2024):
    """Observed: 9.67 runs a win in 2024. Checked by adding a run to an average club's season."""
    out = mlb.mlb_runs_per_win(june_2024["schedule"]).filter(pl.col("season") == 2024).row(0, named=True)
    z = out["runs_per_game"] ** value.RUN_EXPONENT
    scored, games = out["runs_per_game"] / 2 * 162, 162

    def wins(extra: float) -> float:
        return games / (1 + (scored / (scored + extra)) ** z)

    assert out["runs_per_win"] == pytest.approx(1 / (wins(0.5) - wins(-0.5)), rel=0.005)
    assert out["runs_per_win"] == pytest.approx(9.667, abs=0.01)


def test_retrosheet_time_covers_every_position(june_1995):
    """One park and day can hold two games: all 27 games' clubs get the same time at each of eight positions."""
    time = june_1995["fielding_time"]
    clubs = time.group_by("game_pk", "team_id", "position").agg(pl.col("time").sum())
    assert clubs.group_by("position").len()["len"].to_list() == [54] * 8
    assert clubs.group_by("game_pk", "team_id").agg((pl.col("time").max() - pl.col("time").min()).alias("gap"))[
        "gap"
    ].max() == pytest.approx(0.0, abs=1e-9)


# ---- seasons with no fielding, and refusals ----


def test_seasons_without_fielding_have_other_names(parts_1995):
    out = mlb.mlb_player_value(parts_1995, _read("schedule_1995"))
    assert "wins_above_replacement" not in out.columns
    assert {"runs_above_average_no_fielding", "wins_above_replacement_no_fielding"} <= set(out.columns)
    assert out.select(pl.sum_horizontal(pl.col(FIELDING).abs().sum())).item() == 0.0
    # Position is part of that total, because no fielding was measured to hold it against.
    added = pl.sum_horizontal(value._NO_FIELDING)
    assert out.select((pl.col("runs_above_average_no_fielding") - added).abs().max()).item() < 1e-9


def test_refusals(june_2024, june_1995, parts_2024, parts_1995):
    schedule = june_2024["schedule"]
    with pytest.raises(ValueError, match="expected_era"):
        mlb.mlb_player_value_parts(
            june_2024["pbp"],
            june_2024["runners"],
            schedule,
            pitches=june_2024["pitches"],
            leverage=june_2024["leverage"],
        )
    two = {name: pl.concat([june_1995[name], june_2024[name]], how="diagonal_relaxed") for name in ("pbp", "runners")}
    with pytest.raises(ValueError, match="one season"):
        mlb.mlb_player_value_parts(**two, schedule=pl.concat([june_1995["schedule"], schedule]))
    with pytest.raises(ValueError, match="with and without fielding"):
        mlb.mlb_player_value(pl.concat([parts_1995, parts_2024]), schedule)
    with pytest.raises(ValueError, match="unknown parts"):
        mlb.mlb_player_value(parts_2024, schedule, parts_in_total=["batting", "clutch"])
    none = june_2024["pitches"].with_columns(pl.lit("S").alias("game_type"))
    with pytest.raises(ValueError, match="no regular-season rows"):
        mlb.mlb_player_value_parts(**{**june_2024, "pitches": none})


def test_no_parts_chosen_add_up_to_nothing(parts_2024, june_2024):
    out = mlb.mlb_player_value(parts_2024, june_2024["schedule"], parts_in_total=[])
    assert out["runs_above_average"].abs().max() == 0.0
    assert out["batting"].abs().max() > 1.0


def test_pandas_out(parts_2024, june_2024):
    pd = pytest.importorskip("pandas")
    out = mlb.mlb_player_value(parts_2024, june_2024["schedule"], return_as_pandas=True)
    assert isinstance(out, pd.DataFrame)
    assert len(out) == mlb.mlb_player_value(parts_2024, june_2024["schedule"]).height


# ---- the numbers in the module are the numbers the script wrote ----


def test_the_module_matches_the_pass_rule_file():
    """The default total follows the committed result, and the constants are the ones the script fits."""
    found = json.loads(PASS_RULE.read_text())
    assert tuple(found["earns_its_place"]["failed"]) == value.PARTS_LEFT_OUT
    constants = found["constants"]
    assert {int(p): v["runs"] for p, v in constants["position_runs"].items()} == value.POSITION_RUNS
    assert constants["run_exponent"] == value.RUN_EXPONENT
    park, weight = constants["park_prior_games_next_season_error"], constants["runs_allowed_weight_next_season_r"]
    assert float(min(park, key=park.__getitem__)) == value.PARK_PRIOR_GAMES
    assert float(max(weight, key=weight.__getitem__)) == value.RUNS_ALLOWED_WEIGHT


def test_the_docs_say_it_has_not_passed():
    """The parts add up and the prediction failed. Whoever makes it pass has to change what the docs say too."""
    found = json.loads(PASS_RULE.read_text())
    assert found["adds_up"]["passed"] is True
    assert found["predicts"]["passed"] is False
    doc = " ".join((value.__doc__ or "").split())
    chosen = found["not_part_of_the_rule"]["returning_players_passing_parts_only"]
    said = f"missed by {chosen['rmse_wins']:.2f} wins a club, the run difference by {chosen['run_difference_rmse_wins']:.2f}"
    assert said in doc
    assert "has not passed its own pass rule" in " ".join((mlb.mlb_player_value.__doc__ or "").split())


def test_repeated_pitcher_season_keeps_expected_runs(june_2024):
    era = june_2024["expected_era"]
    repeated = dict(june_2024, expected_era=pl.concat([era, era]))
    expected = _pitching(june_2024, flat=False)
    actual = _pitching(repeated, flat=False)
    for first, replay in zip(expected, actual, strict=True):
        assert first.height == replay.height
        assert first["runs"].sort().to_list() == pytest.approx(replay["runs"].sort().to_list())


def test_repeated_leverage_cell_does_not_multiply_pitchers(june_2024):
    plays = value._plate_appearances(june_2024["pbp"], june_2024["runners"], value._final_games(june_2024["schedule"]))
    leverage = june_2024["leverage"]
    expected = value._entry_leverage(plays, leverage)
    replay = value._entry_leverage(plays, pl.concat([leverage, leverage]))
    assert replay.height == plays.height
    assert replay.equals(expected)
