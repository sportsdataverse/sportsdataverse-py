"""Rating error, committee order and no-champion conferences on the real 2024 and 2025 seasons (offline).

The constants were fitted on 2014-2023 (``tools/models/cfb_season_sims``), so these seasons are held out.
"""

from __future__ import annotations

import functools
import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest
from scipy.stats import spearmanr

from sportsdataverse.cfb import cfb_simulations as public_simulations
from sportsdataverse.cfb.cfb_simulations import (
    _ADJ_EPA_GAME_SD,
    _ADJ_EPA_RATING_SD,
    _COMMITTEE_POWER,
    _COMMITTEE_WINS_ABOVE,
    cfb_committee_rankings,
    cfb_ratings_compute_results,
    cfb_simulations,
)
from sportsdataverse.cfb.cfb_standings import cfb_playoff_seeds, cfb_standings

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "tests" / "fixtures" / "seedr" / "cfb_committee_2024_2025"
GAMES = pl.read_csv(FIXTURE / "games.csv")
TEAMS = pl.read_csv(FIXTURE / "teams.csv")


def _season(season: int) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """(games, teams, ratings) of one season; an FCS team is rated 0.15 below the lowest FBS team."""
    games = GAMES.filter(pl.col("season") == season)
    t = TEAMS.filter(pl.col("season") == season)
    ratings = t.select("team", pl.col("rating").fill_null(pl.col("rating").min() - 0.15), "games")
    return games, t.select("team", "conference", "division", "committee_rank"), ratings


def _blank_from(games: pl.DataFrame, week: int) -> pl.DataFrame:
    """The season as it stood before ``week``: later results nulled, title games not yet known."""
    result = pl.when(pl.col("week") < week).then(pl.col("result").cast(pl.Float64)).alias("result")
    return games.filter(pl.col("game_type") == "REG").with_columns(result)


def _ranked(season: int) -> pl.DataFrame:
    games, teams, ratings = _season(season)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank").with_columns(one)
    order = cfb_committee_rankings(cfb_standings(g, t, season=season), g, t, ratings=ratings)
    return order.join(teams.select("team", "committee_rank"), on="team", how="left")


def test_constants_are_the_ones_the_fit_wrote() -> None:
    fit = json.loads((ROOT / "tools/models/cfb_season_sims/season_sims.json").read_text(encoding="utf-8"))
    assert fit["rating_sd_points"] == _ADJ_EPA_RATING_SD
    assert fit["game_sd_points"] == _ADJ_EPA_GAME_SD
    assert fit["committee_weights_points"] == {
        "wins_above": _COMMITTEE_WINS_ABOVE,
        "power_conference": _COMMITTEE_POWER,
    }


@pytest.mark.parametrize(("season", "top12", "spearman"), [(2024, 10, 0.862), (2025, 11, 0.939)])
def test_committee_order_matches_the_real_one(season: int, top12: int, spearman: float) -> None:
    """Observed 2026-12-24 on the held-out seasons; win percentage gives 10 / 0.569 and 9 / 0.607."""
    out = _ranked(season)
    assert out["rank"].n_unique() == out.height == {2024: 134, 2025: 136}[season]  # FBS teams only
    real = out.filter(pl.col("committee_rank").is_not_null())
    assert real.height == 25
    assert real.filter((pl.col("committee_rank") <= 12) & (pl.col("rank") <= 12)).height == top12
    assert spearmanr(real["rank"], real["committee_rank"])[0] == pytest.approx(spearman, abs=5e-4)


@pytest.mark.parametrize("season", [2024, 2025])
def test_an_fbs_only_team_table_gives_the_same_order(season: int) -> None:
    """FCS opponents keep the rating they were given when ``teams`` lists only the FBS field."""
    games, teams, ratings = _season(season)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank").with_columns(one)
    st = cfb_standings(g, t, season=season)
    fbs = t.filter(pl.col("division") == "FBS")
    assert fbs.height < t.height
    everyone = cfb_committee_rankings(st, g, t, ratings=ratings)
    assert cfb_committee_rankings(st, g, fbs, ratings=ratings).equals(everyone)


def test_the_pac_12_counts_as_a_power_conference_through_2023() -> None:
    """As in the fit. The 2024 teams and games, ranked as if they were an earlier season's."""
    games, teams, ratings = _season(2024)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank").with_columns(one)
    st = cfb_standings(g, t, season=2024)
    scores = {
        s: cfb_committee_rankings(st, g, t, ratings=ratings, season=s).sort("team").select("team", "score")
        for s in (None, 2023, 2024)
    }
    assert scores[None].equals(scores[2024])
    gain = scores[2023].with_columns((pl.col("score") - scores[2024]["score"]).alias("gain"))
    pac12 = t.filter(pl.col("conference") == "Pac-12")["team"].sort().to_list()
    assert len(pac12) == 2
    assert gain.filter(pl.col("gain") != 0)["team"].to_list() == pac12
    assert gain.filter(pl.col("gain") != 0)["gain"].to_list() == pytest.approx([_COMMITTEE_POWER] * 2)


def test_games_without_a_neutral_column_count_as_home_games() -> None:
    games, teams, ratings = _season(2024)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank").with_columns(one)
    st = cfb_standings(g, t, season=2024)
    at_home = cfb_committee_rankings(st, g.with_columns(pl.lit(0).alias("neutral")), t, ratings=ratings)
    assert cfb_committee_rankings(st, g.drop("neutral"), t, ratings=ratings).equals(at_home)


def test_numeric_team_ids_rank_like_names() -> None:
    """Integer ids in every frame join, and give the scores the names give."""
    games, teams, ratings = _season(2025)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank").with_columns(one)
    ids = {name: 1000 + i for i, name in enumerate(teams["team"])}

    def num(df: pl.DataFrame, *cols: str) -> pl.DataFrame:
        return df.with_columns(pl.col(c).replace_strict(ids, return_dtype=pl.Int64) for c in cols)

    named = cfb_committee_rankings(cfb_standings(g, t, season=2025), g, t, ratings=ratings)
    g_id, t_id, r_id = num(g, "home_team", "away_team"), num(t, "team"), num(ratings, "team")
    st_id = num(cfb_standings(g, t, season=2025), "team")
    numbered = cfb_committee_rankings(st_id, g_id, t_id, ratings=r_id)
    assert numbered["score"].to_list() == pytest.approx(named["score"].to_list())
    assert numbered["team"].to_list() == [str(ids[x]) for x in named["team"]]

    blank = g_id.with_columns(pl.when(pl.col("week") < 14).then(pl.col("result").cast(pl.Float64)).alias("result"))
    out = cfb_ratings_compute_results(
        t_id, blank, 14, ratings=r_id, rating_type="adj_epa", rating_sd="fitted", rng=np.random.default_rng(1)
    )
    assert out["games"].filter(pl.col("week") == 14)["result"].null_count() == 0


def test_rating_error_widens_win_totals_and_lasts_all_season() -> None:
    """2025 from week 4: a team's win total spreads more, and one draw per team serves every week."""
    games, teams, ratings = _season(2025)
    games = _blank_from(games, 4)
    ratings = ratings.with_columns(games=pl.lit(3))
    kw = {"simulations": 200, "sim_include": "REG", "seed": 11}

    def spread(**extra: object) -> float:
        cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa", **extra)
        st = cfb_simulations(games, teams, compute_results=cr, **kw)["standings"]
        fbs = st.join(teams.filter(pl.col("division") == "FBS").select("team"), on="team")
        return float(fbs.group_by("team").agg(pl.col("wins").std())["wins"].mean())

    assert spread(rating_sd="fitted") > 1.2 * spread()

    t = pl.concat([teams.select(pl.lit(s, pl.Int64).alias("sim"), "team") for s in (1, 2)])
    g = pl.concat([games.drop("season").with_columns(pl.lit(s, pl.Int64).alias("sim")) for s in (1, 2)])
    rng = np.random.default_rng(3)
    first = cfb_ratings_compute_results(t, g, 4, ratings=ratings, rating_type="adj_epa", rating_sd="fitted", rng=rng)
    again = cfb_ratings_compute_results(
        first["teams"], first["games"], 5, ratings=ratings, rating_type="adj_epa", rating_sd="fitted", rng=rng
    )
    assert first["teams"]["_rating_shock"].to_list() == again["teams"]["_rating_shock"].to_list()
    assert first["teams"]["_rating_shock"].std() == pytest.approx(_ADJ_EPA_RATING_SD["0-3"], rel=0.15)


def test_rating_error_is_off_by_default_and_checked() -> None:
    games, teams, ratings = _season(2025)
    games = _blank_from(games, 14).drop("season").with_columns(pl.lit(1, pl.Int64).alias("sim"))
    t = teams.select(pl.lit(1, pl.Int64).alias("sim"), "team")
    run = functools.partial(cfb_ratings_compute_results, t, games, 14, ratings=ratings)
    plain = run(rating_type="adj_epa", rng=np.random.default_rng(5))
    zero = run(rating_type="adj_epa", margin_sd=None, rating_sd=None, rng=np.random.default_rng(5))
    assert plain["teams"].columns == ["sim", "team"]
    assert plain["games"].equals(zero["games"])
    with pytest.raises(ValueError, match="fitted"):
        run(rating_type="raw_epa", rating_sd="fitted")
    with pytest.raises(ValueError, match="at least 0"):
        run(rating_type="adj_epa", rating_sd=-1.0)


def test_each_simulation_is_seeded_from_its_own_season() -> None:
    """A rankings function sees each simulated season, and the bracket follows its order."""
    games, teams, ratings = _season(2025)
    seen: dict[str, pl.DataFrame] = {}

    def order(standings: pl.DataFrame, g: pl.DataFrame, t: pl.DataFrame) -> pl.DataFrame:
        seen["order"] = cfb_committee_rankings(standings, g, t, ratings=ratings)
        return seen["order"]

    cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa", rating_sd="fitted")
    out = public_simulations(_blank_from(games, 13), teams, simulations=20, seed=2, compute_results=cr, rankings=order)
    ranks = seen["order"]
    assert ranks["sim"].n_unique() == 20
    top = ranks.filter(pl.col("rank") <= 4).group_by("sim").agg(pl.col("team").sort()).sort("sim")
    assert top["team"].n_unique() > 1  # the order differs between simulated seasons
    seeds = out["standings"].filter(pl.col("seed") <= 4).group_by("sim").agg(pl.col("team").sort()).sort("sim")
    assert seeds["team"].to_list() == top["team"].to_list()  # straight seeding from 2025 on


def test_the_bracket_is_seeded_from_the_standings_the_function_saw() -> None:
    """Random ties are not broken a second time between the rankings function and the seeding."""
    games, teams, ratings = _season(2025)
    seen: dict[str, pl.DataFrame] = {}

    def order(standings: pl.DataFrame, g: pl.DataFrame, t: pl.DataFrame) -> pl.DataFrame:
        seen["standings"] = standings
        return cfb_committee_rankings(standings, g, t, ratings=ratings)

    cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa")
    out = cfb_simulations(
        _blank_from(games, 10),
        teams,
        simulations=30,
        seed=4,
        compute_results=cr,
        rankings=order,
        tiebreaker_depth="RANDOM",
    )
    assert out["standings"].drop("seed").equals(seen["standings"])


def test_a_season_with_no_exempt_conference_simulates_at_full_size() -> None:
    """Outside 2024 and 2025 every conference has a champion; the 2025 schedule relabelled 2026 must still run."""
    games, teams, ratings = _season(2025)
    games = _blank_from(games, 13).with_columns(pl.lit(2026, pl.Int64).alias("season"))
    cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa")
    out = cfb_simulations(games, teams, simulations=500, seed=6, compute_results=cr, sim_include="CONF")
    pac = out["standings"].filter(pl.col("conference") == "Pac-12")
    assert pac["conf_champ"].sum() == 500


def test_playoff_seeds_use_each_simulations_own_rows() -> None:
    """Two copies of 2025 with opposite rankings get opposite top seeds; a repeated (sim, team) is refused."""
    games, teams, ratings = _season(2025)
    one = pl.lit(1, pl.Int64).alias("sim")
    g, t = games.drop("season").with_columns(one), teams.drop("committee_rank")
    st = cfb_standings(g, t, season=2025)
    st = pl.concat([st, st.with_columns(pl.lit(2, st.schema["sim"]).alias("sim"))])
    ranks = cfb_committee_rankings(st.filter(pl.col("sim") == 1), g, t.with_columns(one), ratings=ratings)
    flipped = ranks.with_columns(pl.lit(2, pl.Int64).alias("sim"), (ranks.height + 1 - pl.col("rank")).alias("rank"))
    both = pl.concat([ranks, flipped])
    seeds = cfb_playoff_seeds(st, season=2025, rankings=both)
    first = dict(seeds.filter(pl.col("seed") == 1).select("sim", "team").iter_rows())
    assert first[1] == ranks.filter(pl.col("rank") == 1)["team"][0]
    assert first[2] != first[1]
    with pytest.raises(ValueError, match="duplicate"):
        cfb_playoff_seeds(st, season=2025, rankings=pl.concat([ranks, ranks]))
    with pytest.raises(ValueError, match="no rows for some sims"):
        cfb_playoff_seeds(st, season=2025, rankings=ranks)
    shared = cfb_playoff_seeds(st, season=2025, rankings=ranks.drop("sim")).filter(pl.col("seed") == 1)
    assert shared["team"].n_unique() == 1


@pytest.mark.parametrize("season", [2024, 2025])
def test_two_team_pac_12_has_no_title_game_and_no_champion(season: int) -> None:
    """The 2024 and 2025 Pac-12 was two teams: no title game was played and nobody was champion."""
    games, teams, ratings = _season(season)
    cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa")
    out = cfb_simulations(_blank_from(games, 12), teams, simulations=5, seed=1, compute_results=cr, sim_include="CONF")
    pac = teams.filter(pl.col("conference") == "Pac-12")["team"].to_list()
    assert sorted(pac) == ["Oregon State", "Washington State"]
    title = out["games"].filter(pl.col("game_type") == "CONF_CHAMP")
    assert title.height > 0
    assert title.filter(pl.col("home_team").is_in(pac) | pl.col("away_team").is_in(pac)).height == 0
    st = out["standings"]
    assert not st.filter(pl.col("team").is_in(pac))["conf_champ"].any()
    assert st.filter(pl.col("conference") == "SEC")["conf_champ"].sum() == 5


def test_a_real_season_under_the_24_team_rules() -> None:
    """2025's games relabelled 2027: no power title games, 24 teams, eight byes, 23 playoff games, 16 of them on campus."""
    games, teams, ratings = _season(2025)
    games = _blank_from(games, 13).with_columns(pl.lit(2027, pl.Int64).alias("season"))
    cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="adj_epa")
    order = functools.partial(cfb_committee_rankings, ratings=ratings)
    sims = 20
    out = cfb_simulations(games, teams, simulations=sims, seed=2, compute_results=cr, rankings=order)
    st, played = out["standings"], out["games"]
    power = ["ACC", "Big Ten", "Big 12", "SEC"]

    titles = (
        played.filter(pl.col("game_type") == "CONF_CHAMP")
        .join(teams.select(pl.col("team").alias("home_team"), "conference"), on="home_team")
        .group_by("sim", "conference")
        .len()
    )
    # each of the other six FBS conferences still plays one in every season
    fbs = titles.filter(pl.col("conference").is_in(teams.filter(pl.col("division") == "FBS")["conference"].to_list()))
    others = ["American Athletic", "Conference USA", "Mid-American", "Mountain West", "Pac-12", "Sun Belt"]
    assert sorted(fbs["conference"].unique()) == others
    assert fbs.height == len(others) * sims
    assert titles["len"].unique().to_list() == [1]
    champs = st.filter(pl.col("conference").is_in(power) & pl.col("conf_champ"))
    assert champs.height == 4 * sims
    assert champs["conf_rank"].unique().to_list() == [1]
    assert champs["seed"].null_count() == 0

    assert st.group_by("sim").agg(pl.col("seed").drop_nulls().sort())["seed"].to_list() == [list(range(1, 25))] * sims
    assert out["overall"]["made_playoff"].sum() == pytest.approx(24)
    assert out["overall"]["first_round_bye"].sum() == pytest.approx(8)
    assert out["overall"]["won_cfp"].sum() == pytest.approx(1)
    post = (
        played.filter(pl.col("game_type") == "POST")
        .group_by("week")
        .agg(pl.len(), pl.col("neutral").mean())
        .sort("week")
    )
    assert post["len"].to_list() == [8 * sims, 8 * sims, 4 * sims, 2 * sims, sims]
    assert post["neutral"].to_list() == [0, 0, 1, 1, 1]
