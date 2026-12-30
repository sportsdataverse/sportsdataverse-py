"""B1 gates for the basketball adjustment ledger on the real 2024-25 men's season.

Pre-registered 2026-11-26 (basketball opponent-adjustment track, B1): per team the contributions sum to the season AdjEM to 1e-6, and a
leave-one-game-out influence equals an independent rerun without that game to 1e-6
(100 sampled games). The spec names a rerun of ``mbb_team_ratings``; the reruns here call its
fixed point, ``adjust_efficiency``, at tol 1e-12 on the same game rows (``mbb_team_ratings``
stops at 1e-4, which alone moves AdjEM by up to 4e-4). Never loosen these gates to pass.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import polars as pl
import pytest

from polars.testing import assert_frame_equal

from sportsdataverse.mbb.mbb_adjustment_ledger import (
    LEDGER_SCHEMA,
    adjustment_ledger,
    laplacian_adj_em,
    main_schedule_group,
)
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency

FIXTURE = Path(__file__).parents[1] / "fixtures" / "mbb_adjustment_ledger" / "game_eff_mbb_2025.parquet"
GATE = 1e-6


@pytest.fixture(scope="module")
def eff() -> pl.DataFrame:
    return pl.read_parquet(FIXTURE)


@pytest.fixture(scope="module")
def ledger(eff: pl.DataFrame) -> pl.DataFrame:
    return adjustment_ledger(eff)


def test_one_row_per_game_team_in_the_schema(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    assert ledger.schema == pl.Schema(LEDGER_SCHEMA)
    assert ledger.height == eff.height == 12570
    assert ledger.select("game_id", "team_id").is_unique().all()


def test_contributions_sum_to_the_season_rating(ledger: pl.DataFrame) -> None:
    per_team = ledger.group_by("team_id").agg(
        (pl.col(f"contribution_{s}").sum() - pl.col(f"adj_{s}").first()).abs().alias(s) for s in ("o", "d", "em")
    )
    for s in ("o", "d", "em"):
        assert per_team[s].max() < GATE, s


def test_ratings_match_the_shipped_solver(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    # The ledger's ratings are adjust_efficiency's fixed point, solved tighter than its 1e-4 default.
    shipped = adjust_efficiency(eff, league="mens")
    both = ledger.select("team_id", "adj_em").unique().join(shipped, on="team_id", suffix="_shipped")
    assert both.height == 700
    # observed 4.01e-4 on this season: the shipped default stops at tol 1e-4, the ledger at 1e-12
    assert (both["adj_em"] - both["adj_em_shipped"]).abs().max() < 5e-4


def test_laplacian_route_reproduces_the_fixed_point(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    teams = sorted(set(eff["team_id"].to_list()))
    index = {t: i for i, t in enumerate(teams)}
    rows = ledger.select("team_id", "opp_team_id", "off_eff", "def_eff", "home_term")
    v, played = laplacian_adj_em(
        np.array([index[t] for t in rows["team_id"]]),
        np.array([index[t] for t in rows["opp_team_id"]]),
        (rows["off_eff"] - rows["def_eff"] - rows["home_term"]).to_numpy(),
        len(teams),
    )
    assert played.all()
    em = dict(ledger.select("team_id", "adj_em").unique().iter_rows())
    assert max(abs(v[index[t]] - em[t]) for t in teams) < GATE


def test_loo_influence_equals_independent_reruns(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    games = np.sort(eff["game_id"].unique().to_numpy())
    sample = np.random.default_rng(20261215).choice(games, 100, replace=False)
    worst, checked = 0.0, 0
    for g in sample:
        rerun = adjust_efficiency(eff.filter(pl.col("game_id") != g), league="mens", tol=1e-12, max_iter=20000)
        after = dict(rerun.select("team_id", "adj_em").iter_rows())
        for team, adj_em, infl in (
            ledger.filter(pl.col("game_id") == g).select("team_id", "adj_em", "loo_influence").iter_rows()
        ):
            if team not in after:  # its only game: no rating without it
                assert infl is None
                continue
            worst = max(worst, abs(infl - (adj_em - after[team])))
            checked += 1
    assert checked >= 190
    assert worst < GATE


def test_loo_influence_is_not_a_no_op(ledger: pl.DataFrame) -> None:
    infl = ledger["loo_influence"].drop_nulls()
    assert infl.len() > 12000
    assert infl.abs().max() > 1.0  # a single game moves some team's AdjEM by a point or more


def test_empty_input_returns_the_schema() -> None:
    out = adjustment_ledger(pl.DataFrame(schema=pl.read_parquet_schema(FIXTURE)))
    assert out.height == 0 and out.schema == pl.Schema(LEDGER_SCHEMA)


def test_malformed_games_raise(eff: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="duplicate game-team"):
        adjustment_ledger(pl.concat([eff, eff.head(1)]), loo=False)
    one_sided = eff.filter(~((pl.col("game_id") == eff["game_id"][0]) & (pl.col("team_id") == eff["team_id"][0])))
    with pytest.raises(ValueError, match="not two mirrored rows"):
        adjustment_ledger(one_sided, loo=False)
    home_game = eff.filter(~pl.col("neutral_site"))["game_id"][0]
    both_away = eff.with_columns(
        is_home=pl.when(pl.col("game_id") == home_game).then(False).otherwise(pl.col("is_home"))
    )
    with pytest.raises(ValueError, match="not two mirrored rows"):
        adjustment_ledger(both_away, loo=False)
    null_site = eff.with_columns(
        neutral_site=pl.when(pl.col("game_id") == home_game).then(None).otherwise(pl.col("neutral_site"))
    )
    with pytest.raises(ValueError, match="not two mirrored rows"):
        adjustment_ledger(null_site, loo=False)
    nan_eff = eff.with_columns(
        off_eff=pl.when(pl.col("game_id") == home_game).then(float("nan")).otherwise(pl.col("off_eff"))
    )
    with pytest.raises(ValueError, match="not two mirrored rows"):
        adjustment_ledger(nan_eff, loo=False)


def test_unsettled_seasons_raise(eff: pl.DataFrame) -> None:
    # two teams that only played each other: their ratings swap every iteration
    pair = eff.filter(pl.col("game_id") == eff["game_id"][0]).with_columns(
        pl.col("game_id") + "_p", pl.col("team_id") + "_p", pl.col("opp_team_id") + "_p"
    )
    with pytest.raises(ValueError, match="played only each other"):
        adjustment_ledger(pl.concat([eff, pair]), loo=False)
    # two separate groups at different efficiency levels: AdjEM settles, AdjO / AdjD never do
    core = eff.group_by("team_id").len().filter(pl.col("len") >= 20).get_column("team_id")
    group = eff.filter(pl.col("team_id").is_in(core) & pl.col("opp_team_id").is_in(core))
    shifted = group.with_columns(
        pl.col("game_id") + "_b",
        pl.col("team_id") + "_b",
        pl.col("opp_team_id") + "_b",
        pl.col("off_eff") + 10.0,
        pl.col("def_eff") + 10.0,
    )
    with pytest.raises(ValueError, match="did not settle"):
        adjustment_ledger(pl.concat([group, shifted]), loo=False)


def test_main_schedule_group_drops_only_the_unlinked_teams(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    # the whole 2024-25 season is one linked group: nothing is dropped, and row order is kept
    assert_frame_equal(main_schedule_group(eff), eff)
    # a pair that only met each other, which the ledger refuses, first in the frame and in another
    # season too (each season is grouped on its own)
    pair = eff.filter(pl.col("game_id") == eff["game_id"][0]).with_columns(
        pl.col("game_id") + "_p", pl.col("team_id") + "_p", pl.col("opp_team_id") + "_p"
    )
    linked = main_schedule_group(pl.concat([pair, eff, pair.with_columns(pl.col("season") + 1)]))
    assert_frame_equal(linked.filter(pl.col("season") == 2025), eff)
    assert linked.filter(pl.col("season") == 2026).height == 2
    assert_frame_equal(adjustment_ledger(linked.filter(pl.col("season") == 2025)), ledger)
    # two groups of the same size: the one holding the lowest team id is kept, wherever it sits
    first = eff.filter(pl.col("game_id") == eff["game_id"][0])
    for order in ([pair, first], [first, pair]):
        tied = main_schedule_group(pl.concat(order))
        assert tied["game_id"].unique().to_list() == [first["game_id"][0]]
    empty = eff.clear()
    assert_frame_equal(main_schedule_group(empty), empty)


def test_two_disjoint_groups_and_an_idle_team(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    # Two disjoint, non-bipartite groups: the real season's games between teams with 20+ games
    # (the Division I core: few bridge games, so the test stays fast) and a copy with every id
    # relabeled.
    core = eff.group_by("team_id").len().filter(pl.col("len") >= 20).get_column("team_id")
    group = eff.filter(pl.col("team_id").is_in(core) & pl.col("opp_team_id").is_in(core))
    copy = group.with_columns(pl.col("game_id") + "_b", pl.col("team_id") + "_b", pl.col("opp_team_id") + "_b")
    one = adjustment_ledger(group)
    both = adjustment_ledger(pl.concat([group, copy]))
    solver = adjust_efficiency(pl.concat([group, copy]), league="mens", tol=1e-12, max_iter=20000)
    assert solver.height == 2 * one["team_id"].n_unique() > 600
    em = dict(both.select("team_id", "adj_em").unique().iter_rows())
    assert max(abs(em[t] - v) for t, v in solver.select("team_id", "adj_em").iter_rows()) < GATE
    # each group pinned on its own: the copy rates exactly as the original, LOO included
    orig = one.select("game_id", "team_id", "adj_em", "loo_influence")
    twin = both.filter(pl.col("team_id").str.ends_with("_b")).select(
        pl.col("game_id").str.strip_suffix("_b"), pl.col("team_id").str.strip_suffix("_b"), "adj_em", "loo_influence"
    )
    j = orig.join(twin, on=["game_id", "team_id"], suffix="_b", validate="1:1")
    assert j.height == group.height
    assert (j["adj_em"] - j["adj_em_b"]).abs().max() < GATE
    assert (j["loo_influence"] - j["loo_influence_b"]).abs().max() < GATE
    # an idle team (index past every played one) is 0 and flagged unplayed
    teams = sorted(set(eff["team_id"].to_list()))
    index = {t: i for i, t in enumerate(teams)}
    rows = ledger.select("team_id", "opp_team_id", "off_eff", "def_eff", "home_term")
    v, played = laplacian_adj_em(
        np.array([index[t] for t in rows["team_id"]]),
        np.array([index[t] for t in rows["opp_team_id"]]),
        (rows["off_eff"] - rows["def_eff"] - rows["home_term"]).to_numpy(),
        len(teams) + 1,
    )
    assert not played[-1] and v[-1] == 0.0 and played[:-1].all()


def test_wbb_shim_binds_the_womens_league(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib

    wbb = importlib.import_module(
        "sportsdataverse.wbb.wbb_adjustment_ledger"
    )  # the package re-exports a same-named function

    seen = {}
    monkeypatch.setattr(wbb, "mbb_adjustment_ledger", lambda seasons, **kw: seen.update(kw) or pl.DataFrame())
    wbb.wbb_adjustment_ledger(2025, loo=False, main_group=True, team_names=True)
    assert seen == {
        "league": "womens",
        "loo": False,
        "main_group": True,
        "team_names": True,
        "return_as_pandas": False,
    }
    assert wbb.__all__ == ["wbb_adjustment_ledger"]


def test_every_teams_only_game_matches_a_rerun(eff: pl.DataFrame, ledger: pl.DataFrame) -> None:
    # The 216 games that are some team's only game are bridges, served by a closed form (the
    # rest of the graph only re-levels); each is checked against an independent rerun.
    lone = eff.group_by("team_id").len().filter(pl.col("len") == 1).get_column("team_id")
    games = eff.filter(pl.col("team_id").is_in(lone)).get_column("game_id").unique().to_list()
    assert len(games) == 216
    worst = 0.0
    for g in games:
        rerun = adjust_efficiency(eff.filter(pl.col("game_id") != g), league="mens", tol=1e-12, max_iter=20000)
        after = dict(rerun.select("team_id", "adj_em").iter_rows())
        for team, adj_em, infl in (
            ledger.filter(pl.col("game_id") == g).select("team_id", "adj_em", "loo_influence").iter_rows()
        ):
            if team in after:
                worst = max(worst, abs(infl - (adj_em - after[team])))
            else:
                assert infl is None
    assert worst < GATE


def test_influence_missing_only_for_unrated_teams(ledger: pl.DataFrame) -> None:
    """The sole-game side drops out. The other team's influence still belongs on its own row."""
    sole_game = pl.len().over("team_id") == 1
    assert ledger.select((pl.col("loo_influence").is_null() == sole_game).all()).item()
    assert ledger["loo_influence"].drop_nulls().is_finite().all()
