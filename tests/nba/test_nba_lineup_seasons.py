"""BB-D4: NBA / WNBA lineup seasons, on committed real captures.

Fixtures (``tests/fixtures/bb_lineup_seasons``, README there; none synthetic): every 2024-25
regular-season game of three NBA teams and 16 games of the 2025 WNBA season, from the
``*_stats_pbp``, ``*_stats_game_lineups``, ``*_stats_possessions`` and ``*_stats_schedules``
releases, plus stats.nba.com's five-man ``lineups`` dashboard (Base and Advanced totals) for the
three teams, the oracle.

The gates are the values observed on these games; never lower one to make a change pass. Points
are equal to stats.nba.com's on 81 of the 96 units over 50 possessions and minutes within 30 s on
87; the net rating differs mostly through possessions, which stats.nba.com credits to every lineup
on the floor during one (these give each possession to the lineup that started it), so our points
over its possessions give back its ORtg. The plan's acceptance ("over 200 poss, net within 2.0")
holds for 5 of the 12 units here and 64.6% of the league (fixture README). The
``bb-lineup-seasons`` rows of ``tests/mutants/registry.yaml`` go red here.
"""

from __future__ import annotations

import importlib
from functools import cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._common.lineup_seasons import (
    lineup_count_schema,
    lineup_seasons,
    lineup_seasons_league_averages,
    lineup_seasons_schema,
)
from sportsdataverse._common.rate_gates import TEAM_MIN_N
from sportsdataverse.nba import nba_loaders
from sportsdataverse.nba.nba_game_impact import nba_impact_rows
from sportsdataverse.nba.nba_lineup_seasons import nba_lineup_count_rows, nba_lineup_seasons
from sportsdataverse.wnba import wnba_loaders
from sportsdataverse.wnba.wnba_lineup_seasons import wnba_lineup_seasons
from tests.lineup_warnings import IGNORE_LINEUP_SEASONS_SHORT

# The published 2024-25 NBA and 2025 WNBA lineups here hold games with stretches of fewer than
# five distinct players (11 NBA games, WNBA 1022500218), which warns LineupTotalsWarning.
# tests/nba/test_nba_lineup_totals.py asserts those game sets; the tests here ignore the warning
# only while it names exactly them (tests/lineup_warnings.py).
pytestmark = list(IGNORE_LINEUP_SEASONS_SHORT.values())

adapter = importlib.import_module("sportsdataverse.nba.nba_lineup_seasons")

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_lineup_seasons"
LEAGUES = {"nba": "00", "wnba": "10"}
#: The three NBA teams whose whole regular season the fixture holds.
NBA_TEAMS = (1610612750, 1610612755, 1610612756)
_TOTALS = ("minutes", "poss", "opp_poss", "pts", "opp_pts")
_NS = ("efg_pct_n", "opp_efg_pct_n", "orb_pct_n", "opp_orb_pct_n")
#: The rank direction of every rate: True when the lowest value ranks 1 (written out, not imported).
LOW_FIRST = {
    "off_rtg": False, "def_rtg": True, "net_rtg": False, "efg_pct": False, "tov_pct": True,
    "orb_pct": False, "ft_rate": False, "opp_efg_pct": True, "opp_tov_pct": False,
    "opp_orb_pct": True, "opp_ft_rate": True,
}  # fmt: skip


def _read(lg: str, name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"{lg}_{name}_2025.parquet")


@cache
def _built(lg: str, level: str | None = None) -> pl.DataFrame:
    poss, schedule = _read(lg, "possessions"), _read(lg, "schedule")
    rows = nba_impact_rows(_read(lg, "pbp"), _read(lg, "game_lineups"), poss, schedule, league_id=LEAGUES[lg])
    counts = nba_lineup_count_rows(poss, schedule, pbp=_read(lg, "pbp"))
    return lineup_seasons(rows, counts, player_dtype=pl.Int64(), min_poss=400, zones=True, level=level)


def _oracle() -> pl.DataFrame:
    """stats.nba.com's five-man units for the three teams: Advanced poss/ratings beside Base pts/min."""
    dash = _read("nba", "lineups_dashboard").with_columns(
        pl.col("group_id")
        .str.strip_chars("-")
        .str.split("-")
        .cast(pl.List(pl.Int64))
        .list.sort()
        .cast(pl.List(pl.Utf8))
        .list.join("-")
        .alias("lineup_id")
    )
    adv = dash.filter(pl.col("measure_type") == "advanced").select(
        "team_id",
        "lineup_id",
        pl.col("poss").alias("o_poss"),
        "off_rating",
        "net_rating",
        "efg_pct",
        "tm_tov_pct",
        "oreb_pct",
    )
    base = dash.filter(pl.col("measure_type") == "base").select(
        "team_id", "lineup_id", pl.col("pts").alias("o_pts"), pl.col("min").alias("o_min")
    )
    return adv.join(base, on=["team_id", "lineup_id"], how="inner", validate="1:1")


def test_five_man_units_match_stats_nba_lineups() -> None:
    fives = _built("nba").filter(pl.col("n_players") == 5)
    oracle = _oracle()
    assert (
        oracle.schema["lineup_id"] == fives.schema["lineup_id"] and oracle.schema["team_id"] == fives.schema["team_id"]
    )
    joined = oracle.join(fives, on=["team_id", "lineup_id"], how="left", suffix="_ours", validate="1:1")
    assert joined.height == 206 and joined["poss"].null_count() == 0  # every stats.nba.com unit is here
    # Units over 50 possessions: points scored are equal on 81 of 96, minutes within 30 s on 87.
    big = joined.filter(pl.col("o_poss") >= 50)
    assert big.height == 96
    assert big.filter(pl.col("pts") == pl.col("o_pts")).height >= 81
    assert big.filter((pl.col("minutes") - pl.col("o_min")).abs() <= 0.5).height >= 87
    # Units over 200 possessions (the plan's gate population): 12 units.
    top = joined.filter(pl.col("o_poss") > 200)
    d_net = (top["net_rtg"] - top["net_rating"]).abs()
    assert top.height == 12
    # observed 4.298 / 2.127; the largest (team 1610612750, 203497-1629638-1629675-1630162-1630183) has
    # stats.nba.com's points and minutes exactly, and 197 possessions to its 204
    assert d_net.max() <= 4.3 and d_net.median() <= 2.13
    assert top.select(pl.corr("net_rtg", "net_rating")).item() >= 0.993  # observed 0.9932
    assert (top["efg_pct_ours"] - top["efg_pct"]).abs().max() <= 0.030  # observed 0.0296
    assert (top["tov_pct"] - top["tm_tov_pct"]).abs().max() <= 0.017  # observed 0.0169
    assert (top["orb_pct"] - top["oreb_pct"]).abs().max() <= 0.030  # observed 0.0296
    # stats.nba.com counts a possession for every lineup on the floor during it, so its counts run higher.
    assert 0.94 <= (top["poss"] / top["o_poss"]).median() <= 0.97  # observed 0.955
    # ... and that is the whole gap: our points over its possessions give back its ORtg.
    assert (100 * top["pts"] / top["o_poss"] - top["off_rating"]).abs().median() <= 0.05  # observed 0.043


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_smaller_units_are_multiples_of_the_fives(lg: str) -> None:
    out = _built(lg)
    # A pair or trio can recur in many fives. All appearances must land on one canonical key.
    assert not out.select("season", "team_id", "n_players", "lineup_id").is_duplicated().any()
    for size in (2, 3, 4, 5):
        group = out.filter(pl.col("n_players") == size)
        players = group.select(f"player_{i}" for i in range(1, size + 1)).iter_rows()
        for ids, key in zip(players, group["lineup_id"], strict=True):
            assert len(set(ids)) == size
            assert key == "-".join(map(str, sorted(ids)))
    cols = [*_TOTALS, *_NS, "tov_pct_n"]
    per = out.group_by("team_id", "n_players").agg(pl.col(cols).sum())
    fives = per.filter(pl.col("n_players") == 5).drop("n_players")
    for k, times in ((2, 10), (3, 10), (4, 5)):  # subsets of five
        units = per.filter(pl.col("n_players") == k).drop("n_players")
        both = fives.join(units, on="team_id", suffix=f"_{k}", validate="1:1")
        assert both.height == fives.height > 0
        for c in cols:
            ratio = both[f"{c}_{k}"] / both[c]
            assert ((ratio - times).abs() < 1e-5).all(), f"{lg} {k}-man {c}: {ratio.to_list()}"
    assert out.filter(pl.col("n_players") == 2)["player_3"].null_count() == out.filter(pl.col("n_players") == 2).height


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_five_man_counts_add_up_to_the_possessions(lg: str) -> None:
    """Per team, the five-man rows hold every possession and count of the team's full-lineup possessions."""
    out = _built(lg).filter(pl.col("n_players") == 5)
    poss = _read(lg, "possessions").with_columns(
        (pl.col("fg2a") + pl.col("fg3a")).alias("fga"),
        *[
            pl.concat_list([f"{s}_player_{i}" for i in range(1, 6)])
            .list.drop_nulls()
            .list.n_unique()
            .eq(5)
            .alias(f"{s}_5")
            for s in ("off", "def")
        ],
    )
    offense = (
        poss.filter("off_5")
        .group_by(pl.col("offense_team_id").alias("team_id"))
        .agg(
            pl.len().alias("poss"),
            pl.col("fga").sum().alias("fga"),
            (pl.col("oreb") + pl.col("dreb")).sum().alias("chances"),
        )
    )
    defense = (
        poss.filter("def_5")
        .group_by(pl.col("defense_team_id").alias("team_id"))
        .agg(
            pl.len().alias("opp_poss"),
            pl.col("fga").sum().alias("opp_fga"),
            (pl.col("oreb") + pl.col("dreb")).sum().alias("opp_chances"),
        )
    )
    ours = out.group_by("team_id").agg(pl.col("poss", "opp_poss", *_NS).sum())
    both = ours.join(offense, on="team_id", suffix="_raw").join(defense, on="team_id", suffix="_raw")
    teams = set(_read(lg, "schedule")["home_team_id"]) | set(_read(lg, "schedule")["away_team_id"])
    assert both.height == len(teams)
    assert (both["poss"] == both["poss_raw"]).all() and (both["opp_poss"] == both["opp_poss_raw"]).all()
    assert (both["efg_pct_n"] == both["fga"]).all() and (both["opp_efg_pct_n"] == both["opp_fga"]).all()
    assert (both["orb_pct_n"] == both["chances"]).all() and (both["opp_orb_pct_n"] == both["opp_chances"]).all()


def test_ranks_follow_the_gate_and_direction() -> None:
    out = _built("nba").filter(pl.col("team_id").is_in(NBA_TEAMS))
    gate = (pl.col("poss") + pl.col("opp_poss")) >= 400
    for k in (2, 3, 4, 5):
        units = out.filter(pl.col("n_players") == k)
        ranked = units.filter(pl.col("net_rtg_rank").is_not_null())
        assert ranked.height >= 10 and ranked.filter(~gate).height == 0
        for m, low in LOW_FIRST.items():
            rated = units.filter(pl.col(f"{m}_rank").is_not_null())
            best = rated.filter(pl.col(f"{m}_rank") == pl.col(f"{m}_rank").min())[m]
            assert (best == (rated[m].min() if low else rated[m].max())).all(), f"{k}-man {m}"
        assert (ranked["net_rtg_n"] == ranked["poss"] + ranked["opp_poss"]).all()
        assert units.filter(gate & pl.col("net_rtg_rank").is_null()).height == 0
        # BB-G8: per 75 possessions is 0.75 x the rating, its rank, percentile and sample copied
        for m, r in (("pts_per75", "off_rtg"), ("opp_pts_per75", "def_rtg"), ("plus_minus_per75", "net_rtg")):
            assert ((units[m] - 0.75 * units[r]).abs() < 1e-9).all(), (k, m)
            assert units[m].null_count() == units[r].null_count(), (k, m)  # .all() skips nulls
            for s in ("rank", "pct", "n"):
                assert units[f"{m}_{s}"].equals(units[f"{r}_{s}"]), (k, m, s)
        scored = units.filter(pl.col("poss") > 0)
        assert ((scored["pts_per75"] - 75 * scored["pts"] / scored["poss"]).abs() < 1e-9).all()


def test_league_averages_cover_each_unit_size() -> None:
    out = _built("nba")
    avg = lineup_seasons_league_averages(out, level="nba", min_poss=400)
    five = avg.filter((pl.col("category") == "lineup_seasons_5man") & (pl.col("metric") == "net_rtg"))
    qualified = out.filter((pl.col("n_players") == 5) & (pl.col("poss") + pl.col("opp_poss") >= 400))
    gated = qualified.filter(pl.col("net_rtg_n") >= TEAM_MIN_N["nba"]["net_rtg"])
    # the cohort is the units over min_poss whose own sample also clears the net-rating gate
    assert five["n"].item() == gated.height < qualified.height and five["qualifier_min"].item() == 400.0
    assert set(avg["category"]) == {f"lineup_seasons_{k}man" for k in (2, 3, 4, 5)}


def test_public_builder_reads_the_start_year(monkeypatch: pytest.MonkeyPatch) -> None:
    def fixture(lg: str, name: str, want: int):  # type: ignore[no-untyped-def]
        def load(seasons: list[int]) -> pl.DataFrame:
            assert list(seasons) == [want], f"{name}: called with {seasons}"
            return _read(lg, name)

        return load

    names = {"pbp": "pbp", "game_lineups": "game_lineups", "possessions": "possessions", "schedules": "schedule"}
    for loader, name in names.items():
        monkeypatch.setattr(nba_loaders, f"load_nba_stats_{loader}", fixture("nba", name, 2024))
        monkeypatch.setattr(wnba_loaders, f"load_wnba_stats_{loader}", fixture("wnba", name, 2025))
    seen: list[object] = []
    real = adapter.lineup_seasons

    def spy(*args: object, **kwargs: object) -> pl.DataFrame:
        seen.append(kwargs["level"])
        return real(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(adapter, "lineup_seasons", spy)
    built = nba_lineup_seasons(2025)
    assert built.equals(_built("nba", level="nba"))
    assert {"rim_rate", "opp_mid_pct", "fg3_rate_rank"} <= set(built.columns)  # the pbp reaches the zone counts
    fives = built.filter((pl.col("n_players") == 5) & (pl.col("rim_rate").is_not_null()))
    assert fives.height > 0
    shares = fives.select(pl.col("rim_rate") + pl.col("mid_rate") + pl.col("fg3_rate")).to_series()
    assert ((shares - 1).abs() < 1e-9).all()  # rim, mid and three split every field-goal attempt
    # no unit reaches the NBA fg3_pct gate of 1,800 attempts (the fixture's most is 1,722, a 2-man unit)
    assert built["fg3_pct_rank"].null_count() == built.height
    made = fives.select(
        ((pl.col(f"{z}_pct") * pl.col(f"{z}_pct_n")).sum() / pl.col(f"{z}_pct_n").sum()).alias(z)
        for z in ("rim", "mid")
    )
    assert made["rim"][0] > made["mid"][0] + 0.1  # rim twos go in far more often: the split is not reversed
    assert not _built("nba", level="nba").equals(_built("nba"))  # the adapter's level gate changes ranks
    assert nba_lineup_seasons(2025, season_type="preseason").height == 0  # the fixture has no preseason game
    assert set(seen) == {"nba"}
    seen.clear()
    wnba = wnba_lineup_seasons(2025)
    assert seen == ["wnba"]  # each adapter passes its own level: a stricter one would pass the null checks below
    w = wnba.filter(pl.col("rim_rate").is_not_null())  # the WNBA builder reads its pbp for the zones too
    assert w.height > 0 and ((w["rim_rate"] + w["mid_rate"] + w["fg3_rate"] - 1).abs() < 1e-9).all()
    ranked = wnba.filter(pl.col("net_rtg_rank").is_not_null())
    assert ranked.filter(pl.col("poss") + pl.col("opp_poss") < 200).height == 0  # the WNBA floor is 200
    over_floor = wnba.filter(pl.col("poss") + pl.col("opp_poss") >= 200)
    thin = over_floor.filter(pl.col("net_rtg_n") < TEAM_MIN_N["wnba"]["net_rtg"])
    assert thin.height > 0 and thin["net_rtg_rank"].null_count() == thin.height  # the WNBA sample gate
    assert (
        wnba.filter(pl.col("n_players") == 5)["poss"].sum()
        == _built("wnba").filter(pl.col("n_players") == 5)["poss"].sum()
    )


def test_empty_input_bad_counts_and_bad_args() -> None:
    schema = lineup_seasons_schema(pl.Int64())
    empty_rows = nba_impact_rows(pl.DataFrame(), pl.DataFrame(), pl.DataFrame(), pl.DataFrame())
    empty = lineup_seasons(
        empty_rows, pl.DataFrame(schema=lineup_count_schema(pl.Int64())), player_dtype=pl.Int64(), min_poss=1
    )
    assert empty.height == 0 and empty.schema == pl.Schema(schema)
    assert nba_lineup_count_rows(pl.DataFrame(), pl.DataFrame()).schema == pl.Schema(lineup_count_schema(pl.Int64()))
    with pytest.raises(KeyError, match="counts missing columns"):
        lineup_seasons(empty_rows, pl.DataFrame({"season": [2025]}), player_dtype=pl.Int64(), min_poss=1)
    with pytest.raises(ValueError, match="league_id"):
        nba_lineup_seasons(2025, league_id="20")
    with pytest.raises(ValueError, match="season_type"):
        nba_lineup_seasons(2025, season_type="Regular Season")


def test_a_game_needs_both_play_by_play_and_possessions() -> None:
    """A game missing either release adds nothing: not points without possessions, nor shots."""
    pbp, lineups = _read("nba", "pbp"), _read("nba", "game_lineups")
    poss, schedule = _read("nba", "possessions"), _read("nba", "schedule")
    games = schedule["game_id"].sort().to_list()
    no_pbp, no_poss = games[0], games[1]
    gapped = lineup_seasons(
        nba_impact_rows(
            pbp.filter(pl.col("game_id") != no_pbp), lineups, poss.filter(pl.col("game_id") != no_poss), schedule
        ),
        nba_lineup_count_rows(poss.filter(pl.col("game_id") != no_poss), schedule),
        player_dtype=pl.Int64(),
        min_poss=400,
    )
    kept = schedule.filter(~pl.col("game_id").is_in([no_pbp, no_poss]))
    clean = lineup_seasons(
        nba_impact_rows(pbp, lineups, poss, kept),
        nba_lineup_count_rows(poss, kept),
        player_dtype=pl.Int64(),
        min_poss=400,
    )
    assert gapped.equals(clean)


def test_wnba_half_seasons_count_the_whole_game() -> None:
    """Through 2005 the WNBA played two 20-minute halves: five-man minutes are the game's length."""
    frames = {
        n: pl.read_parquet(FIX / f"wnba_{n}_2005.parquet") for n in ("pbp", "game_lineups", "possessions", "schedule")
    }
    rows = nba_impact_rows(
        frames["pbp"], frames["game_lineups"], frames["possessions"], frames["schedule"], league_id="10"
    )
    out = lineup_seasons(
        rows, nba_lineup_count_rows(frames["possessions"], frames["schedule"]), player_dtype=pl.Int64(), min_poss=200
    )
    periods = frames["pbp"].group_by("game_id").agg(pl.col("period").max())
    length = periods.select("game_id", (2400 + 300 * (pl.col("period") - 2)).alias("game_minutes_x60"))
    sched = frames["schedule"].select("game_id", "home_team_id", "away_team_id")
    teams = pl.concat([sched.select("game_id", pl.col(f"{s}_team_id").alias("team_id")) for s in ("home", "away")])
    want = (
        teams.join(length, on="game_id").group_by("team_id").agg((pl.col("game_minutes_x60").sum() / 60).alias("want"))
    )
    got = out.filter(pl.col("n_players") == 5).group_by("team_id").agg(pl.col("minutes").sum())
    both = want.join(got, on="team_id", validate="1:1")
    assert both.height == 6 and set(periods["period"]) == {2, 4}  # six teams; three regulation games, one 2OT
    assert ((both["minutes"] - both["want"]).abs() < 1e-3).all(), both


def test_null_counts_raise_only_in_the_built_games() -> None:
    poss, schedule = _read("nba", "possessions"), _read("nba", "schedule")
    game = schedule["game_id"].sort()[0]
    gapped = poss.with_columns(pl.when(pl.col("game_id") == game).then(None).otherwise(pl.col("fg3a")).alias("fg3a"))
    with pytest.raises(ValueError, match="fg3a"):
        nba_lineup_count_rows(gapped, schedule)
    # the same null in a game the build leaves out (another season type, say) is never read
    others = schedule.filter(pl.col("game_id") != game)
    assert nba_lineup_count_rows(gapped, others).equals(nba_lineup_count_rows(poss, others))


def test_a_rim_attempt_is_a_two_under_4_ft_from_the_coordinates() -> None:
    # the fixture pbp has no x_legacy / y_legacy (the release has): placed at their whole-foot shot_distance the
    # counts stay those of shot_distance; the 4 ft twos moved to 3.7 ft (which the whole-foot distance rounds to 4)
    # join the rim, and the twos split the same way overall
    poss, schedule, pbp = _read("nba", "possessions"), _read("nba", "schedule"), _read("nba", "pbp")
    plain = nba_lineup_count_rows(poss, schedule, pbp=pbp)
    placed = pbp.with_columns((pl.col("shot_distance") * 10).alias("x_legacy"), pl.lit(0).alias("y_legacy"))
    assert nba_lineup_count_rows(poss, schedule, pbp=placed).equals(plain)
    near = placed.with_columns(
        pl.when(pl.col("shot_distance") == 4).then(37).otherwise(pl.col("x_legacy")).alias("x_legacy")
    )
    moved = nba_lineup_count_rows(poss, schedule, pbp=near)

    def total(frame: pl.DataFrame, zone: str) -> int:
        return int(frame[f"home_{zone}"].sum() + frame[f"away_{zone}"].sum())

    assert total(moved, "rima") > total(plain, "rima")
    assert total(moved, "rima") + total(moved, "mida") == total(plain, "rima") + total(plain, "mida")
