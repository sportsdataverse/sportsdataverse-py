"""BB-D4: college lineup seasons, on committed real captures.

Fixtures (``tests/fixtures/bb_lineup_seasons``, README there; none synthetic): the BB-D6 contests of
2024-25 (12 men's D1 games plus one against a non-D1 visitor, 12 women's) from the
``ncaa_{mbb,wbb}_pbp`` and ``ncaa_{mbb,wbb}_possessions`` releases, plus the same contests'
``ncaa_{mbb,wbb}_team_box``, the count oracle: summed per team and game, the lineup counts equal
it exactly (every count, every D1 team-game; the same holds for all 11,957 D1 men's team-games of
2024-25). The ``bb-lineup-seasons`` rows of ``tests/mutants/registry.yaml`` go red here.
"""

from __future__ import annotations

from functools import cache
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse._common.lineup_seasons import lineup_seasons
from sportsdataverse._common.shot_rim import is_rim
from sportsdataverse.mbb import mbb_loaders
from sportsdataverse.mbb.mbb_game_impact import ncaa_impact_rows
from sportsdataverse.mbb.mbb_lineup_seasons import mbb_lineup_seasons, ncaa_lineup_count_rows
from sportsdataverse.mbb.mbb_ncaa_pbp_canonical import ncaa_pbp_shot_locations
from sportsdataverse.wbb import wbb_loaders
from sportsdataverse.wbb.wbb_lineup_seasons import wbb_lineup_seasons

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "bb_lineup_seasons"
LEAGUES = {"mbb": "mens", "wbb": "womens"}
#: count -> its ncaa_*_team_box column.
BOX = {
    "fga": "fga", "fgm": "fgm", "fg3a": "tpa", "fg3m": "tpm", "fta": "fta",
    "oreb": "orb", "dreb": "drb", "tov": "to",
}  # fmt: skip
_SLOTS = [f"{s}_{i}" for s in ("home", "away") for i in range(1, 6)]
#: The rank direction of every rate: True when the lowest value ranks 1 (written out, not imported).
LOW_FIRST = {
    "off_rtg": False, "def_rtg": True, "net_rtg": False, "efg_pct": False, "tov_pct": True,
    "orb_pct": False, "ft_rate": False, "opp_efg_pct": True, "opp_tov_pct": False,
    "opp_orb_pct": True, "opp_ft_rate": True, "rim_rate": False, "mid_rate": False,
    "fg3_rate": False, "rim_pct": False, "mid_pct": False, "fg3_pct": False,
    "opp_rim_rate": False, "opp_mid_rate": False, "opp_fg3_rate": False, "opp_rim_pct": True,
    "opp_mid_pct": True, "opp_fg3_pct": True,
}  # fmt: skip


def _read(lg: str, name: str) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"ncaa_{lg}_{name}_2025.parquet")


def hooks(lg: str) -> pl.DataFrame:
    """Each team-game's two-point hooks: the team box's rim counts them, the shared rim only in the paint, and the
    fixture has no ``is_paint`` (nor a shot chart), so none."""
    pbp = _read(lg, "pbp")
    team = pl.when(pl.col("event_team") == pl.col("home")).then("home_espn_team_id").otherwise("away_espn_team_id")
    return (
        pbp.filter((pl.col("event_type") == "Hook") & (pl.col("shot_value") == 2))
        .group_by(pl.col("contest_id").cast(pl.Utf8).alias("game_id"), team.cast(pl.Int64).alias("team_id"))
        .agg(
            pl.len().cast(pl.Int64).alias("hooka"),
            (pl.col("event_result") == "made").sum().cast(pl.Int64).alias("hookm"),
        )
    )


@cache
def _built(lg: str, level: str | None = None) -> pl.DataFrame:
    pbp = _read(lg, "pbp")
    rows = ncaa_impact_rows(pbp, _read(lg, "possessions"), league=LEAGUES[lg])
    counts = ncaa_lineup_count_rows(pbp, league=LEAGUES[lg])
    return lineup_seasons(rows, counts, player_dtype=pl.Utf8(), min_poss=20, zones=True, level=level)


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_counts_equal_the_team_box(lg: str) -> None:
    counts = ncaa_lineup_count_rows(_read(lg, "pbp"), league=LEAGUES[lg])
    per_side = [
        counts.group_by("game_id", pl.col(f"{s}_team_id").alias("team_id")).agg(
            pl.col(f"{s}_{c}").sum().alias(c) for c in (*BOX, "rima", "rimm", "mida")
        )
        for s in ("home", "away")
    ]
    ours = pl.concat(per_side).filter(pl.col("team_id").is_not_null())
    box = _read(lg, "team_box").select(
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("team_espn_team_id").cast(pl.Int64).alias("team_id"),
        *[pl.col(b).cast(pl.Int64).alias(f"box_{c}") for c, b in BOX.items()],
    )
    assert ours.schema["team_id"] == box.schema["team_id"] and ours.schema["game_id"] == box.schema["game_id"]
    both = ours.join(box, on=["game_id", "team_id"], how="inner", validate="1:1")
    assert both.height == ours.height == {"mbb": 25, "wbb": 24}[lg]  # every D1 team-game (25 men's: one non-D1 side)
    for c in BOX:
        assert (both[c] == both[f"box_{c}"]).all(), f"{lg} {c}"
    # the zones: the team box's rim (bigballR's dunk, layup, hook or tip-in) less the hooks, which the shared rim
    # takes only in the paint; every two is rim or mid either way
    zones = (
        ours.join(
            _read(lg, "team_box").select(
                pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
                pl.col("team_espn_team_id").cast(pl.Int64).alias("team_id"),
                pl.col("rima", "rimm", "fga", "tpa").cast(pl.Int64).name.prefix("box_"),
            ),
            on=["game_id", "team_id"],
        )
        .join(hooks(lg), on=["game_id", "team_id"], how="left")
        .with_columns(pl.col("hooka", "hookm").fill_null(0))
    )
    assert zones["hooka"].sum() > 0
    assert (zones["rima"] == zones["box_rima"] - zones["hooka"]).all()
    assert (zones["rimm"] == zones["box_rimm"] - zones["hookm"]).all()
    assert (zones["rima"] + zones["mida"] == zones["box_fga"] - zones["box_tpa"]).all()


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_free_throws_count_on_the_foul_lineup(lg: str) -> None:
    """A free throw counts on the lineup at the game's latest foul, unless that foul is from an
    earlier period and clock has run in the free throw's (then its own foul went unlogged)."""
    pbp = _read(lg, "pbp")
    slots = [f"{c}_player_id" for c in _SLOTS]
    # each period's opening clock, in game seconds: halves, or the women's quarters (2025 fixture)
    n_reg, reg_len = (2, 1200.0) if lg == "mbb" else (4, 600.0)
    start = lambda p: (p - 1) * reg_len if p <= n_reg else 2400.0 + 300.0 * (p - n_reg - 1)  # noqa: E731
    cols = ("contest_id", "period", "game_seconds", "event_type", "foul_class", *slots)
    rows = list(pbp.select(cols).iter_rows(named=True))
    # a foul at the free throw's own clock reading logged after it, by (contest, period, seconds)
    later: dict[tuple, list[int]] = {}
    for i, row in enumerate(rows):
        if row["foul_class"] is not None:
            later.setdefault((row["contest_id"], row["period"], row["game_seconds"]), []).append(i)
    want, moved, kept, ahead, foul = [], 0, 0, 0, {}
    for i, row in enumerate(rows):
        lineup = tuple(row[c] for c in slots)
        if row["foul_class"] is not None:
            foul[row["contest_id"]] = (row["period"], row["game_seconds"], lineup)
        elif row["event_type"] == "Free Throw":
            f_period, f_secs, at_foul = foul.get(row["contest_id"], (row["period"], row["game_seconds"], lineup))
            ran = float(row["game_seconds"]) > start(row["period"])
            nxt = [k for k in later.get((row["contest_id"], row["period"], row["game_seconds"]), []) if k > i]
            if ran and nxt and (f_period, f_secs) != (row["period"], row["game_seconds"]):
                ahead += 1
                at_foul = tuple(rows[nxt[0]][c] for c in slots)
            elif f_period != row["period"] and ran:
                kept += at_foul != lineup
                at_foul = lineup
            moved += at_foul != lineup
            want.append(at_foul)
    counts = ncaa_lineup_count_rows(pbp, league=LEAGUES[lg]).filter((pl.col("home_fta") + pl.col("away_fta")) > 0)
    got = list(counts.select(_SLOTS).iter_rows())
    assert got == want
    # observed: free throws on their foul's (changed) lineup; ones keeping their own because the
    # latest foul is from an earlier period with clock run; and ones whose own foul is printed after
    # them at the same second (a missed free throw listed first), which take that foul
    assert (moved, kept, ahead) == {"mbb": (15, 0, 46), "wbb": (9, 0, 26)}[lg]


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_units_add_up_and_zones_split_the_attempts(lg: str) -> None:
    out = _built(lg)
    assert out["team_id"].null_count() == 0 and out["n_players"].unique().sort().to_list() == [2, 3, 4, 5]
    cols = ["minutes", "poss", "opp_poss", "pts", "opp_pts", "rim_pct_n", "mid_pct_n", "fg3_pct_n", "opp_rim_pct_n"]
    per = out.group_by("team_id", "n_players").agg(pl.col(cols).sum())
    fives = per.filter(pl.col("n_players") == 5).drop("n_players")
    for k, times in ((2, 10), (3, 10), (4, 5)):  # subsets of five
        both = fives.join(per.filter(pl.col("n_players") == k).drop("n_players"), on="team_id", suffix="_k")
        assert both.height == fives.height > 0
        for c in cols:
            assert ((both[f"{c}_k"] / both[c] - times).abs() < 1e-5).all(), (
                f"{lg} {k}-man {c}"
            )  # minutes are rounded to 1e-6
    shot = out.filter(pl.col("efg_pct_n") > 0)
    split = shot["rim_rate"] + shot["mid_rate"] + shot["fg3_rate"]
    assert ((split - 1).abs() < 1e-12).all()
    assert (shot["rim_pct_n"] + shot["mid_pct_n"] + shot["fg3_pct_n"] == shot["efg_pct_n"]).all()


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_ranks_follow_the_gate_and_direction(lg: str) -> None:
    out = _built(lg)
    for k in (2, 3, 4):
        units = out.filter(pl.col("n_players") == k)
        ranked = units.filter(pl.col("net_rtg_rank").is_not_null())
        assert ranked.height >= 10 and ranked.filter(pl.col("poss") + pl.col("opp_poss") < 20).height == 0
        for m, low in LOW_FIRST.items():
            rated = units.filter(pl.col(f"{m}_rank").is_not_null())
            best = rated.filter(pl.col(f"{m}_rank") == pl.col(f"{m}_rank").min())[m]
            assert (best == (rated[m].min() if low else rated[m].max())).all(), f"{lg} {k}-man {m}"


@pytest.mark.parametrize("lg", list(LEAGUES))
def test_five_man_rows_hold_the_team_box(lg: str) -> None:
    """A team whose game always listed five players: its five-man rows sum to its team box."""
    pbp = _read(lg, "pbp")
    full = {
        s: pl.concat_list([f"{s}_{i}_player_id" for i in range(1, 6)]).list.drop_nulls().list.n_unique() == 5
        for s in ("home", "away")
    }
    sides = [
        pbp.group_by(pl.col("contest_id").cast(pl.Utf8).alias("game_id")).agg(
            pl.col(f"{s}_espn_team_id").first().cast(pl.Int64).alias("team_id"), full[s].all().alias("whole")
        )
        for s in ("home", "away")
    ]
    games = pl.concat(sides).filter(pl.col("team_id").is_not_null())
    box = (
        _read(lg, "team_box")
        .select(
            pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
            pl.col("team_espn_team_id").cast(pl.Int64).alias("team_id"),
            pl.col("fga").cast(pl.Int64),
            pl.col("rima").cast(pl.Int64),
        )
        .join(hooks(lg), on=["game_id", "team_id"], how="left")
        .select("game_id", "team_id", "fga", pl.col("rima") - pl.col("hooka").fill_null(0))
    )
    # a team counts when every one of its fixture games kept five players on its side
    teams = (
        games.join(box, on=["game_id", "team_id"])
        .group_by("team_id")
        .agg(pl.col("whole").all(), pl.col("fga", "rima").sum())
    )
    ours = _built(lg).filter(pl.col("n_players") == 5).group_by("team_id").agg(pl.col("efg_pct_n", "rim_pct_n").sum())
    both = teams.filter("whole").join(ours, on="team_id", validate="1:1")
    assert both.height == {"mbb": 20, "wbb": 21}[lg]  # observed: D1 teams whose lineup never dropped a player
    assert (both["efg_pct_n"] == both["fga"]).all() and (both["rim_pct_n"] == both["rima"]).all()
    # and a team that lost a player somewhere holds at most its box
    short = teams.filter(~pl.col("whole")).join(ours, on="team_id", validate="1:1")
    assert short.height > 0 and (short["efg_pct_n"] <= short["fga"]).all()


def test_public_builders(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[object] = []
    for module, lg in ((mbb_loaders, "mbb"), (wbb_loaders, "wbb")):
        monkeypatch.setattr(module, f"load_ncaa_{lg}_pbp", lambda seasons, lg=lg: _read(lg, "pbp"))
        monkeypatch.setattr(module, f"load_ncaa_{lg}_possessions", lambda seasons, lg=lg: _read(lg, "possessions"))
        # the fixture has no shot chart: an empty one leaves the shot types to decide
        monkeypatch.setattr(module, f"load_ncaa_{lg}_shots", lambda seasons: asked.append(seasons) or pl.DataFrame())
    assert mbb_lineup_seasons(2025, min_poss=20).equals(_built("mbb", level="mbb"))
    assert wbb_lineup_seasons(2025, min_poss=20).equals(_built("wbb", level="wbb"))
    assert not _built("mbb", level="mbb").equals(_built("mbb"))  # the adapter's level gate changes ranks
    assert not _built("wbb", level="wbb").equals(_built("wbb"))
    default = mbb_lineup_seasons(2025)  # the 200-possession gate leaves 13 games' units below the cohort floor
    assert (
        default.filter(pl.col("n_players") == 5)["net_rtg_rank"].null_count()
        == default.filter(pl.col("n_players") == 5).height
    )
    assert asked[:2] == [[2025], [2025]]  # the chart is read for the season, from 2019
    asked.clear()
    assert mbb_lineup_seasons(2018, min_poss=20).height > 0 and asked == []  # none before 2019
    # a season from a polars or numpy column, or a string, is read as the loaders read it
    assert mbb_lineup_seasons(np.int64(2025), min_poss=20).height > 0 and asked == [[2025]]
    assert mbb_lineup_seasons("2025", min_poss=20).height > 0 and asked == [[2025], [2025]]
    # a generator is read once, so the possessions and the chart see the season too (the pbp loader reads it, as
    # the real one does)
    monkeypatch.setattr(mbb_loaders, "load_ncaa_mbb_pbp", lambda seasons: (list(seasons), _read("mbb", "pbp"))[1])
    monkeypatch.setattr(
        mbb_loaders, "load_ncaa_mbb_possessions", lambda seasons: _read("mbb", "possessions") if list(seasons) else None
    )
    assert mbb_lineup_seasons((s for s in [2025]), min_poss=20).equals(_built("mbb", level="mbb"))
    assert asked[-1] == [2025]
    assert mbb_lineup_seasons([2025, 2025], min_poss=20).equals(_built("mbb", level="mbb"))
    assert asked[-1] == [2025]
    with pytest.raises(ValueError, match="league"):
        mbb_lineup_seasons(2025, league="other")
    assert ncaa_lineup_count_rows(pl.DataFrame()).height == 0


def test_a_charted_two_is_at_the_rim_by_its_distance() -> None:
    # 2026 whole contests with their shot chart: a paired two is at the rim under 4 ft whatever its type, an unpaired
    # one by its type, so the chart moves the rim count by exactly the paired twos whose distance and type disagree
    fix = Path(__file__).resolve().parents[1] / "fixtures" / "bb_ncaa_pbp_canonical"
    pbp, shots = (
        pl.read_parquet(fix / "ncaa_mbb_pbp_2026.parquet"),
        pl.read_parquet(fix / "ncaa_mbb_shots_2026.parquet"),
    )
    plain, charted = ncaa_lineup_count_rows(pbp), ncaa_lineup_count_rows(pbp, shots=shots)

    def total(frame: pl.DataFrame, zone: str) -> int:
        return int(frame[f"home_{zone}"].sum() + frame[f"away_{zone}"].sum())

    located = ncaa_pbp_shot_locations(pbp, shots).filter(
        (pl.col("shot_value") == 2)
        & pl.col("shot_distance").is_not_null()
        & ((pl.col("event_team") == pl.col("home")) | (pl.col("event_team") == pl.col("away")))
    )
    by_type = is_rim(pl.lit(None, dtype=pl.Float64), pl.col("event_type"), pl.col("is_paint"))
    moved = located.select(((pl.col("shot_distance") < 4).cast(pl.Int64) - by_type.cast(pl.Int64)).sum()).item()
    assert located.height > 0 and moved != 0
    assert total(charted, "rima") == total(plain, "rima") + moved
    assert total(charted, "rima") + total(charted, "mida") == total(plain, "rima") + total(plain, "mida")
    # a shot_distance already on the pbp is read as is, unless a chart is given: then the pairing replaces it
    assert ncaa_lineup_count_rows(ncaa_pbp_shot_locations(pbp, shots)).equals(charted)
    stale = pbp.with_columns(pl.lit(99.0).alias("shot_distance"))
    assert ncaa_lineup_count_rows(stale, shots=shots).equals(charted)
    assert total(ncaa_lineup_count_rows(stale), "rima") == 0


def test_a_hook_is_in_the_paint_by_is_paint_or_points_in_paint() -> None:
    # an unpaired two-point hook: at the rim in the paint, whichever tag the release carries (2027 has only
    # points_in_paint)
    pbp = _read("mbb", "pbp").filter((pl.col("event_type") == "Hook") & (pl.col("shot_value") == 2))
    assert pbp.height > 0

    def rims(frame: pl.DataFrame) -> int:
        rows = ncaa_lineup_count_rows(frame)
        return int(rows["home_rima"].sum() + rows["away_rima"].sum())

    full = _read("mbb", "pbp")
    hooked = (pl.col("event_type") == "Hook") & (pl.col("shot_value") == 2)
    assert rims(full.with_columns(hooked.alias("is_paint"))) == rims(full) + hooks("mbb")["hooka"].sum()
    assert rims(full.with_columns(hooked.cast(pl.Int64).alias("points_in_paint"))) == rims(
        full.with_columns(hooked.alias("is_paint"))
    )
