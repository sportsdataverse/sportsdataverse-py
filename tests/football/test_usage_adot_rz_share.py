"""Season aDOT and the red-zone team totals in the usage box, on real CFB and NFL games (offline).

CFB: NC State vs Florida State, 2025 (401754598, ``tests/cfb/fixtures/summary_401754598.json``, the
capture ``tests/cfb/test_cfb_box_air_yards.py`` reads: its play text names catch and thrown-to spots).
NFL: 401872922 (the ``tests/nfl/fixtures`` summary + core play items ``test_usage_epa_split.py`` reads).

The oracle is the play frame itself: air yards and red-zone touches summed straight from the standing
scrimmage plays, independent of the box's long-row build. The season tests split one real game into
its two halves and sum them back: the full game is the oracle for the season sums.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.football.play_participants import (
    athlete_lookup_from_summary,
    play_participants_from_items,
)
from sportsdataverse.football.usage_box import aggregate_usage_box, create_usage_box
from sportsdataverse.validation.box_reconcile import _rates, _shares

pytestmark = pytest.mark.filterwarnings("ignore::sportsdataverse.errors.DefaultOddsWarning")

HERE = Path(__file__).parent
CFB_FIX = HERE.parent / "cfb" / "fixtures"
NFL_FIX = HERE.parent / "nfl" / "fixtures"
CFB_GAME = 401754598
NFL_GAME = 401872922
_ADOT = ("air_yards", "air_yards_targets")
_RZ = ("team_rz_touches", "team_rz_targets")


def _cfb_plays(monkeypatch: pytest.MonkeyPatch) -> pl.DataFrame:
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    summary = json.loads((CFB_FIX / f"summary_{CFB_GAME}.json").read_text(encoding="utf-8"))

    class _Resp:
        def json(self) -> dict[str, Any]:
            return summary

    monkeypatch.setattr("sportsdataverse.cfb.cfb_pbp.download", lambda *a, **k: _Resp())
    proc = CFBPlayProcess(gameId=CFB_GAME)
    proc.join_participants = False
    proc.espn_cfb_pbp()
    proc.run_processing_pipeline()
    return pl.from_dicts(proc.plays_json, infer_schema_length=None)


def _nfl_plays() -> tuple[pl.DataFrame, pl.DataFrame]:
    from sportsdataverse.nfl import NFLPlayProcess

    summary = json.loads((NFL_FIX / f"summary_{NFL_GAME}.json").read_text(encoding="utf-8"))
    with gzip.open(NFL_FIX / f"plays_{NFL_GAME}.json.gz", "rt", encoding="utf-8") as fh:
        items = json.load(fh)["items"]
    parts = play_participants_from_items(items, NFL_GAME, athlete_lookup=athlete_lookup_from_summary(summary))
    proc = NFLPlayProcess(gameId=NFL_GAME, participants=parts)
    proc.espn_nfl_pbp(summary=summary)
    out = proc.run_processing_pipeline()
    return pl.from_dicts(out["plays"], infer_schema_length=None), parts


@pytest.fixture(scope="module", params=["cfb", "nfl"])
def game(request) -> dict[str, Any]:
    if request.param == "cfb":
        with pytest.MonkeyPatch.context() as mp:
            plays = _cfb_plays(mp)
        parts, league = None, "cfb"
    else:
        plays, parts = _nfl_plays()
        league = "nfl"

    def build(p: pl.DataFrame) -> dict[str, Any]:
        return create_usage_box(p, parts, league=league)

    box = build(plays)
    return {
        "league": league,
        "plays": plays,
        "build": build,
        "box": box,
        "pu": pl.from_dicts(box["player_usage"], infer_schema_length=None),
        "tu": pl.from_dicts(box["team_usage"], infer_schema_length=None),
    }


def _standing(plays: pl.DataFrame) -> pl.DataFrame:
    return plays.filter(
        (pl.col("scrimmage_play") == True)  # noqa: E712
        & (pl.col("penalty_no_play").fill_null(False) == False)  # noqa: E712
    )


def _flag(c: str) -> pl.Expr:
    return pl.col(c).cast(pl.Boolean, strict=False).fill_null(False)


def test_the_fixture_has_air_yards_on_most_targets(game):
    t = _standing(game["plays"]).filter(_flag("target"))
    inc = t.filter(~_flag("completion"))
    if game["league"] == "nfl":
        # ESPN's NFL air yards are on completions alone: the reason the box leaves NFL aDOT null
        assert inc.height > 0 and inc["air_yards"].is_null().all()
        return
    # the column is real data, not an all-null pass-through: most targets carry a spot, incompletions too
    assert t.height > 20 and t["air_yards"].is_not_null().sum() > 0.6 * t.height
    assert inc.height > 5 and inc["air_yards"].is_not_null().sum() > 0.6 * inc.height


def test_nfl_leaves_adot_null_rather_than_air_yards_per_reception(game):
    if game["league"] != "nfl":
        pytest.skip("CFB charts air yards on every spotted target")
    for section in ("player_usage", "position_group_usage"):
        rows = pl.from_dicts(game["box"][section], infer_schema_length=None)
        assert rows.height > 0, section
        for c in (*_ADOT, "adot"):
            assert rows[c].is_null().all(), (section, c)
    h1, h2 = _halves(game)
    lb = aggregate_usage_box("player_usage", [h1, h2])
    assert lb["adot"].is_null().all() and lb["air_yards_targets"].is_null().all()


def _charted(plays: pl.DataFrame) -> pl.DataFrame:
    """The NFL game's plays with the NFL's charted air yards, by GSIS play id, as nfl-data fills them."""
    charted = json.loads((NFL_FIX / "nfl_air_yards_2026_01_CLE_JAX.json").read_text(encoding="utf-8"))
    # ESPN's play id is the event id followed by the GSIS play id
    native = pl.DataFrame({"id": [int(f"{NFL_GAME}{k}") for k in charted], "_air": list(charted.values())})
    out = plays.with_columns(pl.col("id").cast(pl.Int64)).join(native, on="id", how="left", maintain_order="left")
    assert out["_air"].count() == native["_air"].count() > 40
    return out.with_columns(air_yards=pl.coalesce("_air", "air_yards")).drop("_air")


def test_nfl_adot_is_over_every_target_when_the_misses_are_charted(game):
    if game["league"] != "nfl":
        pytest.skip("NFL only")
    plays = _charted(game["plays"])
    t = _standing(plays).filter(_flag("target") & pl.col("receiver_player_id").is_not_null())
    missed = t.filter(~_flag("completion"))
    assert missed["air_yards"].count() > 5
    oracle = t.group_by(player_id=pl.col("receiver_player_id").cast(pl.Utf8)).agg(
        air=pl.col("air_yards").cast(pl.Float64).sum(), n=pl.col("air_yards").count()
    )
    box = game["build"](plays)
    pu = pl.from_dicts(box["player_usage"], infer_schema_length=None)
    joined = pu.join(oracle, on="player_id", how="inner")
    assert joined.height == oracle.height >= 10
    # eq_missing: `==` is null against a null, and all() skips nulls, so an empty column would pass
    assert joined["air_yards"].eq_missing(joined["air"]).all()
    assert joined["air_yards_targets"].eq_missing(joined["n"]).all()
    has = joined.filter(pl.col("n") > 0)
    assert has["adot"].null_count() == 0
    assert ((has["adot"] - has["air"] / has["n"]).abs() < 1e-9).all()
    assert _rates(box).n_violations == 0
    # the position groups add up their own players
    by_group = joined.group_by("pos_team", "position_group").agg(pl.col("air", "n").sum())
    groups = pl.from_dicts(box["position_group_usage"], infer_schema_length=None).join(
        by_group, on=["pos_team", "position_group"], how="inner"
    )
    assert groups.height == by_group.height >= 6
    assert groups["air_yards"].eq_missing(groups["air"]).all()
    assert groups["air_yards_targets"].eq_missing(groups["n"]).all()
    assert groups["adot"].count() == groups.filter(pl.col("n") > 0).height
    assert ((groups["adot"] - groups["air"] / groups["n"]).abs() < 1e-9).all()
    # the rest of the box does not read air yards
    air = [*_ADOT, "adot"]
    assert pu.drop(air).equals(game["pu"].drop(air))
    # one game on ESPN's completions leaves the season null, not understated
    rows = [f.with_columns(season=pl.lit(2026), game_id=pl.lit(i)) for i, f in enumerate((pu, game["pu"]))]
    assert aggregate_usage_box("player_usage", rows)["adot"].is_null().all()
    season = aggregate_usage_box("player_usage", [rows[0], rows[0].with_columns(game_id=pl.lit(9))])
    assert season["air_yards_targets"].sum() == 2 * joined["n"].sum() > 0


def test_adot_matches_the_plays(game):
    if game["league"] == "nfl":
        pytest.skip("ESPN's own NFL air yards give no aDOT")
    t = _standing(game["plays"]).filter(_flag("target") & pl.col("receiver_player_id").is_not_null())
    oracle = (
        t.filter(pl.col("air_yards").is_not_null())
        .group_by(pl.col("receiver_player_id").cast(pl.Utf8).alias("player_id"))
        .agg(air=pl.col("air_yards").cast(pl.Float64).sum(), n=pl.len())
    )
    pu = game["pu"].filter(pl.col("player_id").is_not_null())
    joined = pu.join(oracle, on="player_id", how="inner")
    assert joined.height >= 4
    assert joined["air_yards"].eq_missing(joined["air"]).all()
    assert joined["air_yards_targets"].eq_missing(joined["n"]).all()
    assert joined["adot"].null_count() == 0
    assert ((joined["adot"] - joined["air"] / joined["n"]).abs() < 1e-9).all()
    # a target with no spot counts in targets only, and a pure rusher has no aDOT
    assert (pu["air_yards_targets"] <= pu["targets"]).all()
    rushers = pu.filter(pl.col("targets") == 0)
    assert rushers.height > 0
    assert rushers["air_yards_targets"].eq_missing(0).all() and rushers["adot"].is_null().all()


def test_team_red_zone_totals_match_the_plays_and_team_usage(game):
    s = _standing(game["plays"]).filter(_flag("rz_play"))
    touch = _flag("rush") | (_flag("target") & _flag("completion"))
    oracle = s.group_by(pl.col("pos_team").cast(pl.Int64)).agg(
        rz_touch=touch.sum().cast(pl.Int64), rz_tgt=_flag("target").sum().cast(pl.Int64)
    )
    tu = game["tu"].with_columns(pl.col("pos_team").cast(pl.Int64))
    joined = tu.join(oracle, on="pos_team", how="inner")
    assert joined.height == 2
    assert (joined["rz_touches"] == joined["rz_touch"]).all()
    assert (joined["rz_targets"] == joined["rz_tgt"]).all()
    assert (joined["rz_touch"] > 0).any()
    # each player row carries his team's totals, the denominator the shares divide by
    pu = game["pu"].with_columns(pl.col("pos_team").cast(pl.Int64)).join(oracle, on="pos_team", how="inner")
    assert (pu["team_rz_touches"] == pu["rz_touch"]).all()
    assert (pu["team_rz_targets"] == pu["rz_tgt"]).all()


def test_red_zone_shares_are_the_players_count_over_the_team_and_sum_to_at_most_one(game):
    pu = game["pu"]
    for share, num, den in (
        ("rz_touch_share", "rz_touches", "team_rz_touches"),
        ("rz_target_share", "rz_targets", "team_rz_targets"),
    ):
        has = pu.filter(pl.col(den) > 0)
        assert has.height > 0, share
        assert ((has[share] - has[num] / has[den]).abs() < 1e-9).all(), share
        assert pu.filter(pl.col(den) == 0)[share].is_null().all(), share
        sums = has.group_by("pos_team").agg(pl.col(share).sum())
        assert (sums[share] <= 1.0 + 1e-9).all(), share
    # the box's own reconcile checks agree (they were blind to touch_share: team_usage had no touches)
    chk = _shares(game["box"])
    assert chk.n_checked > 0 and chk.n_violations == 0
    # a box built before the red-zone shares has rz_targets on both sides but no rz_target_share:
    # not a violation (it has no share to check), while a null share on a new box still is
    legacy = {
        **game["box"],
        "player_usage": [
            {k: v for k, v in r.items() if k not in ("rz_touch_share", "rz_target_share")}
            for r in game["box"]["player_usage"]
        ],
    }
    assert _shares(legacy).n_violations == 0
    nulled = [dict(r) for r in game["box"]["player_usage"]]
    next(r for r in nulled if r["rz_targets"])["rz_target_share"] = None
    assert _shares({**game["box"], "player_usage": nulled}).n_violations == 1


def test_box_reconcile_checks_the_new_rates_and_catches_a_wrong_one(game):
    rows = game["box"]["player_usage"]
    clean = _rates({"player_usage": rows})
    assert clean.n_checked > 0 and clean.n_violations == 0
    checks = (("adot", "air_yards_targets"), ("rz_touch_share", "team_rz_touches"))
    for rate, den in checks[game["league"] == "nfl" :]:
        bad = [dict(r) for r in rows]
        i = next(k for k, r in enumerate(bad) if r[den])
        bad[i][rate] = bad[i][rate] + 1.0
        assert _rates({"player_usage": bad}).n_violations == 1, rate


def _halves(game: dict[str, Any]) -> list[pl.DataFrame]:
    """The game's two halves, each built as its own 'game' and stamped like a released row."""
    plays = game["plays"]
    period = pl.col("period").cast(pl.Int64, strict=False) if "period" in plays.columns else pl.col("qtr")
    out = []
    for gid, half in ((1, plays.filter(period <= 2)), (2, plays.filter(period > 2))):
        rows = pl.from_dicts(game["build"](half)["player_usage"], infer_schema_length=None)
        out.append(rows.with_columns(season=pl.lit(2025), game_id=pl.lit(gid)))
    return out


def test_season_adot_is_summed_air_yards_over_summed_targets_not_a_mean_of_games(game):
    h1, h2 = _halves(game)
    lb = aggregate_usage_box("player_usage", [h1, h2]).filter(pl.col("player_id").is_not_null())
    # the late columns leave the season sum on the loader's documented dtypes
    want = {"air_yards": pl.Float64, "air_yards_targets": pl.Int64, "adot": pl.Float64}
    want |= {c: pl.Int64 for c in _RZ} | {"rz_touch_share": pl.Float64, "rz_target_share": pl.Float64}
    assert {c: lb.schema[c] for c in want} == want
    if game["league"] == "nfl":
        return
    full = (
        game["pu"]
        .filter(pl.col("player_id").is_not_null())
        .select("player_id", f_air=pl.col("air_yards"), f_n=pl.col("air_yards_targets"), f_adot=pl.col("adot"))
    )
    joined = lb.join(full, on="player_id", how="inner")
    assert joined.height >= 4
    # the halves sum back to the whole game: the full game is the oracle for a season row
    assert joined["air_yards"].eq_missing(joined["f_air"]).all()
    assert joined["air_yards_targets"].eq_missing(joined["f_n"]).all()
    has = joined.filter(pl.col("f_n") > 0)
    assert ((has["adot"] - has["f_adot"]).abs() < 1e-9).all()
    # and that is not the mean of the two halves' aDOTs for at least one player targeted in both
    both = (
        h1.select("player_id", a1=pl.col("adot"), n1=pl.col("air_yards_targets"))
        .join(h2.select("player_id", a2=pl.col("adot"), n2=pl.col("air_yards_targets")), on="player_id")
        .filter((pl.col("n1") > 0) & (pl.col("n2") > 0) & (pl.col("n1") != pl.col("n2")))
        .join(lb.select("player_id", "adot"), on="player_id")
    )
    assert both.height > 0
    assert (((both["a1"] + both["a2"]) / 2 - both["adot"]).abs() > 1e-6).any()


def test_season_red_zone_shares_sum_the_team_totals_of_the_games_played(game):
    h1, h2 = _halves(game)
    lb = aggregate_usage_box("player_usage", [h1, h2]).filter(pl.col("player_id").is_not_null())
    in_both = set(h1["player_id"].drop_nulls()) & set(h2["player_id"].drop_nulls())
    full = game["pu"].filter(pl.col("player_id").is_in(sorted(in_both)))
    joined = lb.join(
        full.select("player_id", *(pl.col(c).alias(f"f_{c}") for c in (*_RZ, "rz_touch_share", "rz_target_share"))),
        on="player_id",
        how="inner",
    )
    assert joined.height >= 2
    # a player in both halves played the whole 'season': his totals and shares are the full game's
    for c in (*_RZ, "rz_touch_share", "rz_target_share"):
        assert (joined[c].is_null() == joined[f"f_{c}"].is_null()).all(), c
        both = joined.filter(pl.col(c).is_not_null())
        assert ((both[c] - both[f"f_{c}"]).abs() < 1e-9).all(), c
    for share, num, den in (
        ("rz_touch_share", "rz_touches", "team_rz_touches"),
        ("rz_target_share", "rz_targets", "team_rz_targets"),
    ):
        has = lb.filter(pl.col(den) > 0)
        assert ((has[share] - has[num] / has[den]).abs() < 1e-9).all(), share


def test_a_game_built_before_the_columns_nulls_only_its_own_players_group(game):
    h1, h2 = _halves(game)
    legacy = h2.drop(*_ADOT, "adot", *_RZ, "rz_touch_share", "rz_target_share")
    lb = aggregate_usage_box("player_usage", [h1, legacy]).filter(pl.col("player_id").is_not_null())
    only_new = set(h1["player_id"].drop_nulls()) - set(legacy["player_id"].drop_nulls())
    in_legacy = set(legacy["player_id"].drop_nulls())
    assert only_new and in_legacy
    old = lb.filter(pl.col("player_id").is_in(sorted(in_legacy)))
    for c in (*_ADOT, "adot", *_RZ, "rz_touch_share", "rz_target_share"):
        assert old[c].is_null().all(), c
    # rz_touches (always released) still sums over both games; only the late group goes null
    assert old["rz_touches"].is_not_null().all()
    new = lb.filter(pl.col("player_id").is_in(sorted(only_new)))
    assert new["team_rz_touches"].is_not_null().all()
    assert game["league"] == "nfl" or new["air_yards_targets"].is_not_null().all()


def test_a_season_of_legacy_rows_alone_has_no_late_columns(game):
    h1, _ = _halves(game)
    late = (*_ADOT, "adot", *_RZ, "rz_touch_share", "rz_target_share")
    lb = aggregate_usage_box("player_usage", [h1.drop(*late)])
    assert not set(late) & set(lb.columns)
    assert "touch_share" in lb.columns


def test_team_usage_season_sums_touches_and_nulls_a_legacy_mix(game):
    tu = pl.from_dicts(game["box"]["team_usage"], infer_schema_length=None).with_columns(season=pl.lit(2025))
    two = aggregate_usage_box("team_usage", [tu.with_columns(game_id=pl.lit(1)), tu.with_columns(game_id=pl.lit(2))])
    one = tu.sort("pos_team")
    two = two.sort("pos_team")
    for c in ("touches", "rz_touches", "so_touches"):
        assert (two[c] == 2 * one[c]).all(), c
    mixed = aggregate_usage_box(
        "team_usage", [tu.with_columns(game_id=pl.lit(1)), tu.drop("touches", "rz_touches", "so_touches")]
    )
    for c in ("touches", "rz_touches", "so_touches"):
        assert mixed[c].is_null().all(), c
    assert mixed["rz_targets"].is_not_null().all()


def test_a_game_with_no_red_zone_play_counts_zero_and_keeps_the_season(game):
    """A team with no red-zone play in a game has rz_touches 0 there, so its season total survives."""
    plays = game["plays"]
    team = game["tu"].sort("rz_touches", descending=True)["pos_team"][0]
    same = pl.col("pos_team").cast(pl.Utf8) == str(team)
    stripped = plays.filter(~(same & _flag("rz_play")) & ~(same & _flag("scoring_opp")))
    tu2 = pl.from_dicts(game["build"](stripped)["team_usage"], infer_schema_length=None)
    row = tu2.filter(pl.col("pos_team").cast(pl.Utf8) == str(team))
    assert row["rz_touches"].item() == 0 and row["so_touches"].item() == 0
    tu = game["tu"]
    season = aggregate_usage_box(
        "team_usage",
        [
            tu.with_columns(season=pl.lit(2025), game_id=pl.lit(1)),
            tu2.with_columns(season=pl.lit(2025), game_id=pl.lit(2)),
        ],
    ).filter(pl.col("pos_team").cast(pl.Utf8) == str(team))
    full = tu.filter(pl.col("pos_team").cast(pl.Utf8) == str(team))
    assert season["rz_touches"].item() == full["rz_touches"].item() > 0
    assert season["so_touches"].item() == full["so_touches"].item() + row["so_touches"].item()


def test_an_unattributed_red_zone_rush_counts_for_the_team_not_a_player(game):
    """The team denominators count every standing red-zone play, a rush with no rusher id included."""
    plays = game["plays"]
    rush_id = "rusher_player_id" if "rusher_player_id" in plays.columns else None
    assert rush_id, plays.columns
    rz_rush = _flag("rz_play") & _flag("rush") & pl.col(rush_id).is_not_null()
    s = _standing(plays)
    target = s.filter(rz_rush).row(0, named=True)
    key = "id" if "id" in plays.columns else "play_id"
    # the box attributes a rusher by id, else by name: blank both
    who = [c for c in (rush_id, "rusher_player_name") if c in plays.columns]
    blanked = plays.with_columns(
        pl.when(pl.col(key) == target[key]).then(None).otherwise(pl.col(c)).alias(c) for c in who
    )
    pu = pl.from_dicts(game["build"](blanked)["player_usage"], infer_schema_length=None)
    team = str(target["pos_team"])

    def side(df: pl.DataFrame) -> pl.DataFrame:
        return df.filter(pl.col("pos_team").cast(pl.Utf8) == team)

    before, after = side(game["pu"]), side(pu)
    assert after["team_rz_touches"].unique().to_list() == before["team_rz_touches"].unique().to_list()
    assert after["rz_touches"].sum() == before["rz_touches"].sum() - 1
