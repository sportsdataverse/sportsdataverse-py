"""Phase-1 oracle gates: native NFL ratings vs ESPN FPI + raw team EPA (2023).

Offline -- consumes the committed fixtures under
``tests/fixtures/nfl_prediction/`` (provenance in that directory's README).

Gate rule (binding): floors are set from the observed value at gate time and
are NEVER lowered to make a red gate pass -- debug the model instead.
Observed at fit time (ridge_lambda=25, competitive wp window 0.05-0.95):
``spearman(adj_net, fpi) = 0.8904`` and
``spearman(adj_off_epa, off_epa_per_play) = 0.9652``. The ``fei_ratings`` (EPA per drive)
gates read ``pbp_2023_drives.parquet``, the same season with drive ids.
"""

import dataclasses
import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_prediction_constants import (
    RatingsConfig,
    hfa_prior_weight,
    season_hfa_prior,
    spearman_corr,
)
from sportsdataverse.nfl.nfl_ratings import (
    _efficiency_fit,
    _fei_fit,
    efficiency_ratings,
    fei_ratings,
    special_teams_ratings,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_prediction"


@pytest.fixture(scope="module")
def oracle_corpus():
    return {
        "pbp": pl.read_parquet(FIXTURES / "pbp_2023_sample.parquet"),
        "fpi": pl.read_parquet(FIXTURES / "fpi_2023.parquet"),
        "team_stats": pl.read_parquet(FIXTURES / "team_stats_2023.parquet"),
    }


def ratings_from_fixture(pbp: pl.DataFrame) -> pl.DataFrame:
    """Full-season efficiency + special-teams ratings, joined on team_id."""
    eff = efficiency_ratings(pbp)
    st = special_teams_ratings(pbp)
    assert eff.schema["team_id"] == st.schema["team_id"] == pl.Utf8
    return eff.join(st, on="team_id", how="left").with_columns(pl.col("adj_st_epa").fill_null(0.0))


def test_adj_net_tracks_fpi(oracle_corpus):
    """Regression pin: spearman(adj_net, fpi) >= 0.85 (observed 0.8904 on 2023).

    A comparison, not an oracle: the FPI fixture was captured 2026-07-08 with no
    publish time on the values, and FPI blends preseason priors + QB adjustments,
    so it pins the rating against drift but cannot show it is right. It stays an
    assert because it is the only full-league external check on adj_net; the raw-EPA
    gates below are the accuracy checks.
    """
    mine = ratings_from_fixture(oracle_corpus["pbp"])
    fpi = oracle_corpus["fpi"]
    j = mine.join(fpi, on="team_id", how="inner")
    assert j.schema["team_id"] == fpi.schema["team_id"] == pl.Utf8
    assert j.height == 32  # every team matched (abbr normalization holds)
    assert spearman_corr(j["adj_net"].to_numpy(), j["fpi"].to_numpy()) >= 0.85


@pytest.mark.parametrize("season,pbp", [(2022, "pbp_2022_ridge"), (2023, "pbp_2023_sample")])
def test_ratings_track_espn_efficiencies(season, pbp):
    """Pin the parts of the rating to ESPN's own opponent-adjusted efficiencies, two seasons.

    Observed 2026-12-22 (2022 / 2023, 32 teams, Pearson): offense 0.9781 / 0.9725, defense
    -0.9109 / -0.8666 (ours counts EPA allowed, ESPN's rises with a better defense), net
    0.9262 / 0.9463. Raw EPA per play sits as close to ESPN's numbers as the adjusted rating
    does, so this pins the parts and their signs and does not prove the adjustment. Rows from the
    published ``espn_nfl_team_power_index`` release.
    """
    index = pl.read_parquet(FIXTURES.parent / "power_index" / "nfl_team_power_index.parquet").filter(
        pl.col("season") == season
    )
    index = index.with_columns(team=pl.col("team_abbreviation").replace({"WSH": "WAS", "LAR": "LA"}))
    mine = efficiency_ratings(pl.read_parquet(FIXTURES / f"{pbp}.parquet"))
    assert mine.schema["team_id"] == index.schema["team"] == pl.Utf8
    j = mine.join(index, left_on="team_id", right_on="team", how="inner")
    assert j.height == 32
    off, dfn, net = j.select(
        pl.corr("adj_off_epa", "offefficiency"),
        pl.corr("adj_def_epa", "defefficiency").alias("dfn"),
        pl.corr("adj_net", "totefficiency").alias("net"),
    ).row(0)
    assert off >= 0.97, off
    assert dfn <= -0.86, dfn
    assert net >= 0.92, net


def test_adj_off_tracks_raw_team_epa(oracle_corpus):
    """Gate: spearman(adj_off_epa, raw off_epa_per_play) >= 0.90 (observed 0.9652).

    The opponent adjustment should reorder teams only moderately relative to
    raw (unadjusted) offensive EPA per play -- the internal sanity oracle.
    """
    mine = ratings_from_fixture(oracle_corpus["pbp"])
    raw = oracle_corpus["team_stats"]
    assert mine.schema["team_id"] == raw.schema["team_id"] == pl.Utf8
    j = mine.join(raw, on="team_id", how="inner")
    assert j.height == 32
    assert spearman_corr(j["adj_off_epa"].to_numpy(), j["off_epa_per_play"].to_numpy()) >= 0.90


def test_adj_net_level_tracks_raw_team_epa(oracle_corpus):
    """Level gate beside the rank gates (C-L21): both gates above are Spearman, so
    ``adj_net * 10 + 5`` passed them. The opponent adjustment only nudges a team's EPA
    per play, so ``adj_net`` must sit on the raw ``off - def`` EPA-per-play scale.

    Observed 2026-10-11 on this corpus: MAE 0.03138, max |diff| 0.08772, mean bias
    +0.00405 (32 teams). Floors are those values rounded to the safe side; never lowered.
    """
    mine = ratings_from_fixture(oracle_corpus["pbp"])
    raw = oracle_corpus["team_stats"]
    j = mine.join(raw, on="team_id", how="inner")
    assert j.height == 32
    diff = (j["adj_net"] - (j["off_epa_per_play"] - j["def_epa_per_play"])).to_numpy()
    assert abs(diff).mean() <= 0.0314, abs(diff).mean()
    assert abs(diff).max() <= 0.0878, abs(diff).max()
    assert abs(diff.mean()) <= 0.0041, diff.mean()
    print("NFL_RATINGS_LEVEL_OK", round(abs(diff).mean(), 5))


@pytest.fixture(scope="module")
def drive_corpus():
    """The 2023 pbp with drive ids, plus raw (unadjusted) EPA per drive by team.

    The raw oracle groups exactly as ``fei_ratings`` does -- ``(game_id, fixed_drive,
    posteam)``, kneel-downs, kickoffs and punts out, fragments with no scrimmage snap
    dropped -- so the gates below measure the opponent adjustment. It is a raw baseline
    from the same fixture, not an external oracle.
    """
    pbp = pl.read_parquet(FIXTURES / "pbp_2023_drives.parquet")
    assert pbp.height == 49_095  # the README's row count: a swapped fixture fails here
    drives = (
        pbp.filter(
            (pl.col("qb_kneel").fill_null(0) != 1)
            & pl.col("play_type").is_in(["kickoff", "punt"]).fill_null(False).not_()
        )
        .group_by("game_id", "fixed_drive", "posteam")
        .agg(
            pl.col("defteam").first(),
            pl.col("epa").sum(),
            snap=pl.col("play_type").is_in(["pass", "run", "field_goal", "qb_spike"]).any(),
        )
        .filter("snap")
    )
    off = drives.group_by(pl.col("posteam").alias("team_id")).agg(raw_off=pl.col("epa").mean())
    dfn = drives.group_by(pl.col("defteam").alias("team_id")).agg(raw_def=pl.col("epa").mean())
    assert off.schema["team_id"] == dfn.schema["team_id"] == pl.Utf8
    raw = off.join(dfn, on="team_id").with_columns(raw_net=pl.col("raw_off") - pl.col("raw_def"))
    return {"fei": fei_ratings(pbp), "raw": raw}


def test_fei_ranks_track_raw_drive_epa(drive_corpus, oracle_corpus):
    """Gates: Spearman of ``fei_*`` vs raw EPA per drive.

    Observed 2026-12-10 (fei_ridge_lambda=25): off 0.9912, def 0.9413, net 0.9732. Floors
    rounded down; never lowered. Re-derived the same day before first publish, when kicks
    and snapless fragments left both the model and the baseline (net 0.9820 -> 0.9732,
    floor 0.98 -> 0.97); fei_* had never been published. ESPN FPI is printed as a comparison only (no verifiable
    publish time, so it cannot gate): observed 0.9212.
    """
    assert drive_corpus["fei"].schema["team_id"] == drive_corpus["raw"].schema["team_id"] == pl.Utf8
    j = drive_corpus["fei"].join(drive_corpus["raw"], on="team_id", how="inner")
    assert j.height == 32
    assert spearman_corr(j["fei_off"].to_numpy(), j["raw_off"].to_numpy()) >= 0.99
    assert spearman_corr(j["fei_def"].to_numpy(), j["raw_def"].to_numpy()) >= 0.94
    assert spearman_corr(j["fei_net"].to_numpy(), j["raw_net"].to_numpy()) >= 0.97
    fpi = oracle_corpus["fpi"]
    assert drive_corpus["fei"].schema["team_id"] == fpi.schema["team_id"] == pl.Utf8
    jf = drive_corpus["fei"].join(fpi, on="team_id", how="inner")
    assert jf.height == 32
    print("NFL_FEI_VS_FPI_COMPARISON", round(spearman_corr(jf["fei_net"].to_numpy(), jf["fpi"].to_numpy()), 4))


def test_fei_levels_sit_on_the_raw_drive_scale(drive_corpus):
    """Level gate (the rank gates pass ``fei * 10 + 5``): the adjustment only nudges a team's
    EPA per drive, and the levels are absolute (intercept added back), not relative to a
    reference team.

    Observed 2026-12-10, 32 teams: MAE / max |diff| / mean bias -- off 0.05870 / 0.21335 /
    +0.01189, def 0.07075 / 0.17433 / -0.00021, net 0.08644 / 0.30147 / +0.01210.
    Floors are those values rounded to the safe side; never lowered.
    """
    j = drive_corpus["fei"].join(drive_corpus["raw"], on="team_id", how="inner")
    assert j.height == 32
    assert (j["fei_net"] - (j["fei_off"] - j["fei_def"])).abs().max() < 1e-12
    for col, mae, worst, bias in (
        ("off", 0.0588, 0.2134, 0.0119),
        ("def", 0.0708, 0.1744, 0.0003),
        ("net", 0.0865, 0.3015, 0.0122),
    ):
        diff = (j[f"fei_{col}"] - j[f"raw_{col}"]).to_numpy()
        assert abs(diff).mean() <= mae, (col, abs(diff).mean())
        assert abs(diff).max() <= worst, (col, abs(diff).max())
        assert abs(diff.mean()) <= bias, (col, diff.mean())


@pytest.mark.parametrize(
    ("fixture", "fit", "net"),
    [("pbp_2023_sample.parquet", _efficiency_fit, "adj_net"), ("pbp_2023_drives.parquet", _fei_fit, "fei_net")],
)
def test_hfa_prior_steadies_the_week_one_home_term(fixture, fit, net):
    """NM-0306: the week-2 vintage (week 1's 16 games alone) no longer takes its home edge from them.

    Fit freely on week 1 of 2023 the home term comes out -0.117 EPA per play and -0.262 per
    drive. Shrunk toward the 2023 prior with the shipped tapered weight after week 1's 16 games
    (about 3628 games) it lands at the prior and the team levels move. Observed: the shrunk term
    keeps 0.08% (play) / 0.23% (drive) of the free fit's distance from the prior (ceiling 5%),
    and the largest team move is 0.045 EPA per play / 0.118 per drive (floor 0.01). The penalty
    math itself: a constant weight of G games on a fit of ``n`` games keeps about
    ``n / (n + G)`` of its own estimate (checked on the full season).
    """
    cfg = RatingsConfig()
    week1_cfg = dataclasses.replace(cfg, hfa_prior_games=hfa_prior_weight(2023, 16, cfg))
    prior = season_hfa_prior(2023, cfg)
    assert prior is not None
    p = prior[0] if net == "adj_net" else prior[1]
    plays = pl.read_parquet(FIXTURES / fixture)
    week1 = plays.filter(pl.col("game_id").str.slice(5, 2) == "01")
    assert week1["game_id"].n_unique() == 16
    free, h_free = fit(week1, week1_cfg, None)
    shrunk, h = fit(week1, week1_cfg, p)
    assert h_free < -0.1, h_free
    assert abs(h - p) < 0.05 * abs(h_free - p), (h, h_free, p)
    assert free.schema["team_id"] == shrunk.schema["team_id"]
    moved = free.join(shrunk, on="team_id", suffix="_s").select((pl.col(net) - pl.col(f"{net}_s")).abs().max()).item()
    assert moved > 0.01, moved
    n = plays["game_id"].n_unique()
    const = RatingsConfig(hfa_prior_games=128.0)
    _, full_free = fit(plays, const, None)
    _, full = fit(plays, const, p)
    assert full - p == pytest.approx((full_free - p) * n / (n + const.hfa_prior_games), rel=0.02)


@pytest.mark.parametrize("season", [2022, 2023])
def test_a_full_season_is_the_free_fit(season, monkeypatch):
    """NM-0306 (owner, 2026-12-11): the prior steers early vintages only; once the regular season is
    in its weight is exactly 0, so a season's final ratings are the free fit, ``fei_*`` too. (2022's
    untapered full-season drive term flipped sign: +0.012 free, -0.018 shrunk.)"""
    import importlib

    from polars.testing import assert_frame_equal

    mod = importlib.import_module("sportsdataverse.nfl.nfl_ratings")
    plays = pl.read_parquet(FIXTURES / f"pbp_{season}_ridge.parquet")
    monkeypatch.setattr(mod, "load_nfl_pbp", lambda seasons, **kw: plays.drop("gameday"))
    sched = plays.select("game_id", "season", "week", "gameday").unique()
    monkeypatch.setattr(mod, "load_nfl_schedule", lambda seasons, **kw: sched)
    assert season_hfa_prior(season, RatingsConfig()) is not None  # a prior exists: only the taper frees it
    shipped = mod.nfl_ratings(season)
    free = RatingsConfig(hfa_prior_games=0.0)
    assert_frame_equal(shipped, mod.nfl_ratings(season, config=free), check_exact=True)
    # as of the first playoff day every regular-season game is in and no playoff game is: the game
    # count alone (2022: 271, BUF-CIN canceled) must release the prior
    first_playoff_day = plays.filter(pl.col("week") > 18)["gameday"].min()
    assert plays.filter(pl.col("week") <= 18)["game_id"].n_unique() == {2022: 271, 2023: 272}[season]
    assert_frame_equal(
        mod.nfl_ratings(season, as_of_date=first_playoff_day),
        mod.nfl_ratings(season, as_of_date=first_playoff_day, config=free),
        check_exact=True,
    )
    # mid-season the prior still steers: week 6's vintage differs from the free one; and so does
    # the vintage as of the last regular-season Sunday, with only week 18's Saturday games in
    last_sunday = plays.filter(pl.col("week") == 18)["gameday"].max()
    for as_of in (dt.date(season, 10, 12), last_sunday):
        assert not mod.nfl_ratings(season, as_of_date=as_of).equals(
            mod.nfl_ratings(season, as_of_date=as_of, config=free)
        ), as_of


@pytest.mark.parametrize("season", [2022, 2023])
def test_season_hfa_table_matches_the_free_fits(season):
    """``NFL_SEASON_HFA`` must track the shipped fits: a change to a ridge penalty, the play filter
    or the drive definition that moves a season's free home terms makes every prior stale. The
    ``pbp_{season}_ridge`` fixtures are the whole season (REG + POST), at float32 EPA."""
    from sportsdataverse.nfl.nfl_prediction_constants import NFL_SEASON_HFA

    plays = pl.read_parquet(FIXTURES / f"pbp_{season}_ridge.parquet")
    free = RatingsConfig(hfa_prior_games=0.0)
    games, play, drive = NFL_SEASON_HFA[season]
    assert plays["game_id"].n_unique() == games
    assert _efficiency_fit(plays, free, None)[1] == pytest.approx(play, abs=1e-4)
    assert _fei_fit(plays, free, None)[1] == pytest.approx(drive, abs=1e-4)


def test_season_hfa_table_matches_the_free_drive_fit_on_2023():
    """``NFL_SEASON_HFA`` must track the shipped drive fit: a change to ``fei_ridge_lambda`` or the
    drive definition that moves the free 2023 home term (0.0348 EPA per drive on the full-season
    drives fixture) makes every prior stale. The per-play column cannot be checked here: the
    per-play fixture is a sample (it fits 0.0105 against the table's 0.00556)."""
    from sportsdataverse.nfl.nfl_prediction_constants import NFL_SEASON_HFA

    drives = pl.read_parquet(FIXTURES / "pbp_2023_drives.parquet")
    _, h = _fei_fit(drives, RatingsConfig(hfa_prior_games=0.0), None)
    assert h == pytest.approx(NFL_SEASON_HFA[2023][2], abs=1e-5)
