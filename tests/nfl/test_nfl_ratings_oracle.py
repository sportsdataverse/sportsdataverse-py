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

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_prediction_constants import spearman_corr
from sportsdataverse.nfl.nfl_ratings import efficiency_ratings, fei_ratings, special_teams_ratings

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
    """Gate: spearman(adj_net, fpi) >= 0.85 (observed 0.8904 on 2023).

    FPI blends preseason priors + QB adjustments, so a pure-EPA rating tracks
    but does not equal it -- the 0.85 floor reflects that documented gap.
    """
    mine = ratings_from_fixture(oracle_corpus["pbp"])
    fpi = oracle_corpus["fpi"]
    j = mine.join(fpi, on="team_id", how="inner")
    assert j.schema["team_id"] == fpi.schema["team_id"] == pl.Utf8
    assert j.height == 32  # every team matched (abbr normalization holds)
    assert spearman_corr(j["adj_net"].to_numpy(), j["fpi"].to_numpy()) >= 0.85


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
    posteam)``, kneel-downs out -- so the gates below measure the opponent adjustment.
    """
    pbp = pl.read_parquet(FIXTURES / "pbp_2023_drives.parquet")
    drives = (
        pbp.filter(pl.col("qb_kneel").fill_null(0) != 1)
        .group_by("game_id", "fixed_drive", "posteam")
        .agg(pl.col("defteam").first(), pl.col("epa").sum())
    )
    off = drives.group_by(pl.col("posteam").alias("team_id")).agg(raw_off=pl.col("epa").mean())
    dfn = drives.group_by(pl.col("defteam").alias("team_id")).agg(raw_def=pl.col("epa").mean())
    assert off.schema["team_id"] == dfn.schema["team_id"] == pl.Utf8
    raw = off.join(dfn, on="team_id").with_columns(raw_net=pl.col("raw_off") - pl.col("raw_def"))
    return {"fei": fei_ratings(pbp), "raw": raw}


def test_fei_ranks_track_raw_drive_epa_and_fpi(drive_corpus, oracle_corpus):
    """Gates: Spearman of ``fei_*`` vs raw EPA per drive, and ``fei_net`` vs ESPN FPI.

    Observed 2026-12-10 (ridge_lambda=25 in drives): off 0.9938, def 0.9362, net 0.9820,
    FPI 0.9274 (adj_net's FPI gate above observed 0.8904). Floors rounded down; never lowered.
    """
    j = drive_corpus["fei"].join(drive_corpus["raw"], on="team_id", how="inner")
    assert j.height == 32
    assert spearman_corr(j["fei_off"].to_numpy(), j["raw_off"].to_numpy()) >= 0.99
    assert spearman_corr(j["fei_def"].to_numpy(), j["raw_def"].to_numpy()) >= 0.93
    assert spearman_corr(j["fei_net"].to_numpy(), j["raw_net"].to_numpy()) >= 0.98
    fpi = oracle_corpus["fpi"]
    assert drive_corpus["fei"].schema["team_id"] == fpi.schema["team_id"] == pl.Utf8
    jf = drive_corpus["fei"].join(fpi, on="team_id", how="inner")
    assert jf.height == 32
    assert spearman_corr(jf["fei_net"].to_numpy(), jf["fpi"].to_numpy()) >= 0.92


def test_fei_levels_sit_on_the_raw_drive_scale(drive_corpus):
    """Level gate (the rank gates pass ``fei * 10 + 5``): the adjustment only nudges a team's
    EPA per drive, and the levels are absolute (intercept added back), not relative to a
    reference team.

    Observed 2026-12-10, 32 teams: MAE / max |diff| / mean bias -- off 0.05953 / 0.20835 /
    +0.01250, def 0.07276 / 0.18438 / -0.00120, net 0.08589 / 0.29610 / +0.01369.
    Floors are those values rounded to the safe side; never lowered.
    """
    j = drive_corpus["fei"].join(drive_corpus["raw"], on="team_id", how="inner")
    assert j.height == 32
    assert (j["fei_net"] - (j["fei_off"] - j["fei_def"])).abs().max() < 1e-12
    for col, mae, worst, bias in (
        ("off", 0.0596, 0.2084, 0.0126),
        ("def", 0.0728, 0.1844, 0.0013),
        ("net", 0.0859, 0.2962, 0.0137),
    ):
        diff = (j[f"fei_{col}"] - j[f"raw_{col}"]).to_numpy()
        assert abs(diff).mean() <= mae, (col, abs(diff).mean())
        assert abs(diff).max() <= worst, (col, abs(diff).max())
        assert abs(diff.mean()) <= bias, (col, diff.mean())
