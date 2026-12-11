"""MLB model-table loaders: the ``season_type`` keyword routes to the postseason assets.

The producer publishes the regular-season tables under their old stems
(``mlb_expected_stats_{season}``) and the postseason tables under
``{stem}_postseason_{season}`` in the same release tag. Every loader is
offline here: ``_read_release_parquet`` is monkeypatched to record the URLs and
return a real fixture frame.

``tests/fixtures/mlb_release/season_type_urls.json`` is the R parity contract:
baseballr's ``test-mlb_model_loaders_season_type.R`` asserts its loaders build
the same asset URLs from the same file.
"""

from __future__ import annotations

import json
import warnings
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.mlb import mlb_loaders

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
URLS = json.loads((FIXTURES / "mlb_release" / "season_type_urls.json").read_text(encoding="utf-8"))
GAME_TYPES = FIXTURES / "mlb_statcast" / "search_game_types_2025.parquet"

# The game-types fixture is a sample with more postseason than regular-season
# rows; a real season has ~60x more regular-season rows, so the thin-fit warning
# does not apply to it.
pytestmark = pytest.mark.filterwarnings("ignore:season_type='postseason'. the regular-season fit has")

RELEASES = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download"

#: loader -> (release tag, stem): the seven tables published per season type, plus the
#: direction split of OAA. mlb_batter_projection is regular season only.
SEASON_TYPED = {
    "load_mlb_expected_stats": ("mlb_hitting_models", "mlb_expected_stats"),
    "load_mlb_expected_hr": ("mlb_hitting_models", "mlb_expected_hr"),
    "load_mlb_oaa": ("mlb_fielding_models", "mlb_oaa"),
    "load_mlb_oaa_direction": ("mlb_fielding_models", "mlb_oaa_direction"),
    "load_mlb_catcher_framing": ("mlb_fielding_models", "mlb_catcher_framing"),
    "load_mlb_xera": ("mlb_pitching_models", "mlb_xera"),
    "load_mlb_stuff_plus": ("mlb_pitching_models", "mlb_stuff_plus"),
    "load_mlb_command_plus": ("mlb_pitching_models", "mlb_command_plus"),
}


@pytest.fixture(scope="module")
def real_oaa_direction() -> dict[str, pl.DataFrame]:
    """Real OAA direction rows per season type, built from 12 real 2025 Savant games."""
    from sportsdataverse.mlb.mlb_fielding_oaa import mlb_fielding_oaa

    bip = pl.read_parquet(GAME_TYPES).filter(pl.col("type") == "X")
    season = pl.lit(2025, dtype=pl.Int64).alias("season")
    return {
        st: mlb_fielding_oaa(bip, by_direction=True, season_type=st).with_columns(season)
        for st in ("regular", "postseason")
    }


def _recorder(monkeypatch, frame_for=None):
    calls: list[str] = []

    def fake(url):
        calls.append(url)
        return None if frame_for is None else frame_for(url)

    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", fake)
    return calls


@pytest.mark.parametrize("fn", sorted(SEASON_TYPED))
@pytest.mark.parametrize("season_type", ["regular", "postseason"])
def test_season_type_reads_its_own_asset(monkeypatch, fn, season_type):
    tag, stem = SEASON_TYPED[fn]
    calls = _recorder(monkeypatch, lambda url: pl.DataFrame({"season": [2024]}))
    out = getattr(mlb_loaders, fn)([2023, 2024], season_type=season_type)
    suffix = "_postseason" if season_type == "postseason" else ""
    assert calls == [f"{RELEASES}/{tag}/{stem}{suffix}_{s}.parquet" for s in (2023, 2024)]
    assert out.height == 2


@pytest.mark.parametrize("fn", sorted(SEASON_TYPED))
def test_default_is_regular_and_positional_pandas_still_works(monkeypatch, fn):
    """The keyword sits after return_as_pandas, so ``fn(seasons, True)`` keeps its meaning."""
    tag, stem = SEASON_TYPED[fn]
    calls = _recorder(monkeypatch, lambda url: pl.DataFrame({"season": [2024]}))
    out = getattr(mlb_loaders, fn)(2024, True)
    assert calls == [f"{RELEASES}/{tag}/{stem}_2024.parquet"]
    assert not isinstance(out, pl.DataFrame)  # pandas


@pytest.mark.parametrize("fn", sorted(SEASON_TYPED))
@pytest.mark.parametrize("bad", ["Postseason", "spring", "R", "", None, 1, ("regular",)])
def test_unknown_season_type_raises_before_any_read(monkeypatch, fn, bad):
    calls = _recorder(monkeypatch)
    with pytest.raises(ValueError, match="season_type"):
        getattr(mlb_loaders, fn)(2024, season_type=bad)
    assert calls == []


def test_season_type_is_keyword_only():
    with pytest.raises(TypeError):
        mlb_loaders.load_mlb_expected_stats(2024, False, "postseason")


@pytest.mark.parametrize("fn", sorted(SEASON_TYPED))
def test_positional_season_type_is_refused_not_read_as_pandas(monkeypatch, fn):
    """``fn(2024, "postseason")`` binds the string to return_as_pandas; it must
    not quietly read the regular asset (R errors on the same call)."""
    calls = _recorder(monkeypatch)
    with pytest.raises(TypeError, match="season_type= by keyword"):
        getattr(mlb_loaders, fn)(2024, "postseason")
    assert calls == []


@pytest.mark.parametrize("flag", [np.True_, 1, 0, None])
def test_non_bool_return_as_pandas_still_works(monkeypatch, flag):
    """Only a string in return_as_pandas is refused; truthy values keep working."""
    calls = _recorder(monkeypatch, lambda url: pl.DataFrame({"season": [2024]}))
    out = mlb_loaders.load_mlb_oaa(2024, flag)
    assert calls == [f"{RELEASES}/mlb_fielding_models/mlb_oaa_2024.parquet"]
    assert isinstance(out, pl.DataFrame) is (not flag)


def test_batter_projection_has_no_postseason_variant():
    """The projection is fit on regular seasons only; the producer publishes no postseason stem."""
    with pytest.raises(TypeError):
        mlb_loaders.load_mlb_batter_projection(2024, season_type="postseason")


def test_missing_postseason_season_warns_and_returns_the_documented_columns(monkeypatch):
    _recorder(monkeypatch)  # every read 404s
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = mlb_loaders.load_mlb_oaa_direction(2019, season_type="postseason")
    assert out.height == 0
    assert out.columns == ["fielder_id", "position", "direction", "opportunities", "oaa", "season"]
    assert any("postseason" in str(w.message) and "2019" in str(w.message) for w in caught)


def test_below_floor_still_raises_for_postseason():
    from sportsdataverse._codegen_runtime import SeasonNotFoundError

    with pytest.raises(SeasonNotFoundError):
        mlb_loaders.load_mlb_xera(2014, season_type="postseason")


def test_real_postseason_frame_round_trips(monkeypatch, real_oaa_direction):
    """A real postseason build read back through the loader stays a postseason table.

    The 12-game fixture carries every Savant game type; the postseason build
    scores only F/D/L/W balls in play, so its opportunity total is the
    fixture's postseason balls in play charged to a fielder.
    """
    post = real_oaa_direction["postseason"]
    reg = real_oaa_direction["regular"]
    assert post.height > 0 and reg.height > 0
    calls = _recorder(monkeypatch, lambda url: post if "_postseason_" in url else reg)
    out = mlb_loaders.load_mlb_oaa_direction(2025, season_type="postseason")
    assert calls[0].endswith("/mlb_oaa_direction_postseason_2025.parquet")
    assert out.equals(post)
    bip = pl.read_parquet(GAME_TYPES).filter(pl.col("type") == "X")
    post_bip = bip.filter(pl.col("game_type").is_in(["F", "D", "L", "W"]))
    assert int(out["opportunities"].sum()) <= post_bip.height
    assert int(out["opportunities"].sum()) != int(reg["opportunities"].sum())


@pytest.mark.parametrize("case", URLS, ids=lambda c: f"{c['loader']}-{c['season_type']}-{c['season']}")
def test_shared_r_parity_urls(monkeypatch, case):
    """The URL contract baseballr asserts too (tests/testthat/fixtures/season_type_urls.json)."""
    calls = _recorder(monkeypatch, lambda url: pl.DataFrame({"season": [case["season"]]}))
    getattr(mlb_loaders, case["loader"])(case["season"], season_type=case["season_type"])
    assert calls == [case["parquet_url"]]


def test_parity_fixture_covers_every_season_typed_loader():
    covered = {(c["loader"], c["season_type"]) for c in URLS}
    assert covered == {(fn, st) for fn in SEASON_TYPED for st in ("regular", "postseason")}
    for c in URLS:
        assert c["rds_url"] == c["parquet_url"].removesuffix(".parquet") + ".rds"
