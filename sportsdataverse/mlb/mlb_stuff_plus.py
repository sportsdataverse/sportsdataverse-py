"""Stuff+ ① — bundled xgboost pitch-quality run-value model.

Regresses Savant per-pitch ``delta_run_exp`` on physics + fastball-relative
standardized features (no location, no count — isolates raw *stuff*), then
maps the predicted run value to the published Stuff+ ``+``-scale (100 =
league average, higher = better) via :func:`_to_plus`. Follows the
FanGraphs/Eno-Sarris Stuff+ methodology (cited as a reference; no code
copied, so no license obligation).
"""

from __future__ import annotations

from importlib.resources import files
from typing import TYPE_CHECKING, Literal, Protocol, overload

import numpy as np
import polars as pl
from numpy.typing import NDArray as _NDArray

from sportsdataverse._common import BoosterPredictor as _BoosterPredictor
from sportsdataverse.mlb.mlb_pitching_constants import (
    PLUS_SCALE,
    STUFF_LEAGUE_MEAN_RV,
    STUFF_LEAGUE_SD_RV,
    STUFF_PLUS_ARTIFACT,
)
from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type, season_type_game_types

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports
    import pandas as pd

__all__ = ["STUFF_FEATURES", "_to_plus", "mlb_stuff_plus"]

_EMPTY_SCHEMA_PITCH: dict = {
    "pitcher": pl.Int64,
    "pitch_type": pl.Utf8,
    "stuff_rv_hat": pl.Float64,
    "stuff_plus": pl.Float64,
}
_EMPTY_SCHEMA_ARSENAL: dict = {
    "pitcher": pl.Int64,
    "pitch_type": pl.Utf8,
    "stuff_rv_hat": pl.Float64,
    "stuff_plus": pl.Float64,
}

#: physics + fastball-relative standardized features (no location, no count) --
#: isolates pitch *stuff* from command/sequencing signal.
STUFF_FEATURES: list[str] = [
    "velo_z",
    "spin_z",
    "pfx_x_z",
    "pfx_z_z",
    "release_pos_x_z",
    "release_pos_z_z",
    "extension_z",
]


def _to_plus(rv_hat: np.ndarray, mean_rv: float, sd_rv: float, *, scale: float = PLUS_SCALE) -> _NDArray[np.float64]:
    """Map predicted run value to the "+"-scale (100 = league average).

    Sign is inverted: a more-negative predicted run value (good for the
    pitcher) maps to a higher "+"-scale score.

    Args:
        rv_hat: Predicted per-pitch (or aggregated) run value.
        mean_rv: League mean of ``rv_hat`` (the fitting-task output).
        sd_rv: League standard deviation of ``rv_hat``. When ``0``, every
            input maps to exactly ``100.0`` (avoids a divide-by-zero).
        scale: "+"-scale points per league SD of ``rv_hat`` (default
            :data:`sportsdataverse.mlb.mlb_pitching_constants.PLUS_SCALE`).

    Returns:
        numpy.ndarray: The "+"-scale score, same shape as ``rv_hat``.

    Example:
        Quick start::

            import numpy as np
            from sportsdataverse.mlb.mlb_stuff_plus import _to_plus
            _to_plus(np.array([0.0, -0.1, 0.1]), mean_rv=0.0, sd_rv=0.1, scale=10.0)
    """
    rv_hat = np.asarray(rv_hat, dtype=float)
    scores: _NDArray[np.float64] = (
        np.full_like(rv_hat, 100.0) if sd_rv == 0 else 100.0 - scale * (rv_hat - mean_rv) / sd_rv
    )
    return scores


class _StuffBooster(_BoosterPredictor, Protocol):
    """The loader needs file access in addition to the scorer's predict operation."""

    def load_model(self, path: str, /) -> None: ...


def _load_stuff_booster(models_dir: str | None = None) -> _BoosterPredictor:
    """Load the bundled Stuff+ booster (or from ``models_dir``); no first-use download."""
    from xgboost import Booster

    if models_dir is not None:
        path = f"{models_dir}/{STUFF_PLUS_ARTIFACT}"
    else:
        path = str(files("sportsdataverse.mlb.models").joinpath(STUFF_PLUS_ARTIFACT))
    booster: _StuffBooster = Booster()
    booster.load_model(path)
    return booster


@overload
def mlb_stuff_plus(
    pitches: pl.DataFrame,
    *,
    level: Literal["pitch"] = "pitch",
    season_type: str = "regular",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def mlb_stuff_plus(
    pitches: pl.DataFrame,
    *,
    level: Literal["arsenal"],
    season_type: str = "regular",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def mlb_stuff_plus(
    pitches: pl.DataFrame, *, level: str = "pitch", season_type: str = "regular", return_as_pandas: Literal[True]
) -> pd.DataFrame: ...
def mlb_stuff_plus(
    pitches: pl.DataFrame, *, level: str = "pitch", season_type: str = "regular", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Score pitches with the bundled Stuff+ (①) run-value model.

    Season type: the frame is first cut to one season type by Savant's
    ``game_type`` (:func:`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`),
    so spring training, exhibition and All-Star pitches never count. The
    booster is bundled and nothing is fit on the frame: a
    ``season_type="postseason"`` table scores postseason pitches with the same
    regular-season-trained booster and the same fixed league mean / SD
    "+"-scale constants, so 100 still means a league-average regular-season
    pitch. The ``*_z`` inputs from
    :func:`sportsdataverse.mlb.mlb_pitch_features.pitch_features` are
    standardized against each pitcher's regular-season pitches, so a
    postseason pitch is measured against that pitcher's regular-season
    baseline.

    Warning: the bundled model fails its own skill check. Its scores should
    rise with Savant's run value per 100 pitches, which is also better for the
    pitcher when higher. On 42 held-out 2024 arsenals they fall with it (rank
    correlation -0.22, where at least +0.20 is required), and in 2025 and 2026
    there is almost no relation (+0.03 both years). Do not use Stuff+ to rank
    pitchers until the model is replaced: see
    `issue #1894 <https://github.com/sportsdataverse/sportsdataverse-py/issues/1894>`_.

    Args:
        pitches: Output of :func:`sportsdataverse.mlb.mlb_pitch_features.pitch_features`
            (needs ``velo_z``, ``spin_z``, ``pfx_x_z``, ``pfx_z_z``,
            ``release_pos_x_z``, ``release_pos_z_z``, ``extension_z``, and
            ``game_type`` to select ``season_type``).
        level: ``"pitch"`` (default) for per-pitch output, or ``"arsenal"``
            for a per ``(pitcher, pitch_type)`` mean.
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``pitcher``, ``pitch_type``, ``stuff_rv_hat``, ``stuff_plus`` — one
        row per pitch (``level="pitch"``) or per pitcher-pitchtype
        (``level="arsenal"``), over the chosen season type's pitches only.
        Empty input, or input with no pitches of that season type, returns a
        zero-row frame with the documented schema.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_features import pitch_features
            from sportsdataverse.mlb.mlb_stuff_plus import mlb_stuff_plus
            feats = pitch_features(raw_pitches)
            out = mlb_stuff_plus(feats, level="arsenal")
            print(out.sort("stuff_plus", descending=True).head())

        Pipeline next step::

            out.filter(pl.col("pitch_type") == "FF").sort("stuff_plus", descending=True)

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches is not None and pitches.height > 0:
        pitches = filter_season_type(pitches, season_type)
    if pitches is None or pitches.height == 0:
        schema = _EMPTY_SCHEMA_ARSENAL if level == "arsenal" else _EMPTY_SCHEMA_PITCH
        out = pl.DataFrame(schema=schema)
        return out.to_pandas() if return_as_pandas else out

    have = [c for c in STUFF_FEATURES if c in pitches.columns]
    scored = pitches.filter(pl.all_horizontal([pl.col(c).is_not_null() for c in have]))

    booster = _load_stuff_booster()
    from xgboost import DMatrix

    x = scored.select(have).to_numpy()
    dmat = DMatrix(x, feature_names=have)
    rv_hat = booster.predict(dmat)
    plus = _to_plus(rv_hat, mean_rv=STUFF_LEAGUE_MEAN_RV, sd_rv=STUFF_LEAGUE_SD_RV)

    scored = scored.with_columns(
        pl.Series("stuff_rv_hat", rv_hat, dtype=pl.Float64),
        pl.Series("stuff_plus", plus, dtype=pl.Float64),
    )

    if level == "arsenal":
        out = scored.group_by("pitcher", "pitch_type").agg(
            pl.col("stuff_rv_hat").mean(),
            pl.col("stuff_plus").mean(),
        )
    else:
        out = scored.select("pitcher", "pitch_type", "stuff_rv_hat", "stuff_plus")

    return out.to_pandas() if return_as_pandas else out
