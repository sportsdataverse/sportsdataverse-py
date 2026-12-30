"""Command+ / Location+ ② — bundled xgboost location-value model.

Regresses Savant per-pitch ``delta_run_exp`` on location + count/handedness/
pitch-type context (no raw physics — isolates *where* the pitch went, not
*what* it was), then maps to the ``+``-scale via the shared
:func:`sportsdataverse.mlb.mlb_stuff_plus._to_plus` normalization (DRY — one
"+"-scale definition for both bundled models).

**Scope note.** Statcast has no intended-target field (no catcher setup /
target-location signal), so this model cannot separate "aimed here, missed"
from "aimed here, hit it." It therefore ships as **Location+** — the run
value of the *actual* pitch location — under the public name ``command_plus``.
The distinction is real: a pitcher who consistently paints the intended corner
gets the same score here as one who got lucky center-cutting a location that
happened to be a called strike. Upgrading to true intended-vs-actual command
would require a catcher-target or miss-distance signal not in the shipped
Statcast data.
"""

from __future__ import annotations

from collections.abc import Sequence as _Sequence
from importlib.resources import files
from typing import TYPE_CHECKING, Literal, Protocol as _Protocol, overload

import polars as pl

from sportsdataverse._common import BoosterPredictor as _BoosterPredictor
from sportsdataverse.mlb.mlb_pitching_constants import (
    COMMAND_LEAGUE_MEAN_RV,
    COMMAND_LEAGUE_SD_RV,
    COMMAND_PLUS_ARTIFACT,
)
from sportsdataverse.mlb.mlb_stuff_plus import _to_plus
from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type, season_type_game_types

if TYPE_CHECKING:  # pragma: no cover -- annotation-only imports
    import pandas as pd

__all__ = ["COMMAND_FEATURES", "mlb_command_plus"]

#: location + context features (no raw physics) -- isolates *location* value.
COMMAND_FEATURES: list[str] = [
    "plate_x_abs",
    "plate_z_norm",
    "in_zone",
    "dist_from_heart",
    "balls",
    "strikes",
]

#: numeric-encoded categorical features appended after one-hot/ordinal mapping.
_CATEGORICAL_RAW: list[str] = ["stand", "p_throws", "pitch_type"]

#: FIXED ordinal codes for each categorical column -- deliberately NOT derived
#: from ``.cast(Categorical).to_physical()`` on whatever data happens to be
#: passed in. That per-call approach assigns codes by first-occurrence order
#: in the *current* frame, so the same pitch type gets a DIFFERENT integer
#: code depending on what other data is in the frame -- silently corrupting
#: the model whenever training data and scoring data don't share an identical
#: row order (i.e. always, in practice: caught via a real held-out-population
#: oracle-gate flake during this build). These fixed maps guarantee the same
#: string always encodes to the same number at train time AND score time.
#: Unmapped values fall back to a shared "other" code (``len(mapping)``).
_STAND_CODES: dict = {"L": 0, "R": 1}
_P_THROWS_CODES: dict = {"L": 0, "R": 1}
#: Canonical Statcast ``pitch_type`` abbreviations (fastballs, breaking,
#: offspeed, and the rare/legacy codes Savant occasionally ships).
_PITCH_TYPE_CODES: dict = {
    "FF": 0,
    "SI": 1,
    "FC": 2,
    "FS": 3,
    "FO": 4,
    "SL": 5,
    "ST": 6,
    "SV": 7,
    "CU": 8,
    "KC": 9,
    "CS": 10,
    "CH": 11,
    "KN": 12,
    "SC": 13,
    "EP": 14,
    "PO": 15,
    "FA": 16,
    "UN": 17,
}
_CATEGORICAL_CODE_MAPS: dict = {"stand": _STAND_CODES, "p_throws": _P_THROWS_CODES, "pitch_type": _PITCH_TYPE_CODES}


def _fixed_ordinal_expr(col: str, mapping: dict) -> pl.Expr:
    """Build a ``pl.when/then`` chain mapping ``col``'s known values to fixed codes.

    Args:
        col: Column name.
        mapping: ``{raw_value: code}``. Values not present in ``mapping`` map
            to ``len(mapping)`` (a shared "other" code).

    Returns:
        A polars expression aliased ``f"{col}_code"``, dtype ``Float64``.
    """
    fallback = float(len(mapping))
    expr = pl.lit(fallback)
    for value, code in mapping.items():
        expr = pl.when(pl.col(col) == value).then(pl.lit(float(code))).otherwise(expr)
    return expr.alias(f"{col}_code")


_EMPTY_SCHEMA: dict = {
    "pitcher": pl.Int64,
    "pitch_type": pl.Utf8,
    "location_rv_hat": pl.Float64,
    "command_plus": pl.Float64,
}
_EMPTY_SCHEMA_PITCHER_LEVEL: dict = {
    "pitcher": pl.Int64,
    "location_rv_hat": pl.Float64,
    "command_plus": pl.Float64,
}


def _encode_categoricals(df: pl.DataFrame) -> pl.DataFrame:
    """Ordinal-encode ``stand``/``p_throws``/``pitch_type`` using the FIXED code maps.

    Unlike ``.cast(Categorical).to_physical()`` (which assigns codes by
    first-occurrence order within whatever frame is passed in -- different
    between the training corpus and any scoring call), this uses the shared
    ``_CATEGORICAL_CODE_MAPS`` so a given raw value always encodes to the same
    number, train time or score time, regardless of what else is in the frame.
    """
    exprs = [_fixed_ordinal_expr(col, _CATEGORICAL_CODE_MAPS[col]) for col in _CATEGORICAL_RAW if col in df.columns]
    return df.with_columns(exprs) if exprs else df


def _model_feature_names() -> list[str]:
    return COMMAND_FEATURES + [f"{c}_code" for c in _CATEGORICAL_RAW]


class _CommandBooster(_BoosterPredictor, _Protocol):
    """Model metadata needed at load time, before building the scoring matrix."""

    def load_model(self, path: str, /) -> None: ...
    def num_features(self) -> int: ...

    @property
    def feature_names(self) -> _Sequence[str] | None: ...


def _load_command_booster(models_dir: str | None = None) -> _BoosterPredictor:
    from xgboost import Booster

    if models_dir is not None:
        path = f"{models_dir}/{COMMAND_PLUS_ARTIFACT}"
    else:
        path = str(files("sportsdataverse.mlb.models").joinpath(COMMAND_PLUS_ARTIFACT))
    booster: _CommandBooster = Booster()
    booster.load_model(path)
    expected = _model_feature_names()
    # Older boosters may omit names, in which case only the input width can be checked.
    names = booster.feature_names
    if booster.num_features() != len(expected) or (names is not None and list(names) != expected):
        raise ValueError("Command+ model features do not match the scoring columns in order")
    return booster


@overload
def mlb_command_plus(
    pitches: pl.DataFrame,
    *,
    level: Literal["pitch"] = "pitch",
    season_type: str = "regular",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def mlb_command_plus(
    pitches: pl.DataFrame,
    *,
    level: Literal["pitcher"],
    season_type: str = "regular",
    return_as_pandas: Literal[False] = False,
) -> pl.DataFrame: ...
@overload
def mlb_command_plus(
    pitches: pl.DataFrame, *, level: str = "pitch", season_type: str = "regular", return_as_pandas: Literal[True]
) -> pd.DataFrame: ...
def mlb_command_plus(
    pitches: pl.DataFrame, *, level: str = "pitch", season_type: str = "regular", return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Score pitches with the bundled Command+/Location+ (②) run-value model.

    Season type: the frame is first cut to one season type by Savant's
    ``game_type`` (:func:`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type`),
    so spring training, exhibition and All-Star pitches never count. The
    booster is bundled and nothing is fit on the frame: a
    ``season_type="postseason"`` table scores postseason pitches with the same
    regular-season-trained booster and the same fixed league mean / SD
    "+"-scale constants, so 100 still means a league-average regular-season
    pitch. The location and count inputs need no per-pull baseline.

    Warning: the bundled model fails its own skill check on one season of
    three. Its scores should rise with Savant's run value per 100 pitches,
    which is also better for the pitcher when higher. The rank correlation is
    -0.06 on 42 held-out 2024 arsenals, where at least +0.04 is required, then
    +0.07 in 2025 and +0.17 in 2026. Treat Command+ as a weak signal: see
    `issue #1894 <https://github.com/sportsdataverse/sportsdataverse-py/issues/1894>`_.

    Args:
        pitches: Output of :func:`sportsdataverse.mlb.mlb_pitch_features.pitch_features`
            (needs ``plate_x_abs``, ``plate_z_norm``, ``in_zone``,
            ``dist_from_heart``, ``balls``, ``strikes``, ``stand``,
            ``p_throws``, ``pitch_type``, and ``game_type`` to select
            ``season_type``).
        level: ``"pitch"`` (default) for per-pitch output, or ``"pitcher"``
            for a per-pitcher mean.
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        ``level="pitch"``: ``pitcher``, ``pitch_type``, ``location_rv_hat``,
        ``command_plus``. ``level="pitcher"``: ``pitcher``,
        ``location_rv_hat``, ``command_plus`` (per-pitcher mean). Both cover
        the chosen season type's pitches only. Empty input, or input with no
        pitches of that season type, returns a zero-row frame with the
        documented schema.

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_pitch_features import pitch_features
            from sportsdataverse.mlb.mlb_command_plus import mlb_command_plus
            feats = pitch_features(raw_pitches)
            out = mlb_command_plus(feats)
            print(out.select("pitcher", "command_plus").head())

        Pipeline next step::

            out.group_by("pitcher").agg(pl.col("command_plus").mean()).sort("command_plus", descending=True)

        See Also:
            * `baseballr`_ -- companion R package for Statcast-based pitching analysis.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches is not None and pitches.height > 0:
        pitches = filter_season_type(pitches, season_type)
    if pitches is None or pitches.height == 0:
        schema = _EMPTY_SCHEMA_PITCHER_LEVEL if level == "pitcher" else _EMPTY_SCHEMA
        out = pl.DataFrame(schema=schema)
        return out.to_pandas() if return_as_pandas else out

    df = _encode_categoricals(pitches)
    feature_names = _model_feature_names()
    have = [c for c in feature_names if c in df.columns]
    scored = df.filter(pl.all_horizontal([pl.col(c).is_not_null() for c in have]))

    booster = _load_command_booster()
    from xgboost import DMatrix

    x = scored.select(have).to_numpy()
    dmat = DMatrix(x, feature_names=have)
    rv_hat = booster.predict(dmat)
    plus = _to_plus(rv_hat, mean_rv=COMMAND_LEAGUE_MEAN_RV, sd_rv=COMMAND_LEAGUE_SD_RV)

    scored = scored.with_columns(
        pl.Series("location_rv_hat", rv_hat, dtype=pl.Float64),
        pl.Series("command_plus", plus, dtype=pl.Float64),
    )

    if level == "pitcher":
        out = scored.group_by("pitcher").agg(
            pl.col("location_rv_hat").mean(),
            pl.col("command_plus").mean(),
        )
    else:
        out = scored.select("pitcher", "pitch_type", "location_rv_hat", "command_plus")

    return out.to_pandas() if return_as_pandas else out
