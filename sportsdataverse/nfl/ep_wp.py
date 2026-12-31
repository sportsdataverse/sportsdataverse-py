"""NFL expected points and win probability calculators.

Mirrors nflfastR's ``calculate_expected_points()`` and
``calculate_win_probability()`` R functions.  Works directly on nflverse-format
play-by-play DataFrames (polars, as returned by ``load_nfl_pbp()``).

Required columns per function — same contract as nflfastR:

``calculate_expected_points``:
    ``season``, ``posteam``, ``home_team``, ``roof``,
    ``half_seconds_remaining``, ``yardline_100``, ``down``, ``ydstogo``,
    ``posteam_timeouts_remaining``, ``defteam_timeouts_remaining``

``calculate_win_probability``:
    All EP columns plus ``score_differential``, ``game_seconds_remaining``,
    ``spread_line``, ``receive_2h_ko``

Example:
    Compute EP on a loaded PBP season::

        import polars as pl
        from sportsdataverse.nfl import load_nfl_pbp
        from sportsdataverse.nfl.ep_wp import calculate_expected_points, calculate_win_probability

        pbp = load_nfl_pbp([2023])
        pbp_with_ep = calculate_expected_points(pbp)
        pbp_with_wp = calculate_win_probability(pbp_with_ep)
        print(pbp_with_wp.select("ep", "wp", "vegas_wp").head())

    See Also:
        * `nflfastR`_ -- the R package this API mirrors
        * `nflreadpy`_ -- Python parity wrapper for nflverse loaders

    .. _nflfastR: https://www.nflfastr.com
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
"""

from __future__ import annotations

from sportsdataverse._xgb import xgb_threads as _xgb_threads

import contextlib
import json
import os
import re
import tempfile
import warnings
from functools import lru_cache
from importlib.resources import files as _resource_files
from pathlib import Path
from typing import TYPE_CHECKING, Optional, Union

if TYPE_CHECKING:
    import pandas as pd
    from xgboost import Booster

import numpy as np
import polars as pl

from sportsdataverse.errors import EraCoverageWarning
from sportsdataverse.nfl import _ot_wp
from sportsdataverse.nfl.model_vars import (
    _EP_POINT_VALUES,
    ERA_MAX_KNOWN_SEASON,
    ERA_SEASON_CUTS,
    LEAD_KO_FIRST_SEASON,
    SPREAD_TIME_DECAY_EXPONENT,
    clock_stoppage_vec,
    defense_score_vec,
    end_change_vec,
    kickoff_turnovers,
    kickoff_vec,
    offense_score_vec,
    touchback_yardline_expr,
)

#: The nflfastR era one-hot cuts (rules/nfl.yaml#nfl-2002-nflfastr-era-bins), unpacked once for the era helpers.
_ERA_CUT0, _ERA_CUT1, _ERA_CUT2, _ERA_CUT3 = ERA_SEASON_CUTS

# ---------------------------------------------------------------------------
# Feature lists — mirror nflfastR's ep_model_select / wp_*_model_select
# ---------------------------------------------------------------------------

EP_FEATURES: list[str] = [
    "half_seconds_remaining",
    "yardline_100",
    "home",
    "retractable",
    "dome",
    "outdoors",
    "ydstogo",
    "era0",
    "era1",
    "era2",
    "era3",
    "era4",
    "down1",
    "down2",
    "down3",
    "down4",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
]

WP_NAIVE_FEATURES: list[str] = [
    "receive_2h_ko",
    "home",
    "half_seconds_remaining",
    "game_seconds_remaining",
    "Diff_Time_Ratio",
    "score_differential",
    "down",
    "ydstogo",
    "yardline_100",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
]

WP_SPREAD_FEATURES: list[str] = [
    "receive_2h_ko",
    "spread_time",
    "home",
    "half_seconds_remaining",
    "game_seconds_remaining",
    "Diff_Time_Ratio",
    "score_differential",
    "down",
    "ydstogo",
    "yardline_100",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
]

# EP class order: TD=0, OppTD=1, FG=2, OppFG=3, Safety=4, OppSafety=5, No_Score=6
# _EP_POINT_VALUES is imported from model_vars at the top of this module.

_EP_CLASS_NAMES: list[str] = [
    "td_prob",
    "opp_td_prob",
    "fg_prob",
    "opp_fg_prob",
    "safety_prob",
    "opp_safety_prob",
    "no_score_prob",
]

# ---------------------------------------------------------------------------
# CP — completion probability feature contract
# ---------------------------------------------------------------------------
# Mirrors fastrmodels cp_model (Zach Feldman) + nflfastR helper_add_cp_cpoe.R.
# Only eras 2-4 are used (no era0/era1 — model was trained on 2006+ data).
# Filter to pass plays (air_yards not null) before scoring.

CP_FEATURES: list[str] = [
    "air_yards",
    "yardline_100",
    "ydstogo",
    "down1",
    "down2",
    "down3",
    "down4",
    "air_is_zero",
    "pass_middle",
    "era2",
    "era3",
    "era4",
    "qb_hit",
    "home",
    "outdoors",
    "retractable",
    "dome",
    "distance_to_sticks",
]

# ---------------------------------------------------------------------------
# XYAC — expected yards after catch feature contract (one multinomial model)
# ---------------------------------------------------------------------------
# Mirrors nflfastR's ``add_xyac`` / ``xyac_model_select``: a single
# ``multi:softprob`` XGBoost model with ``num_class=76`` (YAC buckets −5..70,
# label = clamp(yac, −5, 70) + 5) over 19 features.  The 5 nflfastR output
# columns are *derived* from the 76-class distribution — see
# :func:`calculate_xyac` — they are NOT direct model outputs.
#
# Feature order must match the trained model's ``feature_names`` exactly.
# ``distance_to_goal = yardline_100 - air_yards`` and
# ``distance_to_sticks = air_yards - ydstogo``.

XYAC_FEATURES: list[str] = [
    "air_yards",
    "yardline_100",
    "ydstogo",
    "distance_to_goal",
    "down1",
    "down2",
    "down3",
    "down4",
    "air_is_zero",
    "pass_middle",
    "era2",
    "era3",
    "era4",
    "qb_hit",
    "home",
    "outdoors",
    "retractable",
    "dome",
    "distance_to_sticks",
]

# ---------------------------------------------------------------------------
# XPASS — expected dropback (pass) feature contract (one binary:logistic model)
# ---------------------------------------------------------------------------
# Mirrors nflfastR's ``add_xpass`` / ``prepare_xpass_data`` (helper_add_xpass.R):
# a single ``binary:logistic`` XGBoost model over the 19 features below.  The
# bundled ``xpass_model.ubj`` embeds these 19 names in this order, and xgboost
# rejects a DMatrix whose column names differ from them.  The
# era0..4 + outdoors/retractable/dome dummies + ``home`` indicator come from the
# same nflfastR make_model_mutations() logic that :func:`_make_cp_mutations`
# already builds — that helper is reused rather than re-deriving them.
XPASS_FEATURES: list[str] = [
    "down",
    "ydstogo",
    "yardline_100",
    "qtr",
    "wp",
    "vegas_wp",
    "era0",
    "era1",
    "era2",
    "era3",
    "era4",
    "score_differential",
    "home",
    "half_seconds_remaining",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
    "outdoors",
    "retractable",
    "dome",
]

#: Number of YAC outcome classes in the multinomial xYAC model (yac = −5..70).
_XYAC_NUM_CLASSES: int = 76

# ---------------------------------------------------------------------------
# Model loading (lazy — avoids ImportError when .ubj files are absent)
# ---------------------------------------------------------------------------


#: Download-on-demand model URLs.  Models too large to bundle in the wheel
#: (the faithful 76-class ``xyac_model.ubj`` is ~34 MB) are published to the
#: ``nfl_model_artifacts`` GitHub release and fetched + cached on first use.
#: The EP/WP/CP/xpass models stay bundled under ``nfl/models/`` (each < 10 MB)
#: and are NOT listed here. ``xpass_model.ubj`` is the self-derived dropback
#: (decision_models) booster — identical to the model the release ships, just bundled so
#: :func:`calculate_xpass` works offline with no first-use download.
#:
#: Every model here comes from ``nfl_model_artifacts``, the bundle nfl-data publishes. The fourth-down
#: pair read the frozen ``nfl_4th_down_models`` tag until the gated refit (nfl-data
#: ``models/fourth_down/fd_wp_refit_r1.gate.json``); that tag stays up, unchanged, for older installs.
#: A downloaded model is cached under its tag (:func:`_model_cache_path`), so a copy cached from the
#: old tag is never read in place of the bundle's.
_MODEL_TAG = "nfl_model_artifacts"
_MODEL_URLS: dict[str, str] = {
    name: f"https://github.com/sportsdataverse/sportsdataverse-data/releases/download/{_MODEL_TAG}/{name}"
    for name in (
        "xyac_model.ubj",
        # the fourth-down decision models (the yards model ``fd_model.ubj`` is ~66 MB and the nfl4th
        # home win-probability model ``wp_model.ubj`` ~1 MB): consumed by ``nfl/nfl_fourth_down.py``
        "fd_model.ubj",
        "wp_model.ubj",
    )
}


def _models_strict(strict: bool | None = None) -> bool:
    """Whether a missing model raises instead of warning and nulling its columns.

    An explicit ``strict`` wins; otherwise ``SDV_PY_MODELS_STRICT`` (``1`` / ``true`` / ``yes``).
    """
    if strict is not None:
        return strict
    return os.environ.get("SDV_PY_MODELS_STRICT", "").strip().lower() in ("1", "true", "yes")


def _model_path(name: str) -> Path:
    return Path(str(_resource_files("sportsdataverse").joinpath(f"nfl/models/{name}")))


def _model_cache_dir() -> Path:
    """Directory for download-on-demand models: ``<cache_dir>/models``."""
    from sportsdataverse.nfl.config import get_config

    cache_dir = get_config().cache_dir
    if cache_dir is None:  # __post_init__ supplies a default unless the live config was mutated.
        raise TypeError("NFL cache_dir must be a path before resolving a model")
    return cache_dir / "models"


def _model_cache_path(name: str) -> Path:
    """Where a download-on-demand model is cached: ``<cache_dir>/models/<release tag>/<name>``.

    The tag is the one :data:`_MODEL_URLS` downloads ``name`` from, so a retag (the fourth-down pair
    moved from ``nfl_4th_down_models`` to ``nfl_model_artifacts``) never reads a copy cached from the
    old tag. A name with no URL keeps the flat ``<cache_dir>/models/<name>`` (a user-placed file).
    """
    url = _MODEL_URLS.get(name)
    if url is None:
        return _model_cache_dir() / name
    return _model_cache_dir() / url.rsplit("/", 2)[-2] / name


def _check_model_card(path: Path) -> None:
    """Assert the fitted constants a model card records agree with the applier's.

    The nfl-data trainer writes a ``<model>.json`` card beside each ``.ubj``
    carrying ``derived_feature_constants`` — the values its feature frame was
    built with.  A card that disagrees with :data:`SPREAD_TIME_DECAY_EXPONENT`
    means this process would feed the model a differently-scaled
    ``spread_time`` / ``Diff_Time_Ratio`` than it was trained on, so it is an
    error, not a warning.  No card (the bundled ``.ubj`` files ship without one)
    or a card without the key is not evidence of a mismatch and passes.
    """
    card_path = path.with_suffix(".json")
    if not card_path.exists():
        return
    constants = json.loads(card_path.read_text(encoding="utf-8")).get("derived_feature_constants") or {}
    trained = constants.get("spread_time_decay_exponent")
    if trained is not None and float(trained) != SPREAD_TIME_DECAY_EXPONENT:
        raise ValueError(
            f"{path.name} was trained with spread_time_decay_exponent={trained} (per {card_path.name}) but "
            f"sportsdataverse.nfl.model_vars.SPREAD_TIME_DECAY_EXPONENT={SPREAD_TIME_DECAY_EXPONENT}: the applier "
            "would feed the model a differently-scaled spread_time / Diff_Time_Ratio. Update the constant to "
            "match the artifact, or bundle the artifact that matches the constant."
        )


def _load_booster_from(path: Path) -> "Booster":
    """Construct an XGBoost ``Booster`` from a model file on disk.

    Runs :func:`_check_model_card` first so an artifact whose card records a
    different fitted constant than this applier uses never scores a play.
    """
    _check_model_card(path)
    from xgboost import Booster

    b = Booster({"nthread": _xgb_threads()})
    b.load_model(str(path))
    return b


def _write_model_atomically(dest: Path, content: bytes) -> None:
    """Write a downloaded model to ``dest`` through a temp file of this call's own, then rename it in.

    Parallel workers sharing one ``<name>.tmp`` truncated each other's write, so one loaded a 0-byte model
    and the other's rename found no file (NM-0273). ``dest`` only ever receives a whole, closed file.
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    # shortcut: a worker killed before its rename leaves its uniquely named .tmp behind; they are
    # never read, so sweep stale ones here if a cache ever grows from it
    fd, tmp_name = tempfile.mkstemp(dir=dest.parent, prefix=f"{dest.name}.", suffix=".tmp")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(content)
        os.chmod(tmp, 0o644)  # mkstemp makes 0600; keep the shared-cache mode open() gave
        os.replace(tmp, dest)
    except OSError:
        # Windows refuses the rename while another worker reads dest; that dest is a whole model
        if not dest.exists():
            raise
    finally:
        with contextlib.suppress(OSError):  # a held temp file must not undo a good load
            tmp.unlink(missing_ok=True)


def _load_model(name: str, models_dir: Optional[Union[str, Path]] = None) -> "Booster":
    """Load a named XGBoost Booster; see :func:`_load_model_cached` for the resolution order.

    Normalizes ``models_dir`` before the cache lookup, so ``_load_model(name)``,
    ``_load_model(name, None)`` and a ``str`` / ``Path`` spelling of one directory share one entry.
    """
    return _load_model_cached(name, None if models_dir is None else Path(models_dir))


@lru_cache(maxsize=None)  # one enrich loads ~10 boosters; a bounded cache evicted each before its reuse
def _load_model_cached(name: str, models_dir: Optional[Path]) -> "Booster":
    """Load a named XGBoost Booster, with download-on-demand for large models.

    Resolution order:

    1. ``models_dir`` override — if given and ``Path(models_dir)/name`` exists,
       load it (offline / user-supplied model directory).
    2. Bundled — ``sportsdataverse/nfl/models/name`` (EP/WP/CP path; unchanged).
    3. Cache — ``<cache_dir>/models/name`` (a previously downloaded model).
    4. Download — if ``name`` is in :data:`_MODEL_URLS`, fetch the URL into the
       cache directory (written atomically via a per-call ``.tmp`` sibling +
       :func:`os.replace`, so parallel workers never share a temp file) and
       load it.  Any download / IO failure is wrapped in
       :class:`FileNotFoundError` so offline callers that ``except
       FileNotFoundError`` still degrade gracefully.
    5. Otherwise raise :class:`FileNotFoundError`.

    Cached per process, unbounded, keyed on ``(name, models_dir)`` with ``models_dir``
    already a ``Path`` or ``None`` (:func:`_load_model` normalizes it).
    """
    # 1. Explicit override directory.
    if models_dir is not None:
        override = models_dir / name
        if override.exists():
            return _load_booster_from(override)

    # 2. Bundled (EP/WP/CP).
    bundled = _model_path(name)
    if bundled.exists():
        return _load_booster_from(bundled)

    # 3. Cache (previously downloaded), keyed by the release tag.
    cached = _model_cache_path(name)
    if cached.exists():
        return _load_booster_from(cached)

    # 4. Download-on-demand.
    if name in _MODEL_URLS:
        from sportsdataverse._codegen_runtime import _check_response
        from sportsdataverse.dl_utils import download
        from sportsdataverse.nfl.config import get_config

        cfg = get_config()
        url = _MODEL_URLS[name]
        dest = cached
        try:
            if cfg.verbose:
                print(f"Downloading {name} from the {_MODEL_TAG} release… (caching under {dest.parent})")
            resp = download(url, timeout=cfg.timeout, num_retries=5)
            _check_response(resp, url)  # a 403/5xx body cached as the model poisons every later load
            content = resp.content
            if not content:  # so would an empty 200
                raise ValueError(f"{url} answered HTTP {resp.status_code} with an empty body")
            _write_model_atomically(dest, content)
            return _load_booster_from(dest)
        except Exception as exc:
            raise FileNotFoundError(
                f"Could not obtain '{name}' (bundled absent, cache miss, download from {url} "
                f"failed: {exc}). Callers that catch FileNotFoundError will skip this model "
                f"and continue offline; otherwise check network access or pre-place the file "
                f"at {dest} or pass models_dir=."
            ) from exc

    # 5. Unknown model with no bundled/cached file and no download URL.
    raise FileNotFoundError(
        f"NFL model '{name}' not found (bundled: {bundled}, cache: {_model_cache_path(name)}). "
        f"It is not registered for download in _MODEL_URLS. Run the play_level training pipeline to "
        f"produce the bundled model files, or pass models_dir= pointing at a directory containing it."
    )


# Callers and tests reset / inspect the cache through the public-facing name.
_load_model.cache_clear = _load_model_cached.cache_clear  # type: ignore[attr-defined]
_load_model.cache_info = _load_model_cached.cache_info  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Feature engineering — mirrors nflfastR make_model_mutations()
# ---------------------------------------------------------------------------


def _warn_if_season_beyond_known_eras(df: pl.DataFrame) -> None:
    """Emit :class:`EraCoverageWarning` when ``season`` exceeds ``ERA_MAX_KNOWN_SEASON``.

    The era one-hots' last bin (``era4``: ``season > 2017``) is open-ended, so a
    later season is absorbed into it with no signal.  This is the one place
    that says so — every era-building feature helper (nflverse and ESPN paths)
    calls it.  Warns once per offending season: the ``warnings`` module
    de-duplicates on message text, and the season is in the message.
    """
    if "season" not in df.columns or df.height == 0:
        return
    # Every offending season warns, not just the max: a multi-season frame
    # (2026 + 2027) is scored entirely under era4, so BOTH need the review
    # signal.  warnings de-duplicates on message text and the season is in
    # the message, so one warning per distinct season survives.
    seasons = df.get_column("season").cast(pl.Int64, strict=False).drop_nulls().unique().sort()
    offending = seasons.filter(seasons > ERA_MAX_KNOWN_SEASON)
    for season in offending:
        warnings.warn(
            f"season {season} is beyond ERA_MAX_KNOWN_SEASON={ERA_MAX_KNOWN_SEASON}, the last season the NFL "
            "era bins (ERA_SEASON_CUTS) and the kickoff-touchback substitution were validated for; its plays are "
            "scored under the last era (era4, season > 2017). Review the season for rule changes (a new era needs "
            "an explicit dummy and a retrain), then bump ERA_MAX_KNOWN_SEASON in sportsdataverse.nfl.model_vars. "
            "Silence deliberately with warnings.filterwarnings('ignore', category=EraCoverageWarning).",
            EraCoverageWarning,
            stacklevel=3,
        )


#: The roof assumed when a frame carries none (ESPN's summary never does) or a game's
#: roof is null: the most common NFL venue, and a state the models were trained on.
_DEFAULT_ROOF = "outdoors"


def _roof_one_hots(roof: pl.Expr, *, nflfastr: bool = False) -> dict[str, pl.Expr]:
    """``retractable`` / ``dome`` / ``outdoors`` exactly as each bundled model was trained.

    ``nflfastr=True`` is the EP booster's mapping, nflfastR's ``model_roof``: ``open``,
    ``closed`` and a null roof are retractable, ``dome`` is a dome, everything else is
    outdoors. nfl-data trains EP on it since the 2026-10 refit (nfl-data#84).

    The default is the mapping CP, xYAC and ``decision_models`` xpass were trained on
    (nfl-data ``make_model_mutations`` before that refit): ``dome`` and ``closed`` roofs
    are domes, every other roof (``outdoors``, ``open``) is outdoors, and ``retractable``
    is 1 only for the literal value ``"retractable"``, which nflverse never ships -- none
    of those boosters splits on it. A null roof takes :data:`_DEFAULT_ROOF`. Move a model
    to ``nflfastr=True`` only with an artifact retrained on that mapping.
    """
    if nflfastr:
        retractable = roof.is_null() | roof.is_in(["open", "closed", "retractable"])
        dome = (roof == "dome").fill_null(False)
        return {
            "retractable": retractable.cast(pl.Int32).alias("retractable"),
            "dome": dome.cast(pl.Int32).alias("dome"),
            "outdoors": ((dome == False) & (retractable == False)).cast(pl.Int32).alias("outdoors"),  # noqa: E712
        }
    roof = roof.fill_null(_DEFAULT_ROOF)
    dome = roof.is_in(["dome", "closed"])
    retractable = roof == "retractable"
    return {
        "retractable": retractable.cast(pl.Int32).alias("retractable"),
        "dome": dome.cast(pl.Int32).alias("dome"),
        "outdoors": ((dome == False) & (retractable == False)).cast(pl.Int32).alias("outdoors"),  # noqa: E712
    }


def _roof_expr(df: pl.DataFrame, roof_col: str = "roof") -> pl.Expr:
    # An absent column takes the default under either mapping; a null value is nflfastR's NA.
    return pl.col(roof_col) if roof_col in df.columns else pl.lit(_DEFAULT_ROOF, dtype=pl.Utf8)


def _make_model_mutations(df: pl.DataFrame) -> pl.DataFrame:
    """Add era/roof/down one-hots and the ``home`` indicator.

    Matches the R ``make_model_mutations()`` in nflfastR: era bins, down
    dummies, home indicator from ``posteam == home_team``, and nflfastR's roof
    one-hots, which the EP booster is trained on
    (:func:`_roof_one_hots` with ``nflfastr=True``).  Warns
    (:class:`EraCoverageWarning`) when a season lies beyond
    ``ERA_MAX_KNOWN_SEASON`` instead of absorbing it into ``era4`` silently.
    """
    _warn_if_season_beyond_known_eras(df)
    df = df.with_columns(
        # Era flags
        pl.when(pl.col("season") <= _ERA_CUT0).then(1).otherwise(0).alias("era0"),
        pl.when((pl.col("season") > _ERA_CUT0) & (pl.col("season") <= _ERA_CUT1)).then(1).otherwise(0).alias("era1"),
        pl.when((pl.col("season") > _ERA_CUT1) & (pl.col("season") <= _ERA_CUT2)).then(1).otherwise(0).alias("era2"),
        pl.when((pl.col("season") > _ERA_CUT2) & (pl.col("season") <= _ERA_CUT3)).then(1).otherwise(0).alias("era3"),
        pl.when(pl.col("season") > _ERA_CUT3).then(1).otherwise(0).alias("era4"),
        # Down dummies
        pl.when(pl.col("down") == 1).then(1).otherwise(0).alias("down1"),
        pl.when(pl.col("down") == 2).then(1).otherwise(0).alias("down2"),
        pl.when(pl.col("down") == 3).then(1).otherwise(0).alias("down3"),
        pl.when(pl.col("down") == 4).then(1).otherwise(0).alias("down4"),
        # Home indicator
        pl.when(pl.col("posteam") == pl.col("home_team")).then(1).otherwise(0).alias("home"),
    )

    return df.with_columns(*_roof_one_hots(_roof_expr(df), nflfastr=True).values())


def _add_wp_aux(df: pl.DataFrame) -> pl.DataFrame:
    """Add WP derived features: elapsed_share, spread_time, Diff_Time_Ratio.

    Requires ``game_seconds_remaining`` and ``score_differential``.
    ``spread_line`` is used for ``spread_time``; if absent or null,
    ``spread_time`` is set to 0 and the WP-naive model should be used instead.
    """
    # receive_2h_ko: mirrors nflfastR helper_add_ep_wp.R — within a game, 1 when
    # the play is in the 1st half and the posteam is the team that received the
    # 2nd-half kickoff (i.e. the opening defense = first non-null defteam of the
    # game). Derived only when absent; the ESPN adapter (_espn_wp_features)
    # precomputes its own, so we never override an existing column.
    if "receive_2h_ko" not in df.columns:
        df = df.with_columns(
            pl.when(
                (pl.col("qtr") <= 2) & (pl.col("posteam") == pl.col("defteam").drop_nulls().first().over("game_id"))
            )
            .then(1)
            .otherwise(0)
            .alias("receive_2h_ko"),
        )

    # Cast spread_line to Float64 so negation works even when all values are null
    # (polars 1.x raises on neg for dtype Null without the cast).
    _spread = pl.col("spread_line").cast(pl.Float64) if "spread_line" in df.columns else pl.lit(0.0)
    df = df.with_columns(
        pl.when(pl.col("posteam") == pl.col("home_team")).then(_spread).otherwise(-_spread).alias("posteam_spread"),
        ((3600 - pl.col("game_seconds_remaining")) / 3600).clip(0.0, 1.0).alias("elapsed_share"),
    )

    df = df.with_columns(
        (pl.col("posteam_spread") * ((SPREAD_TIME_DECAY_EXPONENT * pl.col("elapsed_share")).exp())).alias(
            "spread_time"
        ),
        (pl.col("score_differential") / ((SPREAD_TIME_DECAY_EXPONENT * pl.col("elapsed_share")).exp())).alias(
            "Diff_Time_Ratio"
        ),
    )

    # When spread_line is null, spread_time = 0 (use wp_naive model)
    if "spread_line" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("spread_line").is_null())
            .then(pl.lit(0.0))
            .otherwise(pl.col("spread_time"))
            .alias("spread_time"),
        )

    return df


# ---------------------------------------------------------------------------
# CP feature engineering — mirrors nflfastR helper_add_cp_cpoe.R
# ---------------------------------------------------------------------------


def _make_cp_mutations(df: pl.DataFrame) -> pl.DataFrame:
    """Add CP-specific derived columns to a nflverse-format DataFrame.

    Computes the three derived features that aren't direct column copies:
    - ``air_is_zero`` — air_yards == 0
    - ``distance_to_sticks`` — air_yards - ydstogo (nflfastR sign; the models
      were trained on this orientation — see play_level features.py)
    - Era flags era2..4 (era0/era1 are intentionally excluded from CP)
    - ``home`` indicator (if not already present)
    - Roof one-hots (identical to :func:`_make_model_mutations`)
    - ``pass_middle`` — ``pass_location == "middle"`` coerced to int

    Warns (:class:`EraCoverageWarning`) when a season lies beyond
    ``ERA_MAX_KNOWN_SEASON`` instead of absorbing it into ``era4`` silently.
    """
    _warn_if_season_beyond_known_eras(df)
    df = df.with_columns(
        pl.when(pl.col("air_yards") == 0).then(1).otherwise(0).alias("air_is_zero"),
        (pl.col("air_yards") - pl.col("ydstogo")).alias("distance_to_sticks"),
        pl.when((pl.col("season") > _ERA_CUT1) & (pl.col("season") <= _ERA_CUT2)).then(1).otherwise(0).alias("era2"),
        pl.when((pl.col("season") > _ERA_CUT2) & (pl.col("season") <= _ERA_CUT3)).then(1).otherwise(0).alias("era3"),
        pl.when(pl.col("season") > _ERA_CUT3).then(1).otherwise(0).alias("era4"),
    )
    if "home" not in df.columns:
        df = df.with_columns(
            pl.when(pl.col("posteam") == pl.col("home_team")).then(1).otherwise(0).alias("home"),
        )
    if "pass_middle" not in df.columns and "pass_location" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("pass_location") == "middle").then(1).otherwise(0).alias("pass_middle"),
        )
    elif "pass_middle" not in df.columns:
        df = df.with_columns(pl.lit(0).alias("pass_middle"))

    if "qb_hit" not in df.columns:
        df = df.with_columns(pl.lit(0).alias("qb_hit"))
    else:
        df = df.with_columns(pl.col("qb_hit").cast(pl.Int8))

    df = df.with_columns(*_roof_one_hots(_roof_expr(df)).values())

    df = df.with_columns(
        pl.when(pl.col("down") == 1).then(1).otherwise(0).alias("down1"),
        pl.when(pl.col("down") == 2).then(1).otherwise(0).alias("down2"),
        pl.when(pl.col("down") == 3).then(1).otherwise(0).alias("down3"),
        pl.when(pl.col("down") == 4).then(1).otherwise(0).alias("down4"),
    )
    return df


# ---------------------------------------------------------------------------
# ESPN-format adapters — identical mutations to the nflverse path
# ---------------------------------------------------------------------------
# Both _espn_ep_features and _espn_wp_features produce the same (N, K)
# float32 arrays that _make_model_mutations / _add_wp_aux produce for
# nflverse-format DataFrames.  The only difference is column naming:
#   nflverse:  "half_seconds_remaining", "yardline_100", "down", ...
#   ESPN:      "start.TimeSecsRem", "start.yardsToEndzone", "start.down", ...
# Both feed the identical model files (ep_model.ubj / wp_spread.ubj /
# wp_naive.ubj), so a fix to the feature engineering in one path must be
# mirrored in the other.
#
# Roof: the feature builders read a game-level ``roof`` column (NFLPlayProcess
# derives one); without it every play takes _DEFAULT_ROOF (see _roof_one_hots).


def _espn_ep_features(
    play_df: pl.DataFrame,
    *,
    half_sec_col: str = "start.TimeSecsRem",
    yardline_col: str = "start.yardsToEndzone",
    home_col: str = "start.is_home",
    ydstogo_col: str = "start.distance",
    down1_col: str = "down_1",
    down2_col: str = "down_2",
    down3_col: str = "down_3",
    down4_col: str = "down_4",
    pos_timeouts_col: str = "start.posTeamTimeouts",
    def_timeouts_col: str = "start.defPosTeamTimeouts",
    roof_col: str = "roof",
) -> np.ndarray:
    """Build the 18-feature EP matrix (nflfastR format) from ESPN play data.

    Produces the same ``(N, 18)`` float32 feature array as the nflverse path
    in :func:`calculate_expected_points`, using ESPN ``start.*`` / ``end.*``
    column conventions.  Era bins and down one-hots are computed identically
    to :func:`_make_model_mutations`.

    Pass as-is to ``DMatrix(X, feature_names=EP_FEATURES)`` then
    ``_load_model("ep_model.ubj").predict(dmat)``.

    Args:
        play_df: ESPN-format play DataFrame (from ``NFLPlayProcess``).
        half_sec_col: Column for half seconds remaining.
        yardline_col: Column for yards to end zone.  Use
            ``"start.yardsToEndzone.touchback"`` for the kickoff-touchback
            variant.
        home_col: Boolean column indicating pos team is home.
        ydstogo_col: Column for yards to go.  Use ``"distance"`` (top-level
            kickoff override) for the touchback variant.
        down1_col … down4_col: Boolean down-indicator columns.  Use
            ``"down_1_end"`` … ``"down_4_end"`` for the end-of-play variant.
        pos_timeouts_col: Possessing-team timeouts remaining.
        def_timeouts_col: Defending-team timeouts remaining.
        roof_col: Game roof (``outdoors`` / ``dome`` / ``closed`` / ``open``), mapped
            the nflfastR way; :data:`_DEFAULT_ROOF` when the column is absent.

    Returns:
        ``(N, 18)`` float32 ndarray in :data:`EP_FEATURES` column order.
    """
    _warn_if_season_beyond_known_eras(play_df)
    df = play_df.with_columns(
        pl.when(pl.col("season") <= _ERA_CUT0).then(1).otherwise(0).alias("_era0"),
        pl.when((pl.col("season") > _ERA_CUT0) & (pl.col("season") <= _ERA_CUT1)).then(1).otherwise(0).alias("_era1"),
        pl.when((pl.col("season") > _ERA_CUT1) & (pl.col("season") <= _ERA_CUT2)).then(1).otherwise(0).alias("_era2"),
        pl.when((pl.col("season") > _ERA_CUT2) & (pl.col("season") <= _ERA_CUT3)).then(1).otherwise(0).alias("_era3"),
        pl.when(pl.col("season") > _ERA_CUT3).then(1).otherwise(0).alias("_era4"),
    )
    roof = _roof_one_hots(_roof_expr(play_df, roof_col), nflfastr=True)
    return (
        df.select(
            pl.col(half_sec_col).alias("half_seconds_remaining"),
            pl.col(yardline_col).alias("yardline_100"),
            pl.col(home_col).cast(pl.Int8).alias("home"),
            roof["retractable"],
            roof["dome"],
            roof["outdoors"],
            pl.col(ydstogo_col).alias("ydstogo"),
            pl.col("_era0").alias("era0"),
            pl.col("_era1").alias("era1"),
            pl.col("_era2").alias("era2"),
            pl.col("_era3").alias("era3"),
            pl.col("_era4").alias("era4"),
            pl.col(down1_col).cast(pl.Int8).alias("down1"),
            pl.col(down2_col).cast(pl.Int8).alias("down2"),
            pl.col(down3_col).cast(pl.Int8).alias("down3"),
            pl.col(down4_col).cast(pl.Int8).alias("down4"),
            pl.col(pos_timeouts_col).alias("posteam_timeouts_remaining"),
            pl.col(def_timeouts_col).alias("defteam_timeouts_remaining"),
        )
        .to_numpy(allow_copy=True)
        .astype(np.float32)
    )


def _espn_wp_features(
    play_df: pl.DataFrame,
    *,
    receive_ko_col: str = "start.pos_team_receives_2H_kickoff",
    spread_time_col: str = "start.spread_time",
    home_col: str = "start.is_home",
    half_sec_col: str = "start.TimeSecsRem",
    game_sec_col: str = "start.adj_TimeSecsRem",
    score_diff_col: str = "pos_score_diff_start",
    down_col: str = "start.down",
    ydstogo_col: str = "start.distance",
    yardline_col: str = "start.yardsToEndzone",
    pos_timeouts_col: str = "start.posTeamTimeouts",
    def_timeouts_col: str = "start.defPosTeamTimeouts",
    include_spread: bool = True,
) -> np.ndarray:
    """Build the WP feature matrix (nflfastR format) from ESPN play data.

    Mirrors :func:`_add_wp_aux` feature engineering:

    - ``elapsed_share = clip((3600 - game_seconds_remaining) / 3600, 0, 1)``
    - ``Diff_Time_Ratio = score_differential / exp(-4 * elapsed_share)``

    ``spread_time`` must already be computed by ``__add_spread_time()``
    (which applies the same ``spread * exp(-4 * elapsed_share)`` formula) and
    referenced via *spread_time_col*.

    Args:
        play_df: ESPN-format play DataFrame.
        receive_ko_col: Boolean receives-2H-kickoff column.
        spread_time_col: Pre-computed spread × time-decay column.
        home_col: Boolean home-team indicator.
        half_sec_col: Half seconds remaining.
        game_sec_col: Full-game (adjusted) seconds remaining.
        score_diff_col: Raw score differential (pos team minus def team).
        down_col: Integer down (1–4).
        ydstogo_col: Yards to go.
        yardline_col: Yards to end zone.  Use
            ``"start.yardsToEndzone.touchback"`` for the kickoff-touchback
            variant.
        pos_timeouts_col / def_timeouts_col: Timeout counts.
        include_spread: ``True`` → ``(N, 12)`` in :data:`WP_SPREAD_FEATURES`
            order; ``False`` → ``(N, 11)`` in :data:`WP_NAIVE_FEATURES` order.

    Returns:
        float32 ndarray in the requested WP feature order.
    """
    df = play_df.with_columns(
        ((3600.0 - pl.col(game_sec_col)) / 3600.0).clip(0.0, 1.0).alias("_elapsed"),
    ).with_columns(
        (pl.col(score_diff_col) / ((SPREAD_TIME_DECAY_EXPONENT * pl.col("_elapsed")).exp())).alias("_dtr"),
    )
    exprs = [pl.col(receive_ko_col).cast(pl.Int8).alias("receive_2h_ko")]
    if include_spread:
        exprs.append(pl.col(spread_time_col).alias("spread_time"))
    exprs.extend(
        [
            pl.col(home_col).cast(pl.Int8).alias("home"),
            pl.col(half_sec_col).alias("half_seconds_remaining"),
            pl.col(game_sec_col).alias("game_seconds_remaining"),
            pl.col("_dtr").alias("Diff_Time_Ratio"),
            pl.col(score_diff_col).alias("score_differential"),
            pl.col(down_col).alias("down"),
            pl.col(ydstogo_col).alias("ydstogo"),
            pl.col(yardline_col).alias("yardline_100"),
            pl.col(pos_timeouts_col).alias("posteam_timeouts_remaining"),
            pl.col(def_timeouts_col).alias("defteam_timeouts_remaining"),
        ]
    )
    return df.select(exprs).to_numpy(allow_copy=True).astype(np.float32)


# ---------------------------------------------------------------------------
# ESPN-format adapters — CP and XYAC
# ---------------------------------------------------------------------------
# Both _espn_cp_features and _espn_xyac_features produce the same (N, K)
# float32 arrays as the nflverse path via _make_cp_mutations, roof one-hots
# included (read from ``roof``; _DEFAULT_ROOF when the frame has none).


def _espn_cp_features(
    play_df: pl.DataFrame,
    *,
    air_yards_col: str = "air_yards",
    yardline_col: str = "start.yardsToEndzone",
    ydstogo_col: str = "start.distance",
    down1_col: str = "down_1",
    down2_col: str = "down_2",
    down3_col: str = "down_3",
    down4_col: str = "down_4",
    pass_middle_col: str | None = None,
    qb_hit_col: str | None = None,
    home_col: str = "start.is_home",
    roof_col: str = "roof",
) -> np.ndarray:
    """Build the 18-feature CP matrix (nflfastR format) from ESPN play data.

    Mirrors :func:`_make_cp_mutations` feature engineering using ESPN column
    conventions.  Produces a ``(N, 18)`` float32 array in :data:`CP_FEATURES`
    column order suitable for ``DMatrix(X, feature_names=CP_FEATURES)`` then
    ``_load_model("cp_model.ubj").predict(dmat)``.

    Intended for pass plays only — filter to ``air_yards`` not-null before
    calling this function.

    Args:
        play_df: ESPN-format play DataFrame (pass plays only).
        air_yards_col: Air yards column.
        yardline_col: Yards to end zone.
        ydstogo_col: Yards to go.
        down1_col … down4_col: Boolean down-indicator columns.
        pass_middle_col: Boolean/int column for middle-of-field pass location.
            When ``None`` or not present, defaults to 0.
        qb_hit_col: Boolean/int QB-hit indicator column.  When ``None`` or
            not present, defaults to 0.
        home_col: Boolean home-team indicator.
        roof_col: Game roof; :data:`_DEFAULT_ROOF` when the column is absent.

    Returns:
        ``(N, 18)`` float32 ndarray in :data:`CP_FEATURES` column order.
    """
    df = play_df.with_columns(
        pl.when(pl.col(air_yards_col) == 0).then(1).otherwise(0).alias("_air_is_zero"),
        (pl.col(air_yards_col) - pl.col(ydstogo_col)).alias("_distance_to_sticks"),
        pl.when((pl.col("season") > _ERA_CUT1) & (pl.col("season") <= _ERA_CUT2)).then(1).otherwise(0).alias("_era2"),
        pl.when((pl.col("season") > _ERA_CUT2) & (pl.col("season") <= _ERA_CUT3)).then(1).otherwise(0).alias("_era3"),
        pl.when(pl.col("season") > _ERA_CUT3).then(1).otherwise(0).alias("_era4"),
    )
    pass_mid = (
        pl.col(pass_middle_col).cast(pl.Int8)
        if pass_middle_col is not None and pass_middle_col in play_df.columns
        else pl.lit(0)
    )
    qb_hit = pl.col(qb_hit_col).cast(pl.Int8) if qb_hit_col is not None and qb_hit_col in play_df.columns else pl.lit(0)
    roof = _roof_one_hots(_roof_expr(play_df, roof_col))
    return (
        df.select(
            pl.col(air_yards_col).alias("air_yards"),
            pl.col(yardline_col).alias("yardline_100"),
            pl.col(ydstogo_col).alias("ydstogo"),
            pl.col(down1_col).cast(pl.Int8).alias("down1"),
            pl.col(down2_col).cast(pl.Int8).alias("down2"),
            pl.col(down3_col).cast(pl.Int8).alias("down3"),
            pl.col(down4_col).cast(pl.Int8).alias("down4"),
            pl.col("_air_is_zero").alias("air_is_zero"),
            pass_mid.alias("pass_middle"),
            pl.col("_era2").alias("era2"),
            pl.col("_era3").alias("era3"),
            pl.col("_era4").alias("era4"),
            qb_hit.alias("qb_hit"),
            pl.col(home_col).cast(pl.Int8).alias("home"),
            roof["outdoors"],
            roof["retractable"],
            roof["dome"],
            pl.col("_distance_to_sticks").alias("distance_to_sticks"),
        )
        .to_numpy(allow_copy=True)
        .astype(np.float32)
    )


def _espn_xyac_features(
    play_df: pl.DataFrame,
    *,
    air_yards_col: str = "air_yards",
    yardline_col: str = "start.yardsToEndzone",
    ydstogo_col: str = "start.distance",
    down1_col: str = "down_1",
    down2_col: str = "down_2",
    down3_col: str = "down_3",
    down4_col: str = "down_4",
    home_col: str = "start.is_home",
    qb_hit_col: str | None = None,
    pass_middle_col: str | None = None,
    roof_col: str = "roof",
) -> np.ndarray:
    """Build the 19-feature XYAC matrix (nflfastR format) from ESPN play data.

    Mirrors :data:`XYAC_FEATURES` column order — the input feature vector to the
    single ``multi:softprob`` xYAC model (``num_class=76``).  Unlike the EP / WP
    / CP adapters this matrix carries NO ``cp`` / ``ep`` columns; the model is a
    pure YAC-distribution predictor.  ``distance_to_goal = yardline_100 -
    air_yards`` and ``distance_to_sticks = air_yards - ydstogo``.

    Intended for pass plays only — filter to ``air_yards`` not-null first.

    Args:
        play_df: ESPN-format pass-play DataFrame.
        air_yards_col: Air yards column.
        yardline_col: Yards to end zone.
        ydstogo_col: Yards to go.
        down1_col … down4_col: Boolean down-indicator columns.
        home_col: Boolean home-team indicator.
        qb_hit_col: QB-hit indicator column.  Defaults to 0 when absent.
        pass_middle_col: Middle-field pass column.  Defaults to 0 when absent.
        roof_col: Game roof; :data:`_DEFAULT_ROOF` when the column is absent.

    Returns:
        ``(N, 19)`` float32 ndarray in :data:`XYAC_FEATURES` column order.
    """
    df = play_df.with_columns(
        pl.when(pl.col(air_yards_col) == 0).then(1).otherwise(0).alias("_air_is_zero"),
        (pl.col(yardline_col) - pl.col(air_yards_col)).alias("_distance_to_goal"),
        (pl.col(air_yards_col) - pl.col(ydstogo_col)).alias("_distance_to_sticks"),
        pl.when((pl.col("season") > _ERA_CUT1) & (pl.col("season") <= _ERA_CUT2)).then(1).otherwise(0).alias("_era2"),
        pl.when((pl.col("season") > _ERA_CUT2) & (pl.col("season") <= _ERA_CUT3)).then(1).otherwise(0).alias("_era3"),
        pl.when(pl.col("season") > _ERA_CUT3).then(1).otherwise(0).alias("_era4"),
    )
    pass_mid = (
        pl.col(pass_middle_col).cast(pl.Int8)
        if pass_middle_col is not None and pass_middle_col in play_df.columns
        else pl.lit(0)
    )
    qb_hit = pl.col(qb_hit_col).cast(pl.Int8) if qb_hit_col is not None and qb_hit_col in play_df.columns else pl.lit(0)
    roof = _roof_one_hots(_roof_expr(play_df, roof_col))
    return (
        df.select(
            pl.col(air_yards_col).alias("air_yards"),
            pl.col(yardline_col).alias("yardline_100"),
            pl.col(ydstogo_col).alias("ydstogo"),
            pl.col("_distance_to_goal").alias("distance_to_goal"),
            pl.col(down1_col).cast(pl.Int8).alias("down1"),
            pl.col(down2_col).cast(pl.Int8).alias("down2"),
            pl.col(down3_col).cast(pl.Int8).alias("down3"),
            pl.col(down4_col).cast(pl.Int8).alias("down4"),
            pl.col("_air_is_zero").alias("air_is_zero"),
            pass_mid.alias("pass_middle"),
            pl.col("_era2").alias("era2"),
            pl.col("_era3").alias("era3"),
            pl.col("_era4").alias("era4"),
            qb_hit.alias("qb_hit"),
            pl.col(home_col).cast(pl.Int8).alias("home"),
            roof["outdoors"],
            roof["retractable"],
            roof["dome"],
            pl.col("_distance_to_sticks").alias("distance_to_sticks"),
        )
        .to_numpy(allow_copy=True)
        .astype(np.float32)
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def calculate_expected_points(
    pbp_data: pl.DataFrame,
    *,
    ep_point_values: Union[np.ndarray, None] = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Compute expected points for provided plays.

    Mirrors nflfastR's ``calculate_expected_points()``.  Drops and recomputes
    any existing ``ep`` / ``*_prob`` columns so the output is always fresh.

    Args:
        pbp_data: Play-by-play DataFrame with nflverse columns.  Required:
            ``season``, ``posteam``, ``home_team``, ``roof``,
            ``half_seconds_remaining``, ``yardline_100``, ``down``,
            ``ydstogo``, ``posteam_timeouts_remaining``,
            ``defteam_timeouts_remaining``.
        ep_point_values: Optional 7-class point vector (class order
            ``td, opp_td, fg, opp_fg, safety, opp_safety, no_score``) used to
            collapse the class probabilities into ``ep``.  ``None`` (default)
            is the NFL vector ``model_vars._EP_POINT_VALUES``; the
            spring-football port passes its league's vector.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        DataFrame with the original columns plus:
        ``td_prob``, ``opp_td_prob``, ``fg_prob``, ``opp_fg_prob``,
        ``safety_prob``, ``opp_safety_prob``, ``no_score_prob``, and ``ep``
        (expected points, clipped to [-10, 10]).

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import calculate_expected_points

            pbp = load_nfl_pbp([2023])
            pbp_ep = calculate_expected_points(pbp)
            print(pbp_ep.select("ep").head())
    """
    from xgboost import DMatrix

    # Drop stale columns
    drop = ["ep"] + _EP_CLASS_NAMES
    df = pbp_data.drop([c for c in drop if c in pbp_data.columns])

    df = _make_model_mutations(df)

    X = df.select(EP_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
    dmat = DMatrix(X, feature_names=EP_FEATURES)

    probs = _load_model("ep_model.ubj").predict(dmat)
    if probs.ndim == 1:
        probs = probs.reshape(-1, 7)

    point_values = _EP_POINT_VALUES if ep_point_values is None else np.asarray(ep_point_values, dtype=np.float64)
    if point_values.shape != _EP_POINT_VALUES.shape:
        raise ValueError(f"ep_point_values must have shape {_EP_POINT_VALUES.shape}, got {point_values.shape}")
    ep = np.clip(probs @ point_values, -10.0, 10.0)

    prob_frame = pl.DataFrame(
        {name: pl.Series(name, probs[:, i], dtype=pl.Float64) for i, name in enumerate(_EP_CLASS_NAMES)}
    ).with_columns(ep=pl.Series("ep", ep, dtype=pl.Float64))

    result = pl.concat([df, prob_frame], how="horizontal")

    if return_as_pandas:
        return result.to_pandas()
    return result


def calculate_win_probability(
    pbp_data: pl.DataFrame,
    *,
    overtime: bool = True,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Compute win probability for provided plays.

    Mirrors nflfastR's ``calculate_win_probability()``.  Uses the
    spread-adjusted model (``wp_spread.ubj``) when ``spread_line`` is
    non-null, and falls back to the naive model (``wp_naive.ubj``) for plays
    with a missing spread line.  Drops and recomputes any existing ``wp`` /
    ``vegas_wp`` columns.

    Overtime rows (``qtr > 4``) are valued by nflfastR's overtime model, as a snap
    (:func:`sportsdataverse.nfl._ot_wp.ot_calculator_win_probability`). Their possession
    number (1, 2, or 3 for later possessions) is read from an ``ot_possession`` column, or
    derived from ``game_id`` and ``drive`` (``fixed_drive`` when present, as nflfastR's
    calculator does). An overtime snap (a row with a down and a team with the ball) without
    one gets null and a ``RuntimeWarning``; other overtime rows (timeouts, end of period) get
    null without a warning. ``season_type`` (``"REG"`` / ``"POST"``, else read from the week in
    ``game_id``) and ``roof`` are optional.

    Args:
        pbp_data: Play-by-play DataFrame.  Required: all EP columns plus
            ``score_differential``, ``game_seconds_remaining``,
            ``spread_line``, ``receive_2h_ko``; overtime rows also need ``season``.
        overtime: When ``True`` (the default), value ``qtr > 4`` rows with the
            overtime model, as nflfastR 7.0 does. ``False`` scores every row
            with the regulation boosters (the behavior before nflfastR 7.0).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        DataFrame with the original columns plus:
        ``wp`` (naive WP) and ``vegas_wp`` (spread-adjusted WP).

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import calculate_win_probability

            pbp = load_nfl_pbp([2023])
            pbp_wp = calculate_win_probability(pbp)
            print(pbp_wp.select("wp", "vegas_wp").head())
    """
    from xgboost import DMatrix

    df = pbp_data.drop([c for c in ("wp", "vegas_wp") if c in pbp_data.columns])

    if "home" not in df.columns:
        df = _make_model_mutations(df)

    df = _add_wp_aux(df)

    # --- WP naive ---
    X_naive = df.select(WP_NAIVE_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
    dmat_naive = DMatrix(X_naive, feature_names=WP_NAIVE_FEATURES)
    wp_naive = _load_model("wp_naive.ubj").predict(dmat_naive)

    # --- WP spread (or naive fallback per-row when spread_line is null) ---
    X_spread = df.select(WP_SPREAD_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
    dmat_spread = DMatrix(X_spread, feature_names=WP_SPREAD_FEATURES)
    wp_spread = _load_model("wp_spread.ubj").predict(dmat_spread)

    if "spread_line" in df.columns:
        # Where spread_line is null, fall back to naive wp for vegas_wp
        has_spread = df["spread_line"].is_not_null().to_numpy()
        vegas_wp = np.where(has_spread, wp_spread, wp_naive)
    else:
        vegas_wp = wp_naive

    # NOTE: wp_naive is NOT gated to null-spread_line rows even though
    # vegas_wp already handles the spread/naive merge.  The `wp` column
    # intentionally exposes the naive model output for *every* row so
    # callers can compare naive vs spread-adjusted WP side-by-side
    # (mirroring nflfastR's calculate_win_probability which always
    # emits both).  Gating the predict to null-spread rows would silently
    # drop `wp` for all spread rows and break that contract.
    wp = np.asarray(wp_naive, dtype=np.float64)
    vegas_wp = np.asarray(vegas_wp, dtype=np.float64)
    ot = _ot_wp.ot_calculator_win_probability(df) if overtime else None
    if ot is not None:  # overtime has its own rule-aware model
        rows, ot_wp, ot_vegas = ot
        wp[rows], vegas_wp[rows] = ot_wp, ot_vegas
    result = df.with_columns(
        wp=pl.Series("wp", wp, dtype=pl.Float64).fill_nan(None),
        vegas_wp=pl.Series("vegas_wp", vegas_wp, dtype=pl.Float64).fill_nan(None),
    )

    if return_as_pandas:
        return result.to_pandas()
    return result


# ---------------------------------------------------------------------------
# CP / CPOE public API
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Overtime WP — nflfastR's rule-aware overtime model (helper_add_ot_wp.R)
# ---------------------------------------------------------------------------


def _apply_ot_wp_overlay(df: pl.DataFrame, *, league: str = "nfl") -> pl.DataFrame:
    """Replace ``wp`` / ``vegas_wp`` on overtime rows with nflfastR's overtime model.

    nflfastR never scores overtime (``qtr > 4``) with the regulation WP models.
    ``add_wp_variables`` values those rows with a separate rule-aware model
    (``helper_add_ot_wp.R``, nflfastR #644), ported in :mod:`sportsdataverse.nfl._ot_wp`:
    a drive model predicts how the current drive ends and how long it takes, and a
    dynamic program values the possessions that follow under the game's overtime rule:

    * sudden death (regular season through 2011, postseason through 2009),
    * modified sudden death (regular season 2012-2024, postseason 2010-2021),
    * both teams possess (postseason from 2022, regular season from 2025),

    with the 10-minute regular-season period from 2017 and postseason periods that
    repeat until there is a winner.  ``wp`` ignores the spread and ``vegas_wp`` uses it.
    Kickoffs are valued as the receiving team's first snap and tries by their make
    probability.  On live nflverse pbp the port reproduces the published overtime
    ``wp`` / ``vegas_wp`` to within 1e-6 (28 games from 2010-2025 in
    ``tests/nfl/test_nfl_ot_wp.py``); nflverse's 1999-2000 releases predate the model.

    Overtime rows with no state to value (no team with the ball or no possession
    number: timeouts, end of period) get null, which :func:`_derive_wpa` fills from
    the next play as nflfastR does.  Rows outside overtime are untouched; a frame with
    no ``qtr > 4`` rows is returned unchanged.  A frame missing a model input
    (:data:`~sportsdataverse.nfl._ot_wp.OT_REQUIRED_COLUMNS` or a drive column) gets
    null overtime ``wp`` / ``vegas_wp`` with a ``RuntimeWarning``, never a silent
    regulation-model value.

    **Spring football is gated off.**  For ``league`` other than ``"nfl"``
    (``"xfl"`` / ``"ufl"`` / ``"cfl"`` from ``enrich_spring_football_pbp``) overtime is
    a shootout of untimed conversion attempts (``rules/xfl.yaml``
    ``xfl-2020-overtime-five-round-shootout``), so no NFL model applies: ``wp`` /
    ``vegas_wp`` are set to null on ``qtr > 4`` rows.

    Args:
        df: nflverse-shape frame carrying ``wp`` / ``vegas_wp`` (as produced by
            :func:`calculate_win_probability`) and the inputs of
            :func:`sportsdataverse.nfl._ot_wp.ot_win_probability`.
        league: ``"nfl"`` (default) applies the NFL model; anything else nulls
            overtime WP (see above).

    Returns:
        The frame with ``wp`` / ``vegas_wp`` replaced on ``qtr > 4`` rows.
    """
    if "qtr" not in df.columns:
        return df
    # R: qtr > 4 is NA for a NaN quarter, which which() drops
    is_ot = (pl.col("qtr").cast(pl.Float64).fill_nan(None) > 4).fill_null(False)
    n_ot = int(df.select(is_ot.sum()).item() or 0)
    if n_ot == 0:
        return df

    wp_cols = [c for c in ("wp", "vegas_wp") if c in df.columns]
    missing = _ot_wp.missing_ot_inputs(df) if league == "nfl" else []
    if missing:
        _ot_wp.warn_missing(missing, n_ot)
    if league != "nfl" or missing:
        return df.with_columns([pl.when(is_ot).then(None).otherwise(pl.col(c)).alias(c) for c in wp_cols])

    wp, vegas_wp = _ot_wp.ot_win_probability(df)
    values = {"wp": wp, "vegas_wp": vegas_wp}
    return df.with_columns(
        [
            pl.when(is_ot).then(pl.Series(c, values[c], dtype=pl.Float64).fill_nan(None)).otherwise(pl.col(c)).alias(c)
            for c in wp_cols
        ]
    )


#: The columns :func:`_apply_try_kickoff_wp_overlay` needs on top of the WP model inputs.
_TRY_KICKOFF_WP_COLUMNS: tuple[str, ...] = ("qtr", "season", "posteam", "home_team", "away_team")


def _try_scenario(rows: pl.DataFrame, points: Union[float, pl.Series]) -> pl.DataFrame:
    """The other team's first snap after each try scores ``points`` (``pat_data`` / ``pat_scored()`` of nflfastR).

    The teams swap: the other team has the ball, 1st and 10 at the season's typical start after a
    kickoff (``wp_kickoff_start()``), at the same clock, with the timeouts and the score seen from its
    side. ``receive_2h_ko`` flips in the first half; ``home`` flips and an unknown ``home`` stays
    unknown (R's ``fcase()``). The spread side, ``Diff_Time_Ratio`` and the clock features are
    recomputed from these columns by :func:`calculate_win_probability`.
    """
    home_has_ball = pl.col("home_team") == pl.col("posteam")
    first_half = pl.col("qtr") <= 2
    return rows.with_columns(
        posteam=pl.when(pl.col("posteam").is_null() | pl.col("home_team").is_null())
        .then(None)
        .when(home_has_ball)
        .then(pl.col("away_team"))
        .otherwise(pl.col("home_team")),
        # R's home is NA without a team with the ball; _make_model_mutations makes it 0
        home=pl.when(pl.col("posteam").is_null())
        .then(None)
        .when(pl.col("home") == 0)
        .then(1)
        .when(pl.col("home") == 1)
        .then(0)
        .otherwise(None),
        receive_2h_ko=pl.when(first_half & (pl.col("receive_2h_ko") == 0))
        .then(1.0)
        .when(first_half & (pl.col("receive_2h_ko") == 1))
        .then(0.0)
        .otherwise(pl.col("receive_2h_ko").cast(pl.Float64)),
        posteam_timeouts_remaining=pl.col("defteam_timeouts_remaining"),
        defteam_timeouts_remaining=pl.col("posteam_timeouts_remaining"),
        score_differential=-pl.col("score_differential").cast(pl.Float64) - points,
        down=pl.lit(1.0),
        ydstogo=pl.lit(10.0),
        yardline_100=pl.Series(_ot_wp._wp_kickoff_start(rows["season"].cast(pl.Float64).to_numpy())),
    )


def _regulation_try_kickoff_rows(df: pl.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The ``(kickoff, one point try, two point try)`` row masks :func:`_apply_try_kickoff_wp_overlay` values.

    The tries and kickoffs as ``add_wp_variables`` finds them (:func:`~sportsdataverse.nfl._ot_wp._try_kinds`,
    plus the rows :func:`_lead_kickoff_expr` scores as kickoffs), regulation only: a kickoff needs a known
    quarter, a try only not to be in overtime.
    """
    ko, pat, two = _ot_wp._try_kinds(df)
    ko = ko | df.select(_lead_kickoff_expr(df)).to_series().to_numpy()
    if "qtr" in df.columns:
        qtr = df["qtr"].cast(pl.Float64).to_numpy()
        with np.errstate(invalid="ignore"):
            ot = qtr > 4
            ko = ko & (qtr <= 4)  # R: which(... & qtr <= 4), so a missing quarter is not a kickoff here
        pat, two = pat & ~ot, two & ~ot  # R: drops the qtr > 4 rows, so a missing quarter stays
    return ko, pat, two


def _try_make_prob(rows: pl.DataFrame, two: np.ndarray) -> np.ndarray:
    """Each try's make probability: the two point try's from its spot (``two``), else the kick's (from the 15)."""
    return np.where(
        two,
        _ot_wp._two_point_prob(rows["yardline_100"].cast(pl.Float64).to_numpy()),
        _ot_wp.pat_make_prob(
            rows["season"].cast(pl.Float64).to_numpy(),
            rows["roof"].cast(pl.Utf8).to_list() if "roof" in rows.columns else [None] * rows.height,
        ),
    )


def _apply_try_kickoff_wp_overlay(df: pl.DataFrame, *, league: str = "nfl") -> pl.DataFrame:
    """Value regulation tries and kickoffs as nflfastR's ``add_wp_variables`` does after the WP models run.

    nflfastR scores ``wp`` / ``vegas_wp`` with the WP models and then overwrites two kinds of
    regulation (``qtr <= 4``) rows (``helper_add_ep_wp.R``, master ``fd2334e9``):

    * **Tries** (the "PAT fix"). The value of a try is the value of what follows it: the other team
      receives the kickoff, so its WP is taken at its first snap (:func:`_try_scenario`) with the
      try scoring 0, 1 or 2 points, weighted by the make probability and seen from the trying team:
      ``1 - (p * wp_scored + (1 - p) * wp_0)``. A one point kick uses the field goal make probability
      from the 15 (the 2 before 2015, :func:`~sportsdataverse.nfl._ot_wp.pat_make_prob`), a two point
      try the make probability from its spot (0.58 from the 1, 0.20 from the 6 or further, else 0.49).
      The rows are found as ``add_wp_variables`` finds them
      (:func:`~sportsdataverse.nfl._ot_wp._try_kinds`): the kick or pass formation of a play without
      a down, the try text in ``desc``, or a try result; a row matching both is a two point try.
    * **Kickoffs.** A kickoff row (``play_type == "kickoff"`` or ``kickoff_attempt == 1``) is the
      receiving team's first snap: 1st and 10 at the season's typical start after a kickoff
      (``wp_kickoff_start()``), not the kickoff spot with no down. This runs after the try fix, so it
      wins on a row that is both. The rows nflfastR scores as kickoffs while it scores WP count too
      (:func:`_lead_kickoff_expr`): a kickoff re-kicked after a penalty, and the odd note before a
      kickoff, which nflverse values from its own (often empty) clock and score.

    ``wp`` uses the naive model and ``vegas_wp`` the spread model, with the naive fallback where the
    spread line is missing, as :func:`calculate_win_probability` does (nflfastR sets a missing spread
    to 1.5 for the home team; nflverse has a spread for every game). Overtime tries and kickoffs
    are left to :func:`_apply_ot_wp_overlay` (nflfastR values them with its overtime model), and
    every other row is untouched.

    **Spring football is gated off**: for ``league`` other than ``"nfl"`` the frame is returned
    unchanged (other kickoff spots, and the XFL's 1-, 2- and 3-point tries).

    Args:
        df: nflverse-shape frame after :func:`calculate_win_probability` (it carries ``home``,
            ``wp`` and ``vegas_wp``), with the WP model inputs and ``qtr``, ``season``,
            ``home_team``, ``away_team``; optional ``kickoff_attempt``, ``play_type``, ``desc``,
            ``extra_point_result``, ``two_point_conv_result`` and ``roof`` (missing is outdoors).
        league: ``"nfl"`` (default) applies the fixes; anything else returns ``df`` unchanged.

    Returns:
        The frame with ``wp`` / ``vegas_wp`` replaced on regulation tries and kickoffs. A frame
        with tries or kickoffs but missing one of ``qtr``, ``season``, ``posteam``, ``home_team`` or
        ``away_team`` is returned unchanged with a ``RuntimeWarning``.
    """
    if league != "nfl" or df.height == 0:
        return df
    import sportsdataverse.nfl.ep_wp as _self

    ko, pat, two = _regulation_try_kickoff_rows(df)
    if not (ko | pat | two).any():
        return df
    missing = [c for c in _TRY_KICKOFF_WP_COLUMNS if c not in df.columns]
    if missing:
        warnings.warn(
            f"enrich_nfl_pbp: no try / kickoff WP values (nflfastR's PAT and kickoff fixes) without {missing}; "
            "those rows keep the WP model's value",
            RuntimeWarning,
            stacklevel=2,
        )
        return df
    # ``home`` as _make_model_mutations sets it, for a frame whose WP came from elsewhere
    rows_of = (
        df
        if "home" in df.columns
        else df.with_columns(home=pl.when(pl.col("posteam") == pl.col("home_team")).then(1).otherwise(0))
    )
    wp = df["wp"].cast(pl.Float64).to_numpy().copy()
    vegas = df["vegas_wp"].cast(pl.Float64).to_numpy().copy()

    def score(rows: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
        out = _self.calculate_win_probability(rows, overtime=False)
        return out["wp"].to_numpy().astype(np.float64), out["vegas_wp"].to_numpy().astype(np.float64)

    tries = np.flatnonzero(pat | two)
    if tries.size:
        rows = rows_of[tries]
        p_make = _try_make_prob(rows, two[tries])
        miss_wp, miss_vegas = score(_try_scenario(rows, 0.0))
        made_wp, made_vegas = score(_try_scenario(rows, pl.Series(np.where(two[tries], 2.0, 1.0))))
        wp[tries] = 1 - (p_make * made_wp + (1 - p_make) * miss_wp)
        vegas[tries] = 1 - (p_make * made_vegas + (1 - p_make) * miss_vegas)

    kicks = np.flatnonzero(ko)
    if kicks.size:
        rows = rows_of[kicks].with_columns(
            down=pl.lit(1.0),
            ydstogo=pl.lit(10.0),
            yardline_100=pl.Series(_ot_wp._wp_kickoff_start(df["season"].cast(pl.Float64).to_numpy()[kicks])),
        )
        wp[kicks], vegas[kicks] = score(rows)

    return df.with_columns(
        wp=pl.Series("wp", wp, dtype=pl.Float64).fill_nan(None),
        vegas_wp=pl.Series("vegas_wp", vegas, dtype=pl.Float64).fill_nan(None),
    )


def _cp_scored_pass(df: pl.DataFrame) -> pl.Expr:
    """The passes nflfastR's ``add_cp`` scores (``helper_add_cp_cpoe.R``), the same rows CP trains on.

    A completion, incompletion or interception with air yards in [-15, 70), a named receiver and a pass
    location. Scoring every row with air yards also gave a cp -- and a CPOE near -61 -- to throwaways
    (no receiver) and spikes, which nflfastR leaves NA: 832 of them in 2024, enough to pull team and QB
    CPOE about 3 points under nflverse's. A condition whose column the frame lacks is skipped.
    """
    cond = pl.col("air_yards").is_not_null() & (pl.col("air_yards") >= -15) & (pl.col("air_yards") < 70)
    outcome = ("complete_pass", "incomplete_pass", "interception")
    if all(c in df.columns for c in outcome):  # with only some, a completion alone would pass
        cond = cond & pl.any_horizontal([pl.col(c).cast(pl.Float64) == 1 for c in outcome])
    receiver = [pl.col(c).is_not_null() for c in ("receiver_player_id", "receiver_player_name") if c in df.columns]
    if receiver and "desc" in df.columns:
        # nflfastR also reads the target off the text: "to"/"for", an optional jersey number, then "A.Name"
        receiver.append(
            pl.col("desc").str.contains(r"\b(?:to|for)\s\d{0,2}-?[A-Z][A-Za-z]*\.\s?[A-Z][A-Za-z]+").fill_null(False)
        )
    if receiver:
        cond = cond & pl.any_horizontal(receiver)
    if "pass_location" in df.columns:
        cond = cond & pl.col("pass_location").is_not_null()
    if "qb_spike" in df.columns:
        cond = cond & (pl.col("qb_spike").cast(pl.Float64).fill_null(0) != 1)
    return cond


def calculate_completion_probability(
    pbp_data: pl.DataFrame,
    *,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Compute completion probability (CP) and CPOE for pass plays.

    Mirrors nflfastR's ``helper_add_cp_cpoe.R``.  Scores only the passes it
    scores (``_cp_scored_pass``: a completion, incompletion or interception with
    air yards in [-15, 70), a receiver and a pass location; not a spike); every
    other play receives null in the ``cp`` column.  When ``complete_pass`` is present,
    ``cpoe = 100 * (complete_pass - cp)`` is also added — on nflfastR's
    percentage-point scale (``add_cp`` in ``helper_add_cp_cpoe.R``).

    Drops and recomputes any existing ``cp`` / ``cpoe`` columns.

    Args:
        pbp_data: nflverse-format play-by-play DataFrame.  Required:
            ``air_yards``, ``season``, ``ydstogo``, ``down``,
            ``posteam``, ``home_team``.  Optional: ``roof``,
            ``pass_location`` (for ``pass_middle``), ``qb_hit``,
            ``complete_pass`` (to derive ``cpoe``).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        DataFrame with the original columns plus ``cp`` (null for non-pass
        plays) and ``cpoe`` (null when ``complete_pass`` absent).

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import calculate_completion_probability

            pbp = load_nfl_pbp([2023])
            pbp_cp = calculate_completion_probability(pbp)
            print(pbp_cp.select("cp", "cpoe").head())
    """
    from xgboost import DMatrix

    df = pbp_data.drop([c for c in ("cp", "cpoe") if c in pbp_data.columns])
    df = df.with_row_index("_row_idx")

    pass_df = df.filter(_cp_scored_pass(df))

    if len(pass_df) > 0:
        pass_df = _make_cp_mutations(pass_df)
        X = pass_df.select(CP_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
        cp_preds = _load_model("cp_model.ubj").predict(DMatrix(X, feature_names=CP_FEATURES))
        cp_frame = pass_df.select("_row_idx").with_columns(pl.Series("cp", cp_preds.tolist(), dtype=pl.Float64))
    else:
        cp_frame = pl.DataFrame(
            {
                "_row_idx": pl.Series([], dtype=pl.UInt32),
                "cp": pl.Series([], dtype=pl.Float64),
            }
        )

    result = df.join(cp_frame, on="_row_idx", how="left").drop("_row_idx")

    if "complete_pass" in result.columns:
        # nflfastR: cpoe = 100 * (complete_pass - cp)  (percentage points).
        result = result.with_columns((100.0 * (pl.col("complete_pass").cast(pl.Float64) - pl.col("cp"))).alias("cpoe"))
    else:
        result = result.with_columns(pl.lit(None).cast(pl.Float64).alias("cpoe"))

    if return_as_pandas:
        return result.to_pandas()
    return result


# ---------------------------------------------------------------------------
# XYAC public API
# ---------------------------------------------------------------------------

#: The five nflfastR xYAC output columns, derived from the 76-class outcome
#: distribution (NOT direct model outputs).  Order matches nflfastR's
#: ``drop.cols.xyac``.
_XYAC_OUT_COLS: tuple[str, ...] = (
    "xyac_epa",
    "xyac_mean_yardage",
    "xyac_median_yardage",
    "xyac_success",
    "xyac_fd",
)

#: The single multinomial xYAC model file.
_XYAC_MODEL_FILE: str = "xyac_model.ubj"


def _derive_xyac(
    pass_df: pl.DataFrame,
    probs: np.ndarray,
    *,
    compute_air_epa: bool = False,
) -> pl.DataFrame:
    """Derive the 5 nflfastR xYAC columns from the 76-class outcome distribution.

    Faithful polars port of the derivation in nflfastR's ``add_xyac`` (the
    ``xyac_vars`` pipeline).  Expands each play into 76 ``yac = -5..70`` outcome
    rows, truncates the tail probability mass into the field-boundary buckets,
    flips turnover-on-downs outcomes to the opponent perspective, decrements the
    half clock by 6 seconds, re-scores expected points on every outcome row via
    :func:`calculate_expected_points`, and reduces back to one row per play.

    The ``xyac_epa`` baseline is ``Σ((ep − original_ep)·prob) − air_epa``.  When
    the caller supplies ``air_epa`` (the nflverse path — it carries the column
    computed by nflfastR's ``add_air_yac_ep_variables``), that value is used
    verbatim so the output is byte-for-byte preserved.  When ``air_epa`` is
    absent (the Shield-native / ESPN path — see :func:`calculate_xyac`), pass
    ``compute_air_epa=True`` to derive it from the already-scored ``yac == 0``
    (catch-spot) outcome row: ``air_epa = ep(yac == 0) − original_ep``.  That
    row's ``ep`` carries the same TD (``yardline_100 == 0 → 7``) and
    turnover-on-downs (``ep → −ep``) handling as nflfastR's ``airEPA``, so the
    derived value is faithful to the R definition.

    Args:
        pass_df: Qualifying (``valid_pass``) plays, one row each, carrying the
            join columns (``_xyac_index``, ``distance_to_goal``, ``original_spot``
            = pre-play ``yardline_100``, ``original_ep``, ``original_ydstogo``,
            ``air_yards``, ``down``, ``ydstogo`` plus the EP inputs
            ``season``/``week``/``home_team``/``posteam``/``roof``/
            ``half_seconds_remaining``/``posteam_timeouts_remaining``/
            ``defteam_timeouts_remaining``).  Must also carry ``air_epa`` unless
            ``compute_air_epa`` is ``True``.
        probs: ``(n_plays, 76)`` float prob matrix from the multinomial model.
        compute_air_epa: When ``True``, derive ``air_epa`` from the ``yac == 0``
            outcome row instead of reading it from ``pass_df``.  The derived
            value is surfaced as an extra ``air_epa`` column on the returned
            frame so callers can fold it into the native dataset.

    Returns:
        One row per play keyed on ``_xyac_index`` with the 5 ``xyac_*`` columns
        (plus ``air_epa`` when ``compute_air_epa`` is ``True``).
    """
    n_plays = pass_df.height
    # yac outcome grid: -5..70 (76 buckets) repeated per play.
    yac_grid: np.ndarray = np.tile(np.arange(-5, 71, dtype=np.int64), n_plays)
    index_grid: np.ndarray = np.repeat(pass_df["_xyac_index"].to_numpy(), _XYAC_NUM_CLASSES)
    prob_flat: np.ndarray = probs.reshape(-1).astype(np.float64)

    long = pl.DataFrame(
        {
            "_xyac_index": index_grid,
            "yac": yac_grid,
            "prob": prob_flat,
        }
    ).join(
        pass_df.drop("prob") if "prob" in pass_df.columns else pass_df,
        on="_xyac_index",
        how="left",
    )

    # Decrement half clock by 6s for the outcome EP eval (clamped at 0).
    long = long.with_columns(
        pl.when(pl.col("half_seconds_remaining") <= 6)
        .then(pl.lit(0.0))
        .otherwise(pl.col("half_seconds_remaining") - 6.0)
        .alias("half_seconds_remaining"),
    )

    # Field-boundary truncation: absorb out-of-range tail mass into the boundary
    # buckets via the cumulative distribution (mirrors the R cumsum manipulation).
    long = long.with_columns(
        pl.when(pl.col("distance_to_goal") < 95)
        .then(pl.lit(-5))
        .otherwise(pl.col("distance_to_goal") - 99)
        .alias("max_loss"),
        pl.when(pl.col("distance_to_goal") > 70)
        .then(pl.lit(70))
        .otherwise(pl.col("distance_to_goal"))
        .alias("max_gain"),
    )
    long = long.with_columns(
        pl.col("prob").cum_sum().over("_xyac_index").alias("cum_prob"),
    )
    long = long.with_columns(
        pl.when(pl.col("yac") == pl.col("max_loss"))
        .then(pl.col("cum_prob"))
        .when(pl.col("yac") == pl.col("max_gain"))
        .then(1.0 - pl.col("cum_prob").shift(1).over("_xyac_index"))
        .otherwise(pl.col("prob"))
        .alias("prob"),
        # updated end result for each possibility
        (pl.col("distance_to_goal") - pl.col("yac")).alias("yardline_100"),
    )
    long = long.filter((pl.col("yac") >= pl.col("max_loss")) & (pl.col("yac") <= pl.col("max_gain"))).drop("cum_prob")

    # Down / distance bookkeeping + turnover-on-downs flip (opponent perspective).
    long = long.with_columns(
        pl.col("posteam_timeouts_remaining").alias("_pos_to_pre"),
        pl.col("defteam_timeouts_remaining").alias("_def_to_pre"),
        (pl.col("original_spot") - pl.col("yardline_100")).alias("gain"),
    )
    long = long.with_columns(
        pl.when((pl.col("down") == 4) & (pl.col("gain") < pl.col("ydstogo"))).then(1).otherwise(0).alias("turnover"),
    )
    long = long.with_columns(
        # down/ydstogo update for converted vs not (pre-turnover override)
        pl.when(pl.col("gain") >= pl.col("ydstogo"))
        .then(pl.lit(10))
        .otherwise(pl.col("ydstogo") - pl.col("gain"))
        .alias("ydstogo"),
    )
    long = long.with_columns(
        # save yardline before flip for the yards-gained calculation
        pl.col("yardline_100").alias("yardline_100_noflip"),
    )
    long = long.with_columns(
        # turnover overrides: ydstogo->10, flip yardline + timeouts
        pl.when(pl.col("turnover") == 1).then(pl.lit(10)).otherwise(pl.col("ydstogo")).alias("ydstogo"),
        pl.when(pl.col("turnover") == 1)
        .then(100 - pl.col("yardline_100"))
        .otherwise(pl.col("yardline_100"))
        .alias("yardline_100"),
        pl.when(pl.col("turnover") == 1)
        .then(pl.col("_def_to_pre"))
        .otherwise(pl.col("_pos_to_pre"))
        .alias("posteam_timeouts_remaining"),
        pl.when(pl.col("turnover") == 1)
        .then(pl.col("_pos_to_pre"))
        .otherwise(pl.col("_def_to_pre"))
        .alias("defteam_timeouts_remaining"),
    )
    long = long.with_columns(
        # ydstogo can't be bigger than the (post-flip) yardline
        pl.when(pl.col("ydstogo") >= pl.col("yardline_100"))
        .then(pl.col("yardline_100"))
        .otherwise(pl.col("ydstogo"))
        .alias("ydstogo"),
        # down: 1 on conversion / turnover, else +1
        pl.when((pl.col("turnover") == 1) | (pl.col("gain") >= pl.col("original_ydstogo")))
        .then(pl.lit(1))
        .otherwise(pl.col("down") + 1)
        .alias("down"),
    )

    # Re-score expected points on every outcome row (faithful EP model).
    long = calculate_expected_points(long)

    # TD / turnover EP adjustments, then probability-weighted reductions.
    long = long.with_columns(
        pl.when(pl.col("yardline_100") == 0)
        .then(pl.lit(7.0))
        .when(pl.col("turnover") == 1)
        .then(-1.0 * pl.col("ep"))
        .otherwise(pl.col("ep"))
        .alias("ep"),
    )
    long = long.with_columns(
        # epa = ep - original_ep; wt_epa = epa * prob  (nflfastR)
        (pl.col("ep") - pl.col("original_ep")).alias("_epa"),
        ((pl.col("ep") - pl.col("original_ep")) * pl.col("prob")).alias("_wt_epa"),
        (pl.col("yardline_100_noflip") * pl.col("prob")).alias("_wt_yardln"),
        ((pl.col("ep") > pl.col("original_ep")).cast(pl.Float64) * pl.col("prob")).alias("_wt_success"),
        ((pl.col("gain") >= pl.col("original_ydstogo")).cast(pl.Float64) * pl.col("prob")).alias("_wt_fd"),
    )
    if compute_air_epa:
        # Native path: air_epa = ep(yac == 0) - original_ep (catch-spot air EPA,
        # faithful to nflfastR's airEPA — the yac == 0 ep already carries the TD
        # and turnover-on-downs adjustments applied above).  Captured per play as
        # a single non-null value so .min() over the play group recovers it.
        long = long.with_columns(
            pl.when(pl.col("yac") == 0).then(pl.col("_epa")).otherwise(None).alias("air_epa"),
        )
    # median: first yac whose cumulative prob crosses 0.5
    long = long.with_columns(
        pl.col("prob").cum_sum().over("_xyac_index").alias("_cum2"),
    )
    long = long.with_columns(
        pl.when((pl.col("_cum2") > 0.5) & (pl.col("_cum2").shift(1).over("_xyac_index") < 0.5))
        .then(pl.col("yac"))
        .otherwise(0)
        .alias("_med"),
    )

    # air_epa baseline: the supplied (nflverse) column, or the yac == 0 derived
    # value when compute_air_epa is set.  ``.min()`` ignores the per-row nulls
    # introduced for the non-(yac == 0) rows in the computed case; in the supplied
    # case every row carries the same value so ``.first()``-equivalent semantics
    # hold either way.
    air_epa_expr = pl.col("air_epa").min().alias("_air_epa_base")
    agg = (
        long.group_by("_xyac_index")
        .agg(
            air_epa_expr,
            pl.col("_wt_epa").sum().alias("_sum_wt_epa"),
            ((pl.col("original_spot").first() - pl.col("air_yards").first()) - pl.col("_wt_yardln").sum()).alias(
                "xyac_mean_yardage"
            ),
            pl.col("_med").max().cast(pl.Float64).alias("xyac_median_yardage"),
            pl.col("_wt_success").sum().alias("xyac_success"),
            pl.col("_wt_fd").sum().alias("xyac_fd"),
        )
        .with_columns(
            (pl.col("_sum_wt_epa") - pl.col("_air_epa_base")).alias("xyac_epa"),
        )
    )
    if compute_air_epa:
        agg = agg.with_columns(pl.col("_air_epa_base").alias("air_epa"))
    return agg.drop("_sum_wt_epa", "_air_epa_base")


def calculate_xyac(
    pbp_data: pl.DataFrame,
    *,
    models_dir: Optional[Union[str, Path]] = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Compute expected yards after catch (xYAC) for intended pass plays.

    Faithful polars port of nflfastR's ``add_xyac``.  Unlike a per-statistic
    regressor, xYAC is **one** ``multi:softprob`` model (``num_class=76``) that
    predicts a distribution over YAC buckets (``yac = -5..70``); the five output
    columns are *derived* from that distribution by re-scoring expected points on
    every outcome.  ``ep`` is **not** required on the input — it is recomputed on
    the outcome rows via :func:`calculate_expected_points`.  The play's pre-snap
    ``ep`` (``original_ep``) is the EPA baseline; ``air_epa`` is also part of the
    baseline (``xyac_epa = Σ((ep − original_ep)·prob) − air_epa``).  ``air_epa``
    is **optional**: when present (the nflverse path) it is used verbatim so
    parity is byte-for-byte preserved; when absent (the Shield-native / ESPN
    path) it is computed from the already-scored ``yac == 0`` (catch-spot)
    outcome — ``air_epa = ep(yac == 0) − original_ep`` — and, since it was
    genuinely missing, surfaced as an extra ``air_epa`` output column.

    Inference filter (nflfastR ``valid_pass`` ∧ ``distance_to_goal != 0``):
    ``complete_pass == 1`` OR ``incomplete_pass == 1`` OR ``interception == 1``,
    ``air_yards`` in ``[-15, 70)``, non-null ``receiver_player_name`` and
    ``pass_location``, and ``distance_to_goal != 0``.  Non-qualifying rows
    receive null in all five columns.  Drops and recomputes any existing xYAC
    output columns.

    The xYAC model (``xyac_model.ubj``, ~34 MB) is **not** bundled in the
    wheel: on first use it is downloaded from the ``nfl_model_artifacts``
    GitHub release and cached under ``<cache_dir>/models/`` (see
    :func:`sportsdataverse.nfl.get_config`).  Subsequent calls load it from the
    cache; ``clear_cache()`` deliberately preserves the ``models/`` subdir so a
    data-cache clear does not force a re-download.  Pass ``models_dir=`` to
    point at a local directory containing ``xyac_model.ubj`` (offline / custom
    model override).  If the model is genuinely unavailable (no cache + no
    network) the underlying loader raises :class:`FileNotFoundError`.

    Args:
        pbp_data: nflverse-format play-by-play DataFrame.  Required:
            ``air_yards``, ``season``, ``half_seconds_remaining``,
            ``yardline_100``, ``ydstogo``, ``down``, ``posteam``, ``home_team``,
            ``roof``, ``ep``, ``posteam_timeouts_remaining``,
            ``defteam_timeouts_remaining``, ``complete_pass``,
            ``incomplete_pass``, ``interception``, ``pass_location``,
            ``receiver_player_name``.  Optional: ``air_epa`` (used verbatim when
            present for byte-for-byte nflverse parity; computed from the
            ``yac == 0`` outcome and added as an output column when absent),
            ``qb_hit``.
        models_dir: Optional directory to load ``xyac_model.ubj`` from instead
            of downloading/caching it (offline use or a custom-trained model).
            When ``None`` (default) the model is resolved bundled → cache →
            downloaded-from-release.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        DataFrame with the original columns plus the five nflfastR xYAC columns
        (``Float64``, null on non-qualifying rows):
        ``xyac_epa``, ``xyac_mean_yardage``, ``xyac_median_yardage``,
        ``xyac_success``, ``xyac_fd``.  When the input lacked ``air_epa`` and at
        least one qualifying pass was scored, a computed ``air_epa`` column
        (catch-spot air EPA) is also added.

    Example:
        Quick start::

            import polars as pl

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import calculate_xyac

            pbp = load_nfl_pbp([2023])
            pbp = calculate_xyac(pbp)
            print(pbp.select("xyac_epa", "xyac_mean_yardage").head())

        Pipeline next step (one line)::

            pbp.filter(pl.col("xyac_epa").is_not_null()).select("xyac_epa", "xyac_fd").head()

    See Also:
        * `nflfastR`_ -- the reference R implementation (``add_xyac``).
        * `nflreadpy`_ -- the Python NFL data loader this surface mirrors.

    .. _nflfastR: https://www.nflfastr.com
    .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    from xgboost import DMatrix

    df = pbp_data.drop([c for c in _XYAC_OUT_COLS if c in pbp_data.columns])
    df = df.with_row_index("_xyac_index")

    # valid_pass ∧ distance_to_goal != 0
    pass_mask = (
        ((pl.col("complete_pass") == 1) | (pl.col("incomplete_pass") == 1) | (pl.col("interception") == 1))
        & pl.col("air_yards").is_not_null()
        & (pl.col("air_yards") >= -15)
        & (pl.col("air_yards") < 70)
        & pl.col("receiver_player_name").is_not_null()
        & pl.col("pass_location").is_not_null()
        & ((pl.col("yardline_100") - pl.col("air_yards")) != 0)
    )
    pass_df = df.filter(pass_mask)

    empty = pl.DataFrame(
        {"_xyac_index": pl.Series([], dtype=pl.UInt32)}
        | {col: pl.Series([], dtype=pl.Float64) for col in _XYAC_OUT_COLS}
    )

    if pass_df.height > 0:
        feats = _make_cp_mutations(pass_df).with_columns(
            (pl.col("yardline_100") - pl.col("air_yards")).alias("distance_to_goal"),
        )
        X = feats.select(XYAC_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
        probs = _load_model(_XYAC_MODEL_FILE, models_dir=models_dir).predict(DMatrix(X, feature_names=XYAC_FEATURES))
        if probs.ndim == 1:
            probs = probs.reshape(-1, _XYAC_NUM_CLASSES)

        # Assemble the per-play join frame mirroring nflfastR's join_data.
        # Only the columns the EP re-score + derivation actually read are kept
        # (``calculate_expected_points`` needs season/posteam/home_team/roof/
        # half_seconds_remaining/yardline_100/down/ydstogo/timeouts).
        #
        # ``air_epa`` is an EPA *input*, not a passthrough: the nflverse path
        # carries it (computed by nflfastR's add_air_yac_ep_variables) and we use
        # it verbatim to preserve byte-for-byte parity.  The Shield-native / ESPN
        # path does NOT produce air_epa, so when it is absent we ask _derive_xyac
        # to compute it from the yac == 0 outcome (catch-spot air EPA) — this is
        # what unblocks xYAC on that path (previously a ColumnNotFoundError).
        has_air_epa = "air_epa" in pass_df.columns
        join_cols = [
            pl.col("_xyac_index"),
            pl.col("season"),
            pl.col("home_team"),
            pl.col("posteam"),
            pl.col("roof"),
            pl.col("half_seconds_remaining"),
            pl.col("posteam_timeouts_remaining"),
            pl.col("defteam_timeouts_remaining"),
            pl.col("air_yards"),
            (pl.col("yardline_100") - pl.col("air_yards")).alias("distance_to_goal"),
            pl.col("yardline_100").alias("original_spot"),
            pl.col("ep").alias("original_ep"),
            pl.col("down").cast(pl.Int64),
            pl.col("ydstogo").cast(pl.Int64),
            pl.col("ydstogo").cast(pl.Int64).alias("original_ydstogo"),
        ]
        if has_air_epa:
            join_cols.append(pl.col("air_epa"))
        join_df = pass_df.select(join_cols)

        derived = _derive_xyac(join_df, probs, compute_air_epa=not has_air_epa)
        # Surface the computed air_epa as an output column only when it was
        # genuinely absent from the input (never overwrite nflverse's column).
        out_cols = list(_XYAC_OUT_COLS)
        if not has_air_epa and "air_epa" not in df.columns:
            out_cols.append("air_epa")
        xyac_frame = derived.select("_xyac_index", *out_cols)
    else:
        xyac_frame = empty

    result = df.join(xyac_frame, on="_xyac_index", how="left").drop("_xyac_index")

    if return_as_pandas:
        return result.to_pandas()
    return result


# ---------------------------------------------------------------------------
# XPASS public API
# ---------------------------------------------------------------------------

#: The single binary:logistic expected-dropback (xpass) model file.  Published
#: to the ``nfl_model_artifacts`` GitHub release (see :data:`_MODEL_URLS`) and
#: resolved bundled → cache → downloaded by :func:`_load_model`.
_XPASS_MODEL_FILE: str = "xpass_model.ubj"


def calculate_xpass(
    pbp_data: pl.DataFrame,
    *,
    models_dir: Union[str, None] = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Compute expected dropback probability (``xpass``) and ``pass_oe``.

    Faithful polars port of nflfastR's ``add_xpass`` /
    ``prepare_xpass_data`` (``helper_add_xpass.R``).  Scores a single
    ``binary:logistic`` XGBoost model (17 features, in :data:`XPASS_FEATURES`
    order) over the rows that satisfy nflfastR's ``valid_play`` filter:

    - ``season >= 2006`` (before this the NFL did not mark scrambles), and
    - ``play_type in {"no_play", "pass", "run"}``, and
    - none of ``posteam`` / ``down`` / ``defteam_timeouts_remaining`` /
      ``posteam_timeouts_remaining`` / ``yardline_100`` /
      ``score_differential`` is null.

    The era2..4 + ``outdoors`` / ``retractable`` / ``dome`` dummies and the
    ``home`` indicator are produced by :func:`_make_cp_mutations` (the same
    nflfastR ``make_model_mutations`` logic CP uses) rather than re-derived.
    ``wp`` / ``vegas_wp`` are the start-of-play win-probability columns and
    must already be present (run after the WP step / inside
    :func:`enrich_nfl_pbp`).

    The booster ships with no embedded ``feature_names``, so the DMatrix is
    built with :data:`XPASS_FEATURES` as the column order — feeding the
    features in any other order silently yields wrong predictions.

    Drops and recomputes any existing ``xpass`` / ``pass_oe`` columns.

    Args:
        pbp_data: nflverse-format play-by-play DataFrame.  Required:
            ``season``, ``play_type``, ``posteam``, ``home_team``, ``down``,
            ``ydstogo``, ``yardline_100``, ``qtr``, ``wp``, ``vegas_wp``,
            ``score_differential``, ``half_seconds_remaining``,
            ``posteam_timeouts_remaining``, ``defteam_timeouts_remaining``.
            Optional: ``roof`` (for the roof dummies), ``pass`` / ``rush``
            (the 0/1 dropback / rush indicators used by ``pass_oe``).
        models_dir: Optional directory to load ``xpass_model.ubj`` from
            instead of the bundled copy (a custom model).
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.

    Returns:
        DataFrame with the original columns plus ``xpass`` (predicted pass
        probability, null outside the ``valid_play`` filter; float64) and
        ``pass_oe`` (``100 * (pass - xpass)``, null when ``xpass`` is null and
        null when ``rush == 0 & pass == 0``; float64).

    Raises:
        FileNotFoundError: when ``xpass_model.ubj`` cannot be located
            (no bundled / cached copy and no network).

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp, calculate_xpass

            pbp = enrich_nfl_pbp(load_nfl_pbp([2023]))  # gives wp / vegas_wp
            pbp_xp = calculate_xpass(pbp)
            print(pbp_xp.select("xpass", "pass_oe").head())

        Pipeline next step::

            pbp_xp.filter(pl.col("play_type") == "pass").select("posteam", "xpass", "pass_oe").head()

        See Also:
            * `nflfastR`_ -- the R package whose ``add_xpass`` this mirrors.

        .. _nflfastR: https://www.nflfastr.com
    """
    from xgboost import DMatrix

    df = pbp_data.drop([c for c in ("xpass", "pass_oe") if c in pbp_data.columns])
    df = df.with_row_index("_xpass_index")

    valid = (
        (pl.col("season") >= 2006)
        & pl.col("play_type").is_in(["no_play", "pass", "run"])
        & pl.col("posteam").is_not_null()
        & pl.col("down").is_not_null()
        & pl.col("defteam_timeouts_remaining").is_not_null()
        & pl.col("posteam_timeouts_remaining").is_not_null()
        & pl.col("yardline_100").is_not_null()
        & pl.col("score_differential").is_not_null()
    )
    play_df = df.filter(valid)

    if len(play_df) > 0:
        # _make_cp_mutations is the shared era/roof/home/down helper, but it also
        # builds CP-only columns that read ``air_yards`` / ``ydstogo``.  xpass does
        # not use those, but the helper would raise if ``air_yards`` is absent —
        # so supply a benign placeholder when the (CP-only) column is missing.
        if "air_yards" not in play_df.columns:
            play_df = play_df.with_columns(pl.lit(0.0).alias("air_yards"))
        feats = _make_cp_mutations(play_df)
        # XPASS_FEATURES needs era0 / era1, which _make_cp_mutations deliberately
        # omits (CP excludes them — see its docstring).  Backfill them from
        # ``season`` here so the feature select resolves whether or not the input
        # frame already carried the era one-hots.  Same era boundaries as
        # _make_model_mutations / _espn_ep_features.
        if "era0" not in feats.columns:
            feats = feats.with_columns(
                pl.when(pl.col("season") <= _ERA_CUT0).then(1).otherwise(0).alias("era0"),
            )
        if "era1" not in feats.columns:
            feats = feats.with_columns(
                pl.when((pl.col("season") > _ERA_CUT0) & (pl.col("season") <= _ERA_CUT1))
                .then(1)
                .otherwise(0)
                .alias("era1"),
            )
        X = feats.select(XPASS_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
        preds = _load_model(_XPASS_MODEL_FILE, models_dir=models_dir).predict(DMatrix(X, feature_names=XPASS_FEATURES))
        xpass_frame = play_df.select("_xpass_index").with_columns(pl.Series("xpass", preds.tolist(), dtype=pl.Float64))
    else:
        xpass_frame = pl.DataFrame(
            {
                "_xpass_index": pl.Series([], dtype=pl.UInt32),
                "xpass": pl.Series([], dtype=pl.Float64),
            }
        )

    result = df.join(xpass_frame, on="_xpass_index", how="left").drop("_xpass_index")

    # pass_oe = 100 * (pass - xpass); null when xpass is null and null when
    # rush == 0 & pass == 0 (nflfastR add_xpass).  Be defensive: when the
    # nflverse pass / rush 0/1 indicators are absent, derive them from
    # play_type so pass_oe still resolves (and is null on neither-pass-nor-run).
    if "pass" in result.columns:
        pass_ind = pl.col("pass").cast(pl.Float64)
    elif "play_type" in result.columns:
        pass_ind = pl.when(pl.col("play_type") == "pass").then(1.0).otherwise(0.0)
    else:
        pass_ind = None

    if "rush" in result.columns:
        rush_ind = pl.col("rush").cast(pl.Float64)
    elif "play_type" in result.columns:
        rush_ind = pl.when(pl.col("play_type") == "run").then(1.0).otherwise(0.0)
    else:
        rush_ind = None

    if pass_ind is not None and rush_ind is not None:
        result = result.with_columns(
            pl.when(pl.col("xpass").is_null())
            .then(None)
            .when((rush_ind == 0) & (pass_ind == 0))
            .then(None)
            .otherwise(100.0 * (pass_ind - pl.col("xpass")))
            .cast(pl.Float64)
            .alias("pass_oe")
        )
    else:
        result = result.with_columns(pl.lit(None).cast(pl.Float64).alias("pass_oe"))

    if return_as_pandas:
        return result.to_pandas()
    return result


# ---------------------------------------------------------------------------
# EPA derivation (lifted from NFLPlayProcess.__process_epa)
# ---------------------------------------------------------------------------

#: Standalone try rows (the try ESPN did not fold into the touchdown row). Their start
#: state is ESPN's placeholder -- down 0, 0 or 100 yards out -- which neither model can
#: score: EP_start is pinned to 0.92 and wp_before is handed over from the touchdown.
_TRY_TYPES: tuple[str, ...] = (
    "Extra Point Good",
    "Extra Point Missed",
    "Two-Point Conversion Good",
    "Two-Point Conversion Missed",
    "Two Point Pass",
    "Two Point Rush",
    "Blocked PAT",
    # the defense returning the try for two is still a try: without this the model scored
    # ESPN's down-0 start state as a scrimmage snap (EP 2.3-5.3) and the -2 EP_end made it
    # EPA -4.3..-7.3
    "Defensive 2pt Conversion",
)

#: Columns the EPA derivation reads.  ``calculate_epa`` validates that these
#: are present and raises a clear ``KeyError`` if the caller hasn't scored the
#: EP point estimates / classified the plays first.
_EPA_REQUIRED_COLUMNS: tuple[str, ...] = (
    "game_id",
    "type.text",
    "text",
    "EP_start",
    "EP_end",
    "EP_start_touchback",
    "change_of_pos_team",
    "downs_turnover",
    "kickoff_onside",
    "scoring_play",
    "end_of_half",
    "penalty_in_text",
)


def calculate_epa(df: pl.DataFrame) -> pl.DataFrame:
    """Derive expected points added (EPA) from pre-scored EP point estimates.

    This is the **derivation half** of ``NFLPlayProcess.__process_epa`` lifted
    into a shared, model-free function so the same nflfastR-faithful EPA logic
    can be reused by the streaming ``enrich_nfl_pbp`` pipeline and by
    ``__process_epa`` itself.  It performs **no** model inference — the caller
    must already have scored the per-play EP point estimates.

    Derivation rules (mirror nflfastR / the original ``__process_epa``):

    * Scoring overlays rewrite ``EP_end`` to the realized point value
      (offense TD ``+7`` / ``+6.92`` / 2pt variants, made FG ``+3``,
      defensive scores, extra points, etc.) using the same ``type.text`` /
      ``text`` classification as ``__process_epa``.
    * Turnovers (``end_change_vec`` / ``downs_turnover``), kickoff turnovers
      and recovered onside kicks flip ``EP_end`` to the opponent's
      perspective (``EP_end * -1``).
    * ``lag_EP_end`` is the previous play's ``EP_end``; ``EP_between`` flips
      its sign on a prior-play possession change.
    * Kickoffs use ``EP_start_touchback`` as ``EP_start``.
    * ``EPA = EP_end - EP_start`` normally; ``-EP_start`` on a non-scoring
      end-of-half play; ``0`` on a timeout; ``EP_end - EP_start + EP_between``
      on a (non-kickoff, non-``Penalty``) penalty-in-text play.

    **Every** ``shift`` is grouped ``.over("game_id")`` so a concatenated
    multi-game frame never leaks EP across game boundaries — this differs from
    ``__process_epa`` (which runs one game per instance and therefore needs no
    grouping).

    Args:
        df: Play-by-play DataFrame that already carries the EP point estimates
            under the ESPN-internal names ``EP_start``, ``EP_end`` and
            ``EP_start_touchback`` (e.g. as produced by the EP-scoring half of
            ``__process_epa``), plus the play-classification / flag columns:
            ``game_id``, ``type.text``, ``text``, ``change_of_pos_team``,
            ``downs_turnover``, ``kickoff_onside``, ``scoring_play``,
            ``end_of_half`` and ``penalty_in_text``.  See
            :data:`_EPA_REQUIRED_COLUMNS`.  This function does **not** score EP
            itself — score it first via the EP feature pipeline (the ``EP_*``
            triple is the ESPN-internal naming, distinct from
            :func:`calculate_expected_points`'s lowercase ``ep``).

    Returns:
        The input frame with the EPA derivation applied.  ``EP_start`` is
        rewritten to ``0.92`` for scoring-attempt play types (``Extra Point
        Good``, ``Extra Point Missed``, ``Two-Point Conversion Good``,
        ``Two-Point Conversion Missed``, ``Two Point Pass``, ``Two Point Rush``,
        ``Blocked PAT``, ``Defensive 2pt Conversion``) before any other overlays
        fire.  ``EP_start`` / ``EP_end`` are then rewritten in place (overlays,
        sign flips, touchback), ``EP_between``, ``lag_EP_end`` and
        ``lag_change_of_pos_team`` are added, ``EPA`` is added, and lowercase
        nflverse aliases ``ep`` (``= EP_end``), ``epa`` (``= EPA``),
        ``ep_start`` (``= EP_start``) and ``ep_end`` (``= EP_end``) are added
        for downstream contract parity.

    Raises:
        KeyError: If any column in :data:`_EPA_REQUIRED_COLUMNS` is absent.

    Example:
        For most use cases, call the high-level entry point instead.
        ``enrich_nfl_pbp`` scores EP, derives EPA, and adds WP/WPA/CP/CPOE
        in one shot on any nflverse-shape frame::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp

            pbp = load_nfl_pbp([2023])
            enriched = enrich_nfl_pbp(pbp)
            print(enriched.select("game_id", "ep", "epa").head())

        ``calculate_epa`` directly requires ESPN-internal columns
        (``EP_start``, ``EP_end``, ``EP_start_touchback``, ``type.text``,
        etc.) produced by ``NFLPlayProcess``.  It is called internally by
        ``NFLPlayProcess.__process_epa`` and by the ``enrich_nfl_pbp``
        orchestrator — a naked ``calculate_epa(load_nfl_pbp([2023]))``
        will raise ``KeyError`` because those columns are absent from a
        nflverse frame.

        See Also:
            * `nflfastR`_ -- R package whose EPA derivation this mirrors.
            * `nflreadpy`_ -- Python parity loader for nflverse frames.

        .. _nflfastR: https://www.nflfastr.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    missing = [c for c in _EPA_REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise KeyError(
            "calculate_epa: input frame is missing required EPA-derivation "
            f"columns: {missing}.  Score the EP point estimates "
            "(EP_start / EP_end / EP_start_touchback) and classify the plays "
            "before calling calculate_epa."
        )

    # The try ESPN folds into a touchdown row, read from the parsed flags
    # (``xp_attempt`` / ``xp_made`` / ``two_point_conv_result``, NFLPlayProcess) when
    # the frame carries them, else from the text. The old text test matched an
    # upper-case "PAT" against lower-cased text and never fired, so every failed
    # try scored as made and every "extra point is GOOD" stayed at the 6.92 unknown.
    _lower = pl.col("text").str.to_lowercase()
    # The league's text says "ATTEMPT FAILS", ESPN's "failed".
    # "He was holder on conversion attempt" is a note after a good kick (400554196713).
    told_two = _lower.str.contains(r"conversion|two.point attempt") & ~_lower.str.contains(r"extra point is")
    told_fail = _lower.str.contains(r"fail(?:ed|s)\b")
    if "two_point_conv_result" in df.columns:
        told = pl.col("two_point_conv_result").is_null() & told_two
        two_pt_good = (pl.col("two_point_conv_result") == "success").fill_null(False) | (told & ~told_fail)
        two_pt_failed = (pl.col("two_point_conv_result") == "failure").fill_null(False) | (told & told_fail)
    else:
        two_pt_good, two_pt_failed = told_two & ~told_fail, told_two & told_fail
    # The defense returned the try for two (``defensive_two_point_conv``, NFLPlayProcess).
    # Where ESPN folds that into the touchdown row instead of emitting a standalone
    # "Defensive 2pt Conversion" row, the touchdown row realizes 6 - 2 (401671740).
    def_two = (
        (pl.col("defensive_two_point_conv") == True).fill_null(False)  # noqa: E712
        if "defensive_two_point_conv" in df.columns
        else pl.lit(False)
    )
    # A kickoff the kicking team recovers (NFLPlayProcess's _kicker_recovers, R810-3).
    kicker_recovers = (
        (pl.col("_kicker_recovers") == True).fill_null(False) if "_kicker_recovers" in df.columns else pl.lit(False)
    )
    # A try or kickoff a penalty wiped out (NFLPlayProcess's _run_again_ep) is run again: it starts and ends at the value
    # of another one and gains nothing, and the next row and any timeout read that end.
    again_ep = pl.col("_run_again_ep") if "_run_again_ep" in df.columns else pl.lit(None)
    # EP_end is scored for the team that ends with the ball, so a turnover type flips it only when that
    # team is not the one that started (the guard pos_score_diff_end already has): a punt the kicking
    # team recovers is typed "Fumble Recovery (Opponent)" (401772890/4133, 401772776/2481), and an
    # interception wiped out by a penalty keeps its type while the offense keeps the ball (401547604/3447).
    # NFLPlayProcess takes the end team from the next play, so where that play is out of order
    # (``_next_in_order`` False: 281123030/4024, an interception followed by id by the passer's own earlier
    # snap) the end team says nothing and the type decides, as before.
    possession_changed = (
        (pl.col("start.pos_team.id") != pl.col("end.pos_team.id")).fill_null(True)
        if {"start.pos_team.id", "end.pos_team.id"} <= set(df.columns)
        else pl.lit(True)
    )
    if "_next_in_order" in df.columns:
        # the newest play of a live game has no next one to doubt: its end team is the evidence there is
        out_of_order = (pl.col("_next_in_order") == False).fill_null(True)  # noqa: E712
        if "status_type_completed" in df.columns:
            out_of_order = out_of_order & ~_newest_live_play(df)
        possession_changed = possession_changed | out_of_order
    # The scoring overlays below key on ESPN's type.text. Two kinds of row are typed wrong for that:
    # a kicking-team recovery returned for a touchdown is typed "Kickoff Return Touchdown" (an
    # offense_score_vec type) but scores for the kicker, so it takes the defense-TD values (R831-6,
    # 301107009/1557); and a touchdown-typed row whose touchdown did not stand (NFLPlayProcess's
    # td_play false: the 2024 short/onside kickoffs ESPN types "Kickoff Return Touchdown", nullified
    # and reversed scores) takes no scoring overlay at all, its EP_end coming from the end state
    # (EX-2.20-a). A frame without td_play (the nflverse path) keeps keying on type.text alone.
    kicker_td = pl.col("type.text").is_in(kickoff_vec) & pl.col("type.text").is_in(offense_score_vec) & kicker_recovers
    td_stood = (
        (pl.col("td_play") == True).fill_null(False) | ~pl.col("type.text").str.contains("Touchdown").fill_null(False)
        if "td_play" in df.columns
        else pl.lit(True)
    )
    def_score = (pl.col("type.text").is_in(defense_score_vec) | kicker_td) & td_stood
    # NFLPlayProcess's safety flag also reads a scored "Safety" row whose text is blank (most before 2009) and a safety
    # ESPN typed as something else (task 2.28); a frame without it keys on the text.
    is_safety = (
        (pl.col("safety") == True).fill_null(False)
        if df.schema.get("safety") == pl.Boolean
        else _lower.str.contains(r"safety")
    )
    # ... and NFLPlayProcess's _untyped_safety, a safety whatever ESPN typed it (a Sack, a Blocked Punt), dropped after
    untyped_safety = (
        (pl.col("_untyped_safety") == True).fill_null(False) if "_untyped_safety" in df.columns else pl.lit(False)
    )
    off_score = pl.col("type.text").is_in(offense_score_vec) & td_stood  # a kicker_td row met def_score first
    kick_good = _lower.str.contains(r"kick\)")
    kick_failed = _lower.str.contains(r"pat (?:failed|missed|no good)|extra point is (?:no good|blocked)")
    if "xp_attempt" in df.columns and "xp_made" in df.columns:
        kick_good = (pl.col("xp_made") == True).or_(kick_good)  # noqa: E712
        kick_failed = ((pl.col("xp_attempt") == True).and_(pl.col("xp_made") == False)).or_(kick_failed)  # noqa: E712

    play_df = (
        df.with_columns(
            # --- Scoring-attempt EP_start override (must precede EP_end overlays) ---
            # PAT / 2pt / Blocked-PAT plays compute EPA as ``points_value - EP_start``;
            # the model score for those plays is meaningless so we force EP_start = 0.92
            # (the pre-snap expected value of a scoring attempt) before any EP_end
            # branch fires.  Mirrors nfl_pbp.py lines 3496-3511 verbatim.
            EP_start=pl.when(
                pl.col("type.text").is_in(_TRY_TYPES),
            )
            .then(0.92)
            .otherwise(pl.coalesce(again_ep, "EP_start")),
        )
        .with_columns(
            # --- Scoring overlays + turnover sign flips on EP_end ---
            EP_end=pl.when(again_ep.is_not_null())
            .then(again_ep)
            .when(
                (pl.col("type.text").str.to_lowercase().str.contains(r"end of game")).or_(
                    pl.col("type.text").str.to_lowercase().str.contains(r"end of half"),
                ),
            )
            .then(0)
            # Defensive 2pt Conversion
            .when(pl.col("type.text").is_in(["Defensive 2pt Conversion"]))
            .then(-2)
            # Safeties
            .when(def_score.and_(is_safety).or_(untyped_safety))
            .then(-2)
            # Defense TD + Successful Two-Point Conversion
            .when(def_score.and_(two_pt_good))
            .then(-8)
            # Defense TD + Failed Two-Point Conversion
            .when(def_score.and_(two_pt_failed))
            .then(-6)
            # Defense TD + Kick/PAT Missed
            .when(def_score.and_(kick_failed))
            .then(-6)
            # Defense TD + Kick/PAT Good
            .when(def_score.and_(kick_good))
            .then(-7)
            # Defense TD
            .when(def_score)
            .then(-6.92)
            # Offense TD + try returned by the defense for two
            .when(off_score.and_(def_two))
            .then(4)
            # Offense TD + Failed Two-Point Conversion
            .when(off_score.and_(two_pt_failed))
            .then(6)
            # Offense TD + Successful Two-Point Conversion
            .when(off_score.and_(two_pt_good))
            .then(8)
            # Offense Made FG
            .when(
                off_score.and_(pl.col("type.text").str.to_lowercase().str.contains(r"(?i)field goal")).and_(
                    pl.col("type.text").str.to_lowercase().str.contains(r"(?i)good")
                ),
            )
            .then(3)
            # Offense TD + Kick/PAT Missed
            .when(off_score.and_(kick_failed))
            .then(6)
            # Offense TD + Kick/PAT Good
            .when(off_score.and_(kick_good))
            .then(7)
            # Offense TD
            .when(off_score)
            .then(6.92)
            # Extra Point Good
            .when(pl.col("type.text").is_in(["Extra Point Good"]))
            .then(1)
            # Extra Point Missed
            .when(pl.col("type.text").is_in(["Extra Point Missed"]))
            .then(0)
            # Two-Point Conversion Good
            .when(pl.col("type.text").is_in(["Two-Point Conversion Good"]))
            .then(2)
            # Two-Point Conversion Missed
            .when(pl.col("type.text").is_in(["Two-Point Conversion Missed"]))
            .then(0)
            # Two Point Pass/Rush Missed
            .when(
                (pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"])).and_(
                    _lower.str.contains(r"no good") | two_pt_failed,
                ),
            )
            .then(0)
            # Two Point Pass/Rush Good
            .when(pl.col("type.text").is_in(["Two Point Pass", "Two Point Rush"]))
            .then(2)
            # Blocked PAT
            .when(pl.col("type.text").is_in(["Blocked PAT"]))
            .then(0)
            # Flips for Turnovers that aren't kickoffs
            .when(
                ((pl.col("type.text").is_in(end_change_vec)).or_(pl.col("downs_turnover") == True))
                .and_(pl.col("type.text").is_in(kickoff_vec) == False)
                .and_(possession_changed),
            )
            .then(pl.col("EP_end") * -1)
            # Flips for Turnovers that are kickoffs
            .when(pl.col("type.text").is_in(kickoff_turnovers))
            .then(pl.col("EP_end") * -1)
            # Onside kicks
            .when((pl.col("kickoff_onside") == True).and_(pl.col("change_of_pos_team") == True))
            .then(pl.col("EP_end") * -1)
            # Any other kickoff the kicking team recovers (a muff; R810-3): EP_end is the kicker's.
            # NFLPlayProcess flags it as _kicker_recovers; a frame without the flag has none.
            .when(pl.col("type.text").is_in(kickoff_vec) & kicker_recovers)
            .then(pl.col("EP_end") * -1)
            .otherwise(pl.col("EP_end")),
        )
        .with_columns(
            # Group EVERY shift by game_id so concatenated frames don't leak
            # EP across game boundaries.
            lag_EP_end=pl.col("EP_end").shift(1).over("game_id"),
            lag_change_of_pos_team=pl.col("change_of_pos_team").shift(1).over("game_id"),
        )
        .with_columns(
            lag_change_of_pos_team=pl.when(pl.col("lag_change_of_pos_team").is_null())
            .then(False)
            .otherwise(pl.col("lag_change_of_pos_team")),
        )
        .with_columns(
            # A clock-stoppage row (timeout, two-minute warning, end of period)
            # has no state of its own: it inherits the previous play's end EP,
            # sign-flipped when possession changed in between, so its EP_between
            # and EPA are zero by construction and the next play's lag is clean.
            # This must land BEFORE EP_between is derived (a with_columns
            # evaluates against its input frame, so a same-block fix is invisible
            # to EP_between).
            EP_start=pl.when(
                (pl.col("type.text").is_in(clock_stoppage_vec)).and_(
                    pl.col("lag_change_of_pos_team") == False,
                ),
            )
            .then(pl.col("lag_EP_end"))
            .when(
                (pl.col("type.text").is_in(clock_stoppage_vec)).and_(
                    pl.col("lag_change_of_pos_team") == True,
                ),
            )
            .then(-1 * pl.col("lag_EP_end"))
            .otherwise(pl.col("EP_start")),
        )
        .with_columns(
            # A game's first row has no previous play, so nothing moved between plays. ESPN's
            # 2006-2008 feed often drops the opening kickoff, and a first scrimmage play with a
            # penalty in its text then got a null EPA through a null EP_between (ACC-0355).
            EP_between=pl.when(pl.col("lag_EP_end").is_null() & (pl.int_range(pl.len()).over("game_id") == 0))
            .then(0.0)
            .when(pl.col("lag_change_of_pos_team") == True)
            .then(pl.col("EP_start") + pl.col("lag_EP_end"))
            .otherwise(pl.col("EP_start") - pl.col("lag_EP_end")),
        )
        .with_columns(
            EP_start=pl.when(pl.col("type.text").is_in(kickoff_vec))
            .then(pl.col("EP_start_touchback"))
            # N38: the clock-stoppage inheritance above reads ``lag_EP_end``, which
            # after a scoring play is a REALIZED point value (8.0 for a TD plus a
            # successful two-point conversion, 7.0 for a TD plus a PAT), not a
            # field-position expectation.  The timeout / two-minute-warning row that
            # ESPN emits between the score and the kickoff therefore published
            # ``EP_start = EP_end = 8.0``, outside the documented [-7, 7] band.
            # 0.92 is the post-score state this codebase already uses for exactly
            # this row -- ``__process_wpa``'s ``start.ExpScoreDiff`` branch for a
            # clock stoppage with ``lag_scoringPlay``, and the ensuing kickoff's own
            # ``EP_start_touchback`` (~0.87-0.93).  Applied after ``EP_between`` is
            # derived so only the admin row's own EP moves; ``EPA`` stays 0 on it.
            .when(
                (pl.col("type.text").is_in(clock_stoppage_vec)).and_(
                    pl.col("scoring_play").shift(1).over("game_id") == True,
                ),
            )
            .then(0.92)
            .otherwise(pl.col("EP_start")),
        )
        .with_columns(
            EP_end=pl.when(pl.col("type.text").is_in(clock_stoppage_vec))
            .then(pl.col("EP_start"))
            .otherwise(pl.col("EP_end")),
        )
        .with_columns(
            EPA=pl.when(pl.col("type.text").is_in(clock_stoppage_vec) | again_ep.is_not_null())
            .then(0)
            # nflfastR (helper_add_ep_wp.R:710-724) keeps a scoring play's epa (sp == 1), and a good
            # try is sp == 1 though scoring_play leaves the try types out: a try that ends a half
            # realizes its own points, whatever penalty its text carries (a missed one's 0 - 0.92 is
            # -EP_start anyway; R832-3)
            .when((pl.col("end_of_half") == True).and_(pl.col("type.text").is_in(_TRY_TYPES)))
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .when((pl.col("scoring_play") == False).and_(pl.col("end_of_half") == True))
            .then(-1 * pl.col("EP_start"))
            # A dead-ball foul enforced after a good PAT belongs to the next
            # kickoff. EP_between can still include the touchdown's six points
            # (2510310230404), which the kicker must not lose a second time.
            .when(
                (pl.col("type.text") == "Extra Point Good")
                & pl.col("penalty_in_text")
                & _lower.str.contains("enforced between downs", literal=True)
            )
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .when((pl.col("type.text").is_in(kickoff_vec)).and_(pl.col("penalty_in_text") == True))
            .then(pl.col("EP_end") - pl.col("EP_start"))
            .when(
                (pl.col("penalty_in_text") == True)
                .and_(pl.col("type.text").is_in(["Penalty"]) == False)
                .and_(pl.col("type.text").is_in(kickoff_vec) == False),
            )
            .then(pl.col("EP_end") - pl.col("EP_start") + pl.col("EP_between"))
            .otherwise(pl.col("EP_end") - pl.col("EP_start")),
        )
    )

    # Lowercase nflverse aliases for downstream contract parity.
    play_df = play_df.with_columns(
        ep=pl.col("EP_end"),
        epa=pl.col("EPA"),
        ep_start=pl.col("EP_start"),
        ep_end=pl.col("EP_end"),
    )

    # Per-game cumulative EPA totals (shared nflfastR add_ep_variables tail).
    # No-op when the frame lacks the nflverse identity columns (the raw ESPN
    # internal frame carries start.pos_team.id / type.text instead of
    # posteam / play_type) — the totals then simply aren't emitted.
    play_df = _add_epa_running_totals(play_df)

    return play_df


# ---------------------------------------------------------------------------
# WPA derivation (lifted from NFLPlayProcess.__process_wpa)
# ---------------------------------------------------------------------------

_WPA_REQUIRED_COLUMNS: tuple[str, ...] = (
    "game_id",
    "type.text",
    # WP point estimates the orchestrator (or enrich_nfl_pbp) must score first.
    "wp_before",
    "wp_touchback",
    "wp_after",
    # Perspective / flag columns the derivation references.
    "homeTeamId",
    "start.pos_team.id",
    "end.pos_team.id",
    "start.pos_team_receives_2H_kickoff",
    "change_of_pos_team",
    "scoringPlay",
    "kickoff_onside",
    "end_of_half",
    "status_type_completed",
    "pos_score_diff_end",
    "lead_play_type",
    "lead_pos_team",
    "game_play_number",
)


def _next_play(col: pl.Expr, skip: pl.Expr) -> pl.Expr:
    # ``col`` on the first row after this one that is not ``skip``; also NFLPlayProcess's naive WP family
    # Wrap a live null so backward_fill skips only the masked rows. Otherwise a
    # later snap can supply the team for the very next snap's probability.
    live = pl.when(skip).then(None).otherwise(pl.struct(col.alias("value")))
    return live.backward_fill().shift(-1).over("game_id").struct.field("value")


def _wp_placeholder(df: pl.DataFrame) -> pl.Expr:
    # ESPN also calls real plays Unknown (missed FGs, laterals). Only skip
    # quarter markers and untyped try summaries, which have no live state.
    kind = pl.col("type.text")
    if "text" not in df.columns:
        return pl.lit(False)
    label = pl.col("text").cast(pl.String).str.contains(r"(?i)^\s*(start of (the )?\d|extra point\b)")
    return (kind.fill_null("Unknown") == "Unknown") & label.fill_null(False)


def _newest_live_play(df: pl.DataFrame) -> pl.Expr:
    """The newest play of a game in progress: no later play says where it ended. A completed game has none."""
    stop = _wp_placeholder(df) | pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False)
    if "_run_again_ep" in df.columns:  # a try or kickoff a penalty wiped out is no later play
        stop = stop | pl.col("_run_again_ep").is_not_null()
    later = _next_play(pl.lit(True), stop)
    return ~pl.col("status_type_completed").eq(True).fill_null(False) & ~stop & later.is_null()


def _live_try_to_come(df: pl.DataFrame, stoppage: pl.Expr, last_type: pl.Expr) -> pl.Expr:
    """The try a penalty just wiped out in a live game: it is still to be kicked, so it stands on the touchdown's board."""
    if "_run_again_ep" not in df.columns:
        return pl.lit(False)
    live = ~pl.col("status_type_completed").eq(True).fill_null(False)
    newest = pl.col("_run_again_ep").is_not_null() & _next_play(pl.lit(True), stoppage).is_null()
    return live & newest & last_type.str.contains("(?i)touchdown").fill_null(False)


def _value_newest_score(play_df: pl.DataFrame, end_margin: pl.Series, wp_end: np.ndarray, model: Booster) -> None:
    """Value, in place, a live game's newest play when a kickoff follows it: a score, or the end of the first half.

    Any other play ends where ESPN says. After a score ESPN's end is a placeholder (the scorer at a goal line, no
    down), so the page undervalued it by 4 to 5 points until the kickoff came. The value is the kickoff's own: the
    receiver at the touchback spot. A touchdown whose try is still to come is weighed by the try's odds.
    """
    from xgboost import DMatrix

    live = play_df.with_row_index("_i").with_columns(_margin=end_margin).filter(_newest_live_play(play_df))
    if live.is_empty():
        return
    row = live.row(0, named=True)
    seconds, end_home = row["end.TimeSecsRem"], row["end.is_home"]
    if row["_margin"] is None or seconds is None or row["period"] > 4 or (row["period"] == 4 and seconds <= 0):
        return
    lead = row["_margin"] if end_home else -row["_margin"]  # the home team's, before and after the play
    points = lead - (row["pos_score_diff_start"] if row["start.is_home"] else -row["pos_score_diff_start"])
    # a snap the foul wiped out is run again; a safety the foul gave stands
    half_over = row["period"] == 2 and seconds <= 0 and not (row["penalty_no_play"] and not row["scoringPlay"])
    is_try = row["type.text"] in _TRY_TYPES  # a try filed on its own row: good or not, its team kicks off
    if not (half_over or is_try) and (points == 0 or not (row["scoringPlay"] or row["td_play"])):
        return
    scorer_home = points > 0
    # a try to come: (its odds, its points); the odds are those of the board __process_wpa builds for a filed try
    tries = [(1.0, 0)]
    if abs(points) == 6 and not re.search(_ot_wp._FAILED_TRY, row["text"] or ""):
        behind = lead if scorer_home else -lead
        two = behind == -2 or re.search(r"(?i)two-point conversion", row["text"] or "")
        tries = [(0.46, 2), (0.54, 0)] if two else [(0.92, 1), (0.08, 0)]
    kicked_first = row["firstHalfKickoffTeamId"]
    if half_over:
        receiver_home = kicked_first == row["homeTeamId"]
    elif is_try:
        receiver_home = not row["start.is_home"]
    else:
        receiver_home = scorer_home if abs(points) == 2 else not scorer_home  # a safety is kicked to its scorer
    receiver = row["homeTeamId"] if receiver_home else row["awayTeamId"]
    timeouts = (3, 3) if half_over else (row["end.homeTeamTimeouts"], row["end.awayTeamTimeouts"])
    if not receiver_home:
        timeouts = timeouts[::-1]
    flip = 1 if receiver_home == end_home else -1
    view = live.select(pl.all().repeat_by(len(tries)).explode(empty_as_null=True)).with_columns(
        _receives=pl.lit(row["period"] <= 2 and not half_over and kicked_first == receiver),
        _home=pl.lit(receiver_home),
        _spread=pl.col("end.spread_time") * flip,
        _half=pl.lit(1800 if half_over else seconds, dtype=pl.Float64),
        _game=pl.lit(1800 if half_over else row["end.adj_TimeSecsRem"], dtype=pl.Float64),
        _diff=pl.Series([(lead + (k if scorer_home else -k)) * (1 if receiver_home else -1) for _, k in tries]),
        _down=pl.lit(1),
        _distance=pl.lit(10),
        _spot=touchback_yardline_expr(pl.col("season")),
        _own_timeouts=pl.lit(timeouts[0]),
        _their_timeouts=pl.lit(timeouts[1]),
    )
    features = _espn_wp_features(
        view,
        receive_ko_col="_receives",
        spread_time_col="_spread",
        home_col="_home",
        half_sec_col="_half",
        game_sec_col="_game",
        score_diff_col="_diff",
        down_col="_down",
        ydstogo_col="_distance",
        yardline_col="_spot",
        pos_timeouts_col="_own_timeouts",
        def_timeouts_col="_their_timeouts",
    )
    received = model.predict(DMatrix(features, feature_names=WP_SPREAD_FEATURES))
    value = float(np.dot(received, [odds for odds, _ in tries]))
    wp_end[row["_i"]] = value if receiver_home == end_home else 1 - value


def _newest_play_flipped(df: pl.DataFrame) -> pl.Expr:
    """The newest live play of a game in progress, when its end state is the other team's view.

    No later play has started to hand it a board, so after a punt, a turnover or a return its end state
    stands on its own: scored with the end team's margin (``NFLPlayProcess.__process_wpa``) and restated
    for the team that started the play (:func:`calculate_wpa`). A completed game has none. The view is
    read from ``is_home``, which the end features are built on: a touchback can carry the receiver's
    features under the kicking team's ``end.pos_team.id`` (4013263832990).
    """
    newest = _newest_live_play(df)
    view = "is_home" if {"start.is_home", "end.is_home"} <= set(df.columns) else "pos_team.id"
    return newest & (pl.col(f"start.{view}") != pl.col(f"end.{view}"))


def _wp_dead_penalty(stop: pl.Expr, following: tuple[str, ...] | list[str]) -> pl.Expr:
    # A run of dead-ball penalties can separate a TD from its try or the
    # try from its kickoff. Keep live penalty rows elsewhere.
    kind = pl.col("type.text")
    penalty = (kind == "Penalty").fill_null(False)
    return penalty & _next_play(kind.is_in(following).fill_null(False), stop | penalty).fill_null(False)


def _start_team_margin(df: pl.DataFrame) -> pl.Expr:
    """Return the score margin after each play, for the team that started it."""
    # The margin for the team that STARTED the play. For frames without
    # score columns use the end team's margin, negated when the team flipped.
    # A null on either side makes the `==` null, which `when` reads as False -- the
    # bare `.otherwise()` then NEGATED the margin on a row with no possession team
    # and the game-over branch below published wp_after 0.0 for the winner. Null in,
    # null out: the `> 0` / `< 0` tests go null, no game-over branch fires, and the
    # row keeps the model's own wp_after.
    end_team = pl.col("end.pos_team.id" if "end.pos_team.id" in df.columns else "start.pos_team.id")
    margin = (
        pl.when(pl.col("start.pos_team.id") == end_team)
        .then(pl.col("pos_score_diff_end"))
        .when(pl.col("start.pos_team.id").is_not_null().and_(end_team.is_not_null()))
        .then(-pl.col("pos_score_diff_end"))
        .otherwise(None)
    )
    # On safeties and plays with several possession changes the modeled
    # end margin can have the other sign (2311160023008, 4012201194027).
    # Prefer the scoreboard in a known frame and preserve the null guard.
    if {"homeScore", "awayScore"} <= set(df.columns):
        home = pl.col("homeScore").cast(pl.Int64) - pl.col("awayScore").cast(pl.Int64)
        own = pl.col("start.pos_team.id") == pl.col("homeTeamId")
        observed = pl.when(own).then(home).when(~own).then(-home)
        margin = pl.coalesce(pl.when(end_team.is_not_null()).then(observed), margin)
    return margin


def _wp_result(df: pl.DataFrame, stoppage: pl.Expr) -> tuple[pl.Expr, pl.Expr, pl.Expr]:
    """Return the start team's end margin, game-over mask and result."""
    margin = _start_team_margin(df)

    # A completed game may end with an untyped try summary (2312210302906)
    # or timeout. Resolve the last live play, then carry that result through
    # the trailing stoppages without awarding them any WPA.
    number = pl.col("game_play_number")
    last_live = pl.when(~stoppage).then(number).max().over("game_id")
    terminal = pl.col("status_type_completed").eq(True) & (number >= last_live)
    # A level board alone can be a truncated feed. Only the completed
    # header confirms a tie, including preseason games without overtime.
    tie = pl.col("_wp_tied_final").fill_null(False) if "_wp_tied_final" in df.columns else pl.lit(False)
    decided = terminal & ((margin != 0) | tie)
    result = pl.when(tie).then(0.5).when(margin > 0).then(1.0).otherwise(0.0)
    return margin, decided, result


def calculate_wpa(df: pl.DataFrame) -> pl.DataFrame:
    """Derive win probability added (WPA) from pre-scored WP point estimates.

    This is the **derivation half** of ``NFLPlayProcess.__process_wpa`` lifted
    into a shared, model-free function so the same nflfastR-faithful WPA logic
    can be reused by the streaming ``enrich_nfl_pbp`` pipeline and by
    ``__process_wpa`` itself.  It performs **no** model inference — the caller
    must already have scored the per-play WP point estimates
    (``wp_spread.ubj``) for the start / touchback / end feature views and
    attached them as ``wp_before`` / ``wp_touchback`` / ``wp_after``.  This
    mirrors :func:`calculate_epa`, which likewise consumes pre-scored EP point
    estimates and leaves prediction to the orchestrator.

    Derivation rules (mirror the original ``__process_wpa``):

    * **Leading overlay (do not drop):** on a kickoff (``type.text`` in
      ``kickoff_vec``) ``wp_before`` is replaced by ``wp_touchback`` — the
      win-probability scored from the touchback feature view — before any
      other column derives.  This is the WP analogue of the EPA ``0.92``
      scoring-attempt overlay and must fire first.
    * **Try rows:** a standalone try row (``Extra Point Good``, ``Two Point
      Pass``, ``Defensive 2pt Conversion``, ...) takes the ``wp_after`` of the
      touchdown before it (the last play that is not a clock stoppage) as its
      ``wp_before`` when the try is the touchdown's end team's, so the
      touchdown hands over to the try. A clock stoppage just before the try
      inherits too, restated for the team ESPN credits it to, and the try
      still hands over from the touchdown. The model cannot score the try's
      own start state (ESPN's down-0 placeholder). A return or defensive
      touchdown (a ``scoringPlay`` whose end team is the scorer, not its start
      team) hands over only a ``wp_after`` scored for the scorer, as
      ``NFLPlayProcess`` scores it.
    * **Scores before a kickoff:** a try, field goal, safety or touchdown whose
      next real play is a kickoff ends at that kickoff's ``wp_before``, stated
      for the play's own team.
    * A try or kickoff a penalty wiped out (``_run_again_ep``, set by
      ``NFLPlayProcess``) is skipped wherever a clock stoppage is.
    * ``def_wp_before = 1 - wp_before``; ``home_wp_before`` / ``away_wp_before``
      are the posteam->home perspective columns (the offense's ``wp_before``
      flows to home when the start possession team is the home team, otherwise
      to the defense ``def_wp_before``).
    * Every live play ends at the next live play's ``wp_before``, flipped
      if that play belongs to the opponent. Clock stoppages, quarter markers,
      untyped extra-point summaries and dead-ball penalties before a try
      carry no WPA. A completed final play resolves to the game result,
      including 0.5 for a header-confirmed tie (``_wp_tied_final``).
      Keep the model end if there is no next play or if a kickoff follows
      a missing score or an inconsistent scoreboard outside halftime.
    * ``def_wp_after = 1 - wp_after``; ``home_wp_after`` / ``away_wp_after``
      use the **start** possession team for the perspective flip (every
      ``wp_after`` branch above is stated in that team's frame).
    * ``wpa = wp_after - wp_before``.

    **Every** ``shift`` / forward reference is grouped ``.over("game_id")`` so a
    concatenated multi-game frame never leaks WP across game boundaries — the
    ``lead_wp_before`` / ``lead_wp_before2`` shifts and the end-of-game
    last-live-play lookup are all per-game.  This differs from
    ``__process_wpa`` (which runs one game per instance and therefore needs no
    grouping).

    Args:
        df: Play-by-play DataFrame that already carries the WP point estimates
            ``wp_before`` (start feature view), ``wp_touchback`` (touchback
            feature view) and ``wp_after`` (end feature view), plus the
            play-classification / perspective columns ``game_id``,
            ``type.text``, ``homeTeamId``, ``start.pos_team.id``,
            ``end.pos_team.id``, ``start.pos_team_receives_2H_kickoff``,
            ``change_of_pos_team``, ``scoringPlay``, ``kickoff_onside``,
            ``end_of_half``, ``status_type_completed``, ``pos_score_diff_end``,
            ``lead_play_type``, ``lead_pos_team`` and ``game_play_number``.  See
            :data:`_WPA_REQUIRED_COLUMNS`.  This function does **not** score WP
            itself — score it first via :func:`calculate_win_probability` /
            the ``wp_spread`` feature pipeline.

    Returns:
        The input frame with the WPA derivation applied: ``wp_before`` rewritten
        by the kickoff-touchback overlay; ``def_wp_before``, ``home_wp_before``,
        ``away_wp_before``, ``lead_wp_before``, ``lead_wp_before2``, the
        rewritten ``wp_after``, ``def_wp_after``, ``home_wp_after``,
        ``away_wp_after`` and ``wpa`` added; plus first-class lowercase aliases
        ``wp`` (``= wp_before``), ``def_wp`` (``= def_wp_before``), ``home_wp``
        (``= home_wp_before``) and ``away_wp`` (``= away_wp_before``) for
        downstream contract parity (the per-play offense win probability is the
        pre-snap ``wp_before``, matching nflfastR's ``wp`` semantics).

    Raises:
        KeyError: If any column in :data:`_WPA_REQUIRED_COLUMNS` is absent.

    Example:
        For most use cases, call the high-level entry point instead.
        ``enrich_nfl_pbp`` scores WP, derives WPA, and adds EP/EPA/CP/CPOE
        in one shot on any nflverse-shape frame::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp

            pbp = load_nfl_pbp([2023])
            enriched = enrich_nfl_pbp(pbp)
            print(enriched.select("game_id", "wp", "def_wp", "home_wp", "away_wp", "wpa").head())

        ``calculate_wpa`` directly requires ESPN-internal columns
        (``wp_before``, ``wp_touchback``, ``wp_after``, ``homeTeamId``,
        ``start.pos_team.id``, etc.) produced by ``NFLPlayProcess``.  It is
        called internally by ``NFLPlayProcess.__process_wpa`` and by the
        ``enrich_nfl_pbp`` orchestrator — a naked
        ``calculate_wpa(load_nfl_pbp([2023]))`` will raise ``KeyError``
        because those columns are absent from a nflverse frame.

        See Also:
            * `nflfastR`_ -- R package whose WPA derivation this mirrors.
            * `nflreadpy`_ -- Python parity loader for nflverse frames.

        .. _nflfastR: https://www.nflfastr.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    missing = [c for c in _WPA_REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise KeyError(
            "calculate_wpa: input frame is missing required WPA-derivation "
            f"columns: {missing}.  Score the WP point estimates "
            "(wp_before / wp_touchback / wp_after via the wp_spread model) and "
            "classify the plays before calling calculate_wpa."
        )

    # A clock stoppage has no state of its own, nor has a try or kickoff a penalty wiped out (NFLPlayProcess's
    # _run_again_ep): it is run again, so it carries the board across and the plays around it read past it.
    _stoppage = pl.col("type.text").is_in(clock_stoppage_vec).fill_null(False) | _wp_placeholder(df)
    if "_run_again_ep" in df.columns:
        _stoppage = _stoppage | pl.col("_run_again_ep").is_not_null()

    # Materialize once. Inlining the lookahead into every window would
    # evaluate the same group shifts repeatedly for every point estimate.
    df = df.with_columns(
        # A false start that runs out the half is a play before halftime,
        # not a penalty enforced on the third-quarter kickoff (2510090251872).
        _wp_pen_before_kick=_wp_dead_penalty(_stoppage, kickoff_vec) & ~pl.col("end_of_half").fill_null(False),
        _wp_skip=_stoppage | _wp_dead_penalty(_stoppage, _TRY_TYPES),
    )
    _pen_before_kick = pl.col("_wp_pen_before_kick")
    _stoppage = pl.col("_wp_skip")
    _start_pos_score_diff_end, decided, result = _wp_result(df, _stoppage)

    def _last_play(col: str) -> pl.Expr:
        # ``col`` on the last row before this one that is not a stoppage
        return pl.when(_stoppage).then(None).otherwise(pl.col(col)).forward_fill().shift(1).over("game_id")

    # The touchdown before a try row is the last play before it that is not a clock
    # stoppage. Its (model) wp_after is its end state scored for its END team: the try
    # team's own when the touchdown kept its frame, and the scorer's when ESPN flipped a
    # scoring play's end.team to it (a pick-six, a punt return), which __process_wpa
    # scores with the scorer's margin.
    td_start, td_end = _last_play("start.pos_team.id"), _last_play("end.pos_team.id")
    td_kept_frame = td_start == td_end
    # ESPN leaves scoringPlay off a handful of return touchdowns (261126002, 261022011,
    # 271021006, 311204034), and on those rows its score columns do not move either, so
    # the touchdown itself is the signal: the row's type names it, or its text does.
    _td_row = (_last_play("td_play") == True) if "td_play" in df.columns else pl.lit(False)  # noqa: E712
    td_flipped_score = (td_start != td_end) & (
        (_last_play("scoringPlay") == True)  # noqa: E712
        | _td_row.fill_null(False)
        | _last_play("type.text").str.contains("(?i)touchdown").fill_null(False)
    )
    # The row takes it when it is a try of the touchdown's end team, or a stoppage
    # before one. ESPN credits a stoppage to either team (the scorer's timeout after a
    # pick-six sits in the scorer's frame, not the frame of the touchdown row, which started
    # with the other team), so the value is restated for this row's own team.
    is_try = pl.col("type.text").is_in(_TRY_TYPES)
    to_come = _live_try_to_come(df, _stoppage, _last_play("type.text"))
    before_try = (_stoppage & _next_play(is_try, _stoppage)).fill_null(False) | to_come
    try_team = (
        pl.when(is_try | to_come)
        .then(pl.col("start.pos_team.id"))
        .otherwise(_next_play(pl.col("start.pos_team.id"), _stoppage))
    )
    td_wp_after = _last_play("wp_after")

    # A try hands over the same way: its wp_after is the next row's wp_before, restated for
    # the try's team. After a try the next row is the kickoff, whose wp_before is the
    # receiver's touchback view; a try that ends a half hands to the second-half kickoff.
    # The model's own end state scored ESPN's placeholder for the try's end.
    team = pl.col("start.pos_team.id")

    # A penalty walked off on the kickoff spot after the try is dead-ball the same way: the
    # try hands to the kickoff through it, and the penalty row sits on that board. Every
    # penalty in a run before the kickoff counts (261022011 walks off two).
    def _next_live(col: pl.Expr) -> pl.Expr:
        return _next_play(col, _stoppage | _pen_before_kick)

    # the kickoff's wp_before as it will stand once the touchback overlay below has run
    _kick_wb_col = (
        pl.when(pl.col("type.text").is_in(kickoff_vec)).then(pl.col("wp_touchback")).otherwise(pl.col("wp_before"))
        if "wp_touchback" in df.columns
        else pl.col("wp_before")
    )
    kick_team, kick_wb = _next_live(team), _next_live(_kick_wb_col)
    # So does any other score before a kickoff: a field goal, a touchdown whose row tells its try, a safety. The model
    # scored those from ESPN's end state, the scorer on the ball at the 15 or the 65, and put a touchdown's WPA at 0.15
    # where nflverse has 0.055. A play that is no score keeps the model's end: ESPN left out the score between
    # (4007916623683, a spike). Other plays chain through their next live row below.
    is_score = pl.col("scoringPlay").eq(True) | pl.col("type.text").str.contains("(?i)touchdown|field goal good|safety")
    if "td_play" in df.columns:
        is_score = is_score | pl.col("td_play").eq(True)
    model_end = pl.col("wp_after")
    if "pos_score_diff_start" in df.columns:
        # Before score repair, the kickoff board could turn a good kick into a loss (2510310233804).
        # Keep the guard when the feed still omits the points or posts them early. A safety or the
        # other team's return can lower the play's own margin.
        margin = pl.col("pos_score_diff_start")
        kick_margin = _next_live(margin)
        gain = pl.when(kick_team == team).then(kick_margin).otherwise(-kick_margin) - margin
        # ESPN sometimes files a safety to the scorer (2209220222102).
        # Only accept a positive swing if both the safety and the receiving
        # side of the free kick identify that team as the scorer.
        safety = pl.col("type.text").str.contains("(?i)safety")
        gained_two = (kick_team == team) & (gain == 2) & (_start_pos_score_diff_end - margin == 2)
        flipped = team != pl.col("end.pos_team.id")
        # A return TD can already be on the board (2512050212180), or land
        # after the next kickoff starts (4011279173335). The unchanged kick
        # margin fails the direction check below. The model scored the end
        # team, so express that fallback for the team that lost the ball.
        stale_return = (
            flipped
            & pl.col("scoringPlay")
            & pl.col("type.text").str.contains("(?i)touchdown")
            & (kick_team == team)
            & (gain == 0)
            & _next_live(pl.col("type.text").is_in(kickoff_vec))
        )
        model_end = pl.when(stale_return).then(1 - model_end).otherwise(model_end)
        direction = pl.when(flipped).then(gain < 0).otherwise(gain > 0).fill_null(True)
        is_score = is_score & pl.when(safety).then((gain < 0) | gained_two).otherwise(direction)
        # The feed calls some safeties a sack, fumble or punt and omits
        # scoringPlay (2509180271206). Require the two-point loss too.
        if df.schema.get("safety") == pl.Boolean:
            is_score = is_score | (pl.col("safety") & (gain == -2))
    hands_over = (
        (is_try | _pen_before_kick | is_score.fill_null(False))
        & _next_live(pl.col("type.text").is_in(kickoff_vec))
        & team.is_not_null()
        & kick_team.is_not_null()
        & kick_wb.is_not_null()
    )
    kick_board = pl.when(kick_team == team).then(kick_wb).otherwise(1 - kick_wb)
    # Read the next live board after applying the kickoff and try overlays below.
    next_team, next_wb = _next_play(team, _stoppage), _next_play(pl.col("wp_before"), _stoppage)
    # A spike followed by a kickoff can mean ESPN omitted a score (4007916623683).
    # Keep the score guard above, except across halftime where a kickoff is expected.
    chain = pl.col("end_of_half").fill_null(False) | ~_next_live(pl.col("type.text").is_in(kickoff_vec))
    chain = chain & next_wb.is_not_null()

    play_df = (
        df.with_columns(
            # --- Leading overlay: kickoff wp_before uses the touchback view ---
            # Mirrors nfl_pbp.py lines 3964-3967; must fire before the
            # perspective / lead columns derive.
            wp_before=pl.when(decided & _stoppage)
            .then(result)
            .when(pl.col("type.text").is_in(kickoff_vec))
            .then(pl.col("wp_touchback"))
            # A try row starts where the touchdown ended: row N's wp_after is row N+1's
            # wp_before within a possession. The model read the try's placeholder start
            # state (down 0 at the 0 or the 100) as another snap and ran +0.106 above
            # nflfastR's PAT WP on average, where the touchdown's end state (the board
            # with the TD counted, the other team about to receive) sits at -0.002. A
            # timeout between the two scores the same placeholder, so it inherits too,
            # stated for its own team. After a return or defensive touchdown the try is
            # the end team's, and the touchdown's own wp_after (borrowed from the next row
            # below) is this value restated for the team that gave up the score.
            .when(
                (is_try | before_try)
                & (td_end == try_team)
                & (td_kept_frame | td_flipped_score)
                & pl.col("start.pos_team.id").is_not_null()
            )
            .then(pl.when(pl.col("start.pos_team.id") == td_end).then(td_wp_after).otherwise(1 - td_wp_after))
            # A timeout has no state of its own either. nflfastR fills it up from the next play; the model read
            # ESPN's placeholder (down -1 at the 15 after a score) as a snap, up to 0.28 off (4017727953195).
            .when(
                (_pen_before_kick | pl.col("type.text").is_in(clock_stoppage_vec))
                & kick_team.is_not_null()
                & kick_wb.is_not_null()
            )
            .then(kick_board)
            .otherwise(pl.col("wp_before")),
        )
        .with_columns(
            def_wp_before=1 - pl.col("wp_before"),
        )
        .with_columns(
            # Null-guarded like the ``_after`` pair below: a null posteam would hand
            # both sides the defensive complement, and leaving it unguarded here
            # would publish a home_wp_before on a row whose home_wp_after is null.
            home_wp_before=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("wp_before"))
            .when(pl.col("start.pos_team.id").is_not_null())
            .then(pl.col("def_wp_before"))
            .otherwise(None),
            away_wp_before=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("def_wp_before"))
            .when(pl.col("start.pos_team.id").is_not_null())
            .then(pl.col("wp_before"))
            .otherwise(None),
        )
        .with_columns(
            # Group EVERY shift by game_id so concatenated frames don't leak
            # WP across game boundaries.
            lead_wp_before=pl.col("wp_before").shift(-1).over("game_id"),
            lead_wp_before2=pl.col("wp_before").shift(-2).over("game_id"),
        )
        .with_columns(
            # The game-over branches judge the result in the START-possession frame,
            # like every other wp_after branch: pos_score_diff_end is the END team's,
            # and ESPN flips end.team on ~5% of final incompletions (the loser's
            # last throw published home_wp_after 1.0 in 9 of 148 swept games).
            wp_after=pl.when(_stoppage)
            .then(pl.col("wp_before"))
            .when(decided)
            .then(result)
            .when(hands_over)
            .then(kick_board)
            # The next play starts where this one ends, in the START team's
            # frame. ESPN's end.team can flip even on a play that kept the ball.
            .when(chain & (team == next_team))
            .then(next_wb)
            .when(chain & (team != next_team))
            .then(1 - next_wb)
            # Live, with no later play: the end view is the other team's after a turnover, a punt or
            # a return, scored with that team's margin. The start team's is the complement.
            .when(_newest_play_flipped(df))
            .then(1 - model_end)
            .otherwise(model_end),
        )
        .with_columns(
            def_wp_after=1 - pl.col("wp_after"),
        )
        .with_columns(
            # wp_after is stated in the START-possession team's perspective (every
            # branch above takes lead_wp_before or its complement into that frame), so
            # the home/away split keys off start.pos_team.id. Keyed off end.pos_team.id
            # it came out complemented on every possession change (CFB fixed the same
            # code as B7): 70% of the sweep's possession-change rows, 100% of punts.
            # Same null guard as _start_pos_score_diff_end: with a null posteam both
            # the `==` and the `!=` read False, so home AND away took the defensive
            # complement and the pair no longer summed to 1. Null in, null out.
            home_wp_after=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("wp_after"))
            .when(pl.col("start.pos_team.id").is_not_null())
            .then(pl.col("def_wp_after"))
            .otherwise(None),
            away_wp_after=pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId"))
            .then(pl.col("def_wp_after"))
            .when(pl.col("start.pos_team.id").is_not_null())
            .then(pl.col("wp_after"))
            .otherwise(None),
        )
        .with_columns(
            wpa=pl.col("wp_after") - pl.col("wp_before"),
        )
    )

    # First-class lowercase aliases for downstream contract parity.  The
    # per-play offense win probability is the pre-snap ``wp_before`` (matching
    # nflfastR's ``wp`` semantics); the home/away/def variants mirror the
    # ``_before`` perspective columns.
    play_df = play_df.with_columns(
        wp=pl.col("wp_before"),
        def_wp=pl.col("def_wp_before"),
        home_wp=pl.col("home_wp_before"),
        away_wp=pl.col("away_wp_before"),
    )

    # Per-game cumulative rush/pass WPA totals (shared nflfastR
    # add_wp_variables tail).  No-op when the frame lacks the nflverse
    # identity columns (see calculate_epa) — the totals then aren't emitted.
    play_df = _add_wpa_running_totals(play_df)

    return play_df.drop("_wp_pen_before_kick", "_wp_skip")


# ===========================================================================
# enrich_nfl_pbp — nflverse-native EP/EPA/WP/WPA/CP/CPOE/xYAC orchestrator
# ===========================================================================
#
# This is the public, nflverse-shape orchestrator (Task 4a).  Unlike
# ``calculate_epa`` / ``calculate_wpa`` (which consume ESPN-internal columns
# such as ``type.text`` / ``EP_start`` / ``change_of_pos_team``), the
# ``method="lead_diff"`` path derives EPA/WPA *natively* on nflverse columns by
# mirroring nflfastR's ``R/helper_add_ep_wp.R`` (``add_ep_variables`` +
# ``add_wp_variables``).  It must NOT call ``calculate_epa`` / ``calculate_wpa``.
#
# Parity map (R source -> Python):
#   * kickoff feature substitution      -> _apply_feature_substitution
#       (helper_add_ep_wp.R add_ep_variables L351-391: yardline_100 -> 80/75 by
#        season, down -> 1, ydstogo -> 10 for kickoffs; down-NA PAT/2pt rows get
#        the same down/ydstogo + touchback substitution)
#   * EP scoring + start-of-play ``ep``  -> calculate_expected_points (re-scored
#       on the substituted frame; ``ep`` is the start-of-play estimate)
#   * EPA lead-difference + overlays    -> _derive_epa
#       (L589-803: ep filled up per game, home_ep, home_epa = lead(home_ep) -
#        home_ep over game_id, posteam-perspective sign flip, TD/FG/PAT/2pt/
#        safety scoring overlays, end-of-half + OT overlays)
#   * WP from posteam perspective       -> calculate_win_probability
#   * WPA lead-of-home-WP + overlays    -> _derive_wpa
#       (L1074-1184: home_wp/vegas_home_wp posteam->home perspective, end-game
#        final_value, def_wp = 1 - wp, away_wp = 1 - home_wp, home_wpa =
#        lead(home_wp) - home_wp over game_id, wpa posteam-perspective sign flip,
#        kneel/end-game NA overlay)

#: Minimal columns the ``lead_diff`` derivation reads directly (beyond what the
#: scorers validate).  Used for the up-front contract check.
_ENRICH_REQUIRED_COLUMNS: tuple[str, ...] = (
    "game_id",
    "season",
    "posteam",
    "home_team",
    "yardline_100",
    "ydstogo",
    "down",
    "half_seconds_remaining",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
)


def _validate_enrich_input(df: pl.DataFrame) -> None:
    """Raise a clear ``ValueError`` when required contract columns are absent."""
    from sportsdataverse.nfl.model_vars import NFLVERSE_FRAME_CONTRACT

    missing = [c for c in _ENRICH_REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(
            "enrich_nfl_pbp(method='lead_diff') input is missing required columns "
            f"{sorted(missing)}. Expected an nflverse-shape frame matching "
            f"NFLVERSE_FRAME_CONTRACT (got {len(df.columns)} columns). "
            f"Contract reference: {sorted(NFLVERSE_FRAME_CONTRACT)}"
        )


def _apply_feature_substitution(
    df: pl.DataFrame,
    *,
    touchback_yardline: Union[int, None] = None,
) -> pl.DataFrame:
    """Substitute EP model features for kickoffs and down-NA (PAT/2pt) plays.

    Mirrors nflfastR ``add_ep_variables`` (``helper_add_ep_wp.R`` L351-391):
    kickoff plays are scored as if receiving a touchback — ``yardline_100`` set
    to the touchback spot, ``down`` set to 1, ``ydstogo`` set to 10.  The spot
    is the **rule** spot for the season
    (:func:`~sportsdataverse.nfl.model_vars.touchback_yardline`: 80 / 75 / 70
    / 65 — ``nfl-2016-kickoff-touchback-to-25``, ``nfl-2024-dynamic-kickoff``,
    ``nfl-2025-kickoff-touchback-to-35``), not nflfastR's ``ifelse(season <
    2016, 80, 75)``; see ``model_vars.TOUCHBACK_YARDLINE_BY_SEASON`` for the
    measured parity cost on 2024-25 kickoff rows.

    Other plays with a missing ``down`` (PATs, two-point conversions) are
    likewise scored on a 1st-and-10 substitution at the touchback spot so the
    EP model never sees a NA ``down``.  That is deliberately NOT the
    extra-point snap spot (``model_vars.PAT_YARDLINE_PRE_2015`` /
    ``PAT_YARDLINE_POST_2015``, ``nfl-2015-pat-snap-from-15``): nflfastR does
    not run the EP model on a try at all, and :func:`_apply_try_values`
    replaces the proxy's ``ep`` on every try with nflfastR's try value.

    Normal, downed plays are left untouched.  The substitution is written to
    *copies* of the feature columns so the returned frame still carries the
    original raw values for the EPA overlays.

    Args:
        df: nflverse-shape frame with ``season``, ``down``, ``ydstogo``,
            ``yardline_100`` and, optionally, ``kickoff_attempt`` /
            ``play_type``.
        touchback_yardline: Fixed touchback yards-to-endzone overriding the
            per-season rule spot (the spring-football port passes its
            league-season constant).  ``None`` (default) resolves by season.

    Returns:
        ``df`` with ``yardline_100`` / ``down`` / ``ydstogo`` substituted on
        kickoff and down-null rows.
    """
    touchback = (
        pl.lit(touchback_yardline, dtype=pl.Int64)
        if touchback_yardline is not None
        else touchback_yardline_expr(pl.col("season"))
    )

    is_kickoff = pl.lit(False)
    if "kickoff_attempt" in df.columns:
        is_kickoff = is_kickoff | (pl.col("kickoff_attempt") == 1)
    if "play_type" in df.columns:
        is_kickoff = is_kickoff | (pl.col("play_type") == "kickoff")

    needs_sub = is_kickoff | pl.col("down").is_null()

    return df.with_columns(
        pl.when(needs_sub).then(touchback).otherwise(pl.col("yardline_100").cast(pl.Int64)).alias("yardline_100"),
        pl.when(needs_sub).then(pl.lit(1)).otherwise(pl.col("down")).cast(pl.Int64).alias("down"),
        pl.when(needs_sub).then(pl.lit(10)).otherwise(pl.col("ydstogo").cast(pl.Int64)).alias("ydstogo"),
    )


def _is_real_play_expr(df: pl.DataFrame) -> pl.Expr:
    """Boolean expr: row is a real, model-scorable football play.

    nflfastR scores EP/WP only on real plays; marker / timeout rows (``END
    QUARTER``, ``END GAME``, ``Timeout ...``, suspension notices) carry no game
    situation and get NA model output, later inherited via
    ``tidyr::fill(.direction = "up")``.  Operationally a real play has a
    non-null ``down`` OR is a kickoff / extra-point / two-point attempt (those
    legitimately carry a null ``down`` but are still scored), or an ``extra_point``
    play type without the attempt flag (a try :func:`_apply_try_values` values).
    """
    expr = pl.col("down").is_not_null()
    for flag in ("kickoff_attempt", "extra_point_attempt", "two_point_attempt"):
        if flag in df.columns:
            expr = expr | (pl.col(flag) == 1)
    if "play_type" in df.columns:
        expr = expr | (pl.col("play_type") == "extra_point").fill_null(False)
    return expr


#: ``lead_ko`` of nflfastR's ``add_nflscrapr_mutations()``: text of a row that is not a play before a kickoff.
_LEAD_KO_NOT_A_PLAY = (
    r"(injured sf )|(tonight's attendance )|(injury update )|(end quarter)|(timeout)|( captains:)|( captains )"
    r"|( captians:)|( humidity:)|(note - )|( deferred)|(game start )|( game has been suspended)"
)


def _lead_kickoff_expr(df: pl.DataFrame) -> pl.Expr:
    """Boolean expr: the row before a kickoff that nflfastR scores as a kickoff (its ``lead_ko``), or its one fixed row.

    ``add_nflscrapr_mutations()`` sets ``kickoff_attempt = 1`` on the row before a kickoff when that row is
    not a note, timeout or score (no try, field goal or safety result; seasons after 2000): a kickoff
    re-kicked after a penalty, but also a stray note such as "Kickoff hit the skycam wire" or "The game
    has resumed. Total delay ..." (only the bare "The game has resumed." is excluded). It does the same on
    ``2014_02_ATL_CIN`` play 3498. The EP and WP steps see that flag, so ``add_wp_variables`` values the row
    as a kickoff; ``restore_kickoff_attempt()`` puts the published flag back afterward, so it is rebuilt
    here from the published columns, in the frame's row order. A missing input makes the row not one
    (R's ``na = 0``).

    Unlike R it also needs a row without a down, in the next row's quarter, that is not a touchdown. On
    nflverse's play-by-play that changes nothing (none of its 382 ``lead_ko`` rows in 2001-2025 has a down,
    a touchdown or another quarter), but ESPN's play-by-play (:func:`~sportsdataverse.nfl.espn_nfl_pbp_nflverse`)
    has no END QUARTER 2 row before the third quarter's kickoff and can fold a try into a touchdown row, so
    without the guard a half's last snap or a scoring play would be valued as a kickoff.
    """
    needed = {"game_id", "kickoff_attempt", "desc", "season", "down"}
    if not needed <= set(df.columns):
        return pl.lit(False)
    desc = pl.col("desc").cast(pl.Utf8)

    def is_null(col: str) -> pl.Expr:
        return pl.col(col).is_null() if col in df.columns else pl.lit(True)

    safety = (pl.col("safety") == 0) | pl.col("safety").is_null() if "safety" in df.columns else pl.lit(True)
    # a missing quarter or touchdown flag (a note row) does not rule the row out
    same_quarter = pl.lit(True)
    if "qtr" in df.columns:
        same_quarter = (pl.col("qtr") == pl.col("qtr").shift(-1).over("game_id")).fill_null(True)
    not_touchdown = pl.lit(True)
    if "touchdown" in df.columns:
        not_touchdown = (pl.col("touchdown") != 1).fill_null(True)
    lead_ko = (
        (pl.col("kickoff_attempt").shift(-1).over("game_id") == 1)
        & ~desc.str.to_lowercase().str.contains(_LEAD_KO_NOT_A_PLAY)
        & ~desc.str.contains("GAME ", literal=True)
        & ~desc.is_in(["GAME", "Two-Minute Warning", "The game has resumed."])
        & is_null("two_point_conv_result")
        & is_null("extra_point_result")
        & is_null("field_goal_result")
        & safety
        & (pl.col("season") >= LEAD_KO_FIRST_SEASON)
        & pl.col("down").is_null()
        & same_quarter
        & not_touchdown
    ).fill_null(False)
    if "play_id" in df.columns:
        lead_ko = lead_ko | ((pl.col("game_id") == "2014_02_ATL_CIN") & (pl.col("play_id") == 3498)).fill_null(False)
    return lead_ko


def _has_team_play_expr(df: pl.DataFrame) -> pl.Expr:
    """Boolean expr: a real play (:func:`_is_real_play_expr`) with a possession team, where the frame has one."""
    real = _is_real_play_expr(df)
    return real & pl.col("posteam").is_not_null() if "posteam" in df.columns else real


def _wp_valued_expr(df: pl.DataFrame) -> pl.Expr:
    """Boolean expr: row keeps its own ``wp`` (the rows ``add_wp_variables`` values) rather than the next play's.

    A real play (:func:`_is_real_play_expr`), or a kickoff or try as nflfastR finds them
    (:func:`~sportsdataverse.nfl._ot_wp._try_kind_exprs`, :func:`_lead_kickoff_expr`): those include
    tries known only from their formation or text, such as a ``(Pass formation)`` false start before a
    two point try, whose value :func:`_apply_try_kickoff_wp_overlay` sets and nflfastR keeps. A kickoff
    without a quarter is not one (nflfastR's kickoff fix needs ``qtr <= 4``, its overtime model
    ``qtr > 4``), so it takes the next play's value like any other row nflfastR leaves NA. Nor is a note
    with a down but no possession team (a turnover on downs): nobody has the ball to score. A notice right
    before a kickoff keeps its value, as nflfastR's kickoff fix gives it one.
    """
    ko, pat, two = _ot_wp._try_kind_exprs(df)
    kick = ko | _lead_kickoff_expr(df)
    if "qtr" in df.columns:
        kick = kick & pl.col("qtr").is_not_null()
    return _has_team_play_expr(df).fill_null(False) | kick | pat | two


def _fill_up_nonplay(df: pl.DataFrame, cols: tuple[str, ...], *, is_play: Optional[pl.Expr] = None) -> pl.DataFrame:
    """NA the given model-output ``cols`` on non-play rows, then fill UP per game.

    Mirrors nflfastR's ``tidyr::fill(<col>, .direction = "up")`` applied after
    the marker / timeout rows received a NA model score.  Without this the
    streaming pipeline scores those rows through the EP/WP model and produces a
    garbage value (e.g. ``wp`` ~ 0.002 on a timeout), which then poisons the
    ``lead(home_ep)`` / ``lead(home_wp)`` of the *preceding* real play and
    wrecks ``epa`` / ``wpa`` parity.  ``is_play`` overrides which rows keep
    their value (default :func:`_has_team_play_expr`).
    """
    if is_play is None:
        is_play = _has_team_play_expr(df)
    present = [c for c in cols if c in df.columns]
    if not present:
        return df
    df = df.with_columns([pl.when(is_play).then(pl.col(c)).otherwise(None).alias(c) for c in present])
    return df.with_columns([pl.col(c).fill_null(strategy="backward").over("game_id") for c in present])


def _derive_epa(df: pl.DataFrame) -> pl.DataFrame:
    """Derive ``epa`` from start-of-play ``ep`` natively, per nflfastR.

    Mirrors ``add_ep_variables`` EPA block (``helper_add_ep_wp.R`` L589-803):

    * ``ep`` is filled *up* within each game so the last play inherits the
      following play's start-of-play EP (the lead).
    * ``home_ep`` flips ``ep`` to the home-team frame using the (filled-up)
      possession team; ``home_epa = lead(home_ep) - home_ep`` over ``game_id``;
      ``epa`` flips back to the possession-team frame.
    * Scoring overlays replace the lead difference with the realized value:
      touchdown (``7 - ep`` / ``-7 - ep``), made FG (``3 - ep``), made PAT
      (``1 - ep``), good two-point (``2 - ep``), failed PAT (``0 - ep``),
      safety (``±2 - ep``).
    * End-of-half / end-of-game / OT-last-play overlays set ``epa = 0 - ep`` for
      non-scoring plays and NA the ``ep`` / ``epa`` of terminal rows.

    Scoring overlays key on the **nflverse** result columns
    (``field_goal_result == "made"`` / ``extra_point_result == "good"`` /
    ``two_point_conv_result == "success"`` / ``safety == 1``), not the
    ESPN-internal ``field_goal_made`` / ``extra_point_good`` /
    ``two_point_*_good`` / ``safety_team`` flags (which are absent from a
    nflverse frame, leaving the overlays inert and the realized-score EPA
    silently wrong).

    All leads are grouped by ``game_id`` so no value leaks across games.
    """
    grp = "game_id"

    # NA the model-scored ``ep`` on non-play (marker / timeout) rows and fill UP
    # per game (R: tidyr::fill .direction="up") so a real play's lead never
    # reads a garbage marker-row EP.
    df = _fill_up_nonplay(df, ("ep",))

    df = df.with_columns(pl.col("posteam").alias("_tmp_posteam"))
    # fill ep + tmp_posteam UP within each game (R: tidyr::fill .direction="up")
    df = df.with_columns(
        pl.col("ep").fill_null(strategy="backward").over(grp),
        pl.col("_tmp_posteam").fill_null(strategy="backward").over(grp),
    )

    df = df.with_columns(
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("ep"))
        .otherwise(-pl.col("ep"))
        .alias("_home_ep")
    )
    df = df.with_columns((pl.col("_home_ep").shift(-1).over(grp) - pl.col("_home_ep")).alias("_home_epa"))
    df = df.with_columns(
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("_home_epa"))
        .otherwise(-pl.col("_home_epa"))
        .alias("epa")
    )

    def _has(col: str) -> bool:
        return col in df.columns

    # --- scoring overlays (each conditional on the realized scoring result) ---
    # Touchdown
    if _has("td_team"):
        df = df.with_columns(
            pl.when(pl.col("td_team").is_not_null() & (pl.col("td_team") == pl.col("posteam")))
            .then(7.0 - pl.col("ep"))
            .when(pl.col("td_team").is_not_null() & (pl.col("td_team") != pl.col("posteam")))
            .then(-7.0 - pl.col("ep"))
            .otherwise(pl.col("epa"))
            .alias("epa")
        )

    # nflverse-name realized-result predicates (the ESPN-internal *_made /
    # *_good / safety_team flags are absent from a nflverse frame).  Use
    # ``eq_missing`` / ``fill_null`` so a NULL result column yields ``False``
    # (not Kleene-NULL) — a NULL would otherwise poison the conjunction and
    # silently drop the overlay.
    _no_td = pl.col("td_team").is_null() if _has("td_team") else pl.lit(True)
    _fg_made = pl.col("field_goal_result").eq_missing("made") if _has("field_goal_result") else pl.lit(False)
    _xp_good = pl.col("extra_point_result").eq_missing("good") if _has("extra_point_result") else pl.lit(False)
    _two_good = (
        pl.col("two_point_conv_result").eq_missing("success") if _has("two_point_conv_result") else pl.lit(False)
    )
    _xp_failed = (
        pl.col("extra_point_result").is_in(["failed", "blocked", "aborted"]).fill_null(False)
        if _has("extra_point_result")
        else pl.lit(False)
    )
    _two_failed = (
        pl.col("two_point_conv_result").eq_missing("failure") if _has("two_point_conv_result") else pl.lit(False)
    )

    # Offense field goal (made) -> 3 - ep
    if _has("field_goal_result"):
        df = df.with_columns(pl.when(_no_td & _fg_made).then(3.0 - pl.col("ep")).otherwise(pl.col("epa")).alias("epa"))

    # Offense extra point (good) -> 1 - ep
    if _has("extra_point_result"):
        df = df.with_columns(
            pl.when(_no_td & ~_fg_made & _xp_good).then(1.0 - pl.col("ep")).otherwise(pl.col("epa")).alias("epa")
        )

    # Offense two-point conversion (success) -> 2 - ep
    if _has("two_point_conv_result"):
        df = df.with_columns(
            pl.when(_no_td & ~_fg_made & ~_xp_good & _two_good)
            .then(2.0 - pl.col("ep"))
            .otherwise(pl.col("epa"))
            .alias("epa")
        )

    # Failed PAT / failed two-point -> 0 - ep
    if _has("extra_point_result") or _has("two_point_conv_result"):
        df = df.with_columns(
            pl.when(_no_td & ~_fg_made & ~_xp_good & ~_two_good & (_xp_failed | _two_failed))
            .then(0.0 - pl.col("ep"))
            .otherwise(pl.col("epa"))
            .alias("epa")
        )

    # Defensive two-point conversion (opponent scores) -> -2 - ep
    if _has("defensive_two_point_conv"):
        df = df.with_columns(
            pl.when(pl.col("defensive_two_point_conv") == 1)
            .then(-2.0 - pl.col("ep"))
            .otherwise(pl.col("epa"))
            .alias("epa")
        )

    # Safety (nflverse: safety == 1; the possession team conceded, so the
    # defense scores -> posteam-frame epa = -2 - ep). nflfastR's companion
    # `safety_team == posteam -> +2 - ep` branch is unreachable: safety_team is
    # derived as the scoring (defending) team, never the posteam, so it is
    # intentionally omitted here.
    if _has("safety"):
        df = df.with_columns(
            pl.when(pl.col("safety") == 1).then(-2.0 - pl.col("ep")).otherwise(pl.col("epa")).alias("epa")
        )

    # --- end-of-half / end-of-game / OT overlays ---
    if _has("desc"):
        df = df.with_columns(
            pl.when(pl.col("desc").str.to_lowercase().str.contains(r"(?:end of game)|(?:end game)"))
            .then(pl.lit(1))
            .otherwise(pl.lit(0))
            .alias("_end_game")
        )
    else:
        df = df.with_columns(pl.lit(0).alias("_end_game"))

    if _has("qtr") and _has("sp"):
        next_qtr = pl.col("qtr").shift(-1).over(grp)
        next_desc = pl.col("desc").shift(-1).over(grp) if _has("desc") else pl.lit(None, dtype=pl.Utf8)
        next_end_game = pl.col("_end_game").shift(-1).over(grp)
        play_type_ok = pl.col("play_type").is_not_null() if _has("play_type") else pl.lit(True)

        end_half = (
            (
                (pl.col("qtr") == 2) & ((next_qtr == 3) | (next_desc == pl.lit("END QUARTER 2")))
                | (pl.col("qtr") == 4)
                & ((next_qtr == 5) | (next_desc == pl.lit("END QUARTER 4")) | (next_end_game == 1))
            )
            & (pl.col("sp") == 0)
            & play_type_ok
        )
        df = df.with_columns(pl.when(end_half).then(0.0 - pl.col("ep")).otherwise(pl.col("epa")).alias("epa"))
        # last play of OT
        ot_last = (pl.col("qtr") > 4) & (next_end_game == 1) & (pl.col("sp") == 0)
        df = df.with_columns(pl.when(ot_last).then(0.0 - pl.col("ep")).otherwise(pl.col("epa")).alias("epa"))

    if _has("desc"):
        df = df.with_columns(
            pl.when(pl.col("desc") == pl.lit("END QUARTER 2")).then(None).otherwise(pl.col("epa")).alias("epa"),
        )
    df = df.with_columns(
        pl.when(pl.col("_end_game") == 1).then(None).otherwise(pl.col("epa")).alias("epa"),
        pl.when(pl.col("_end_game") == 1).then(None).otherwise(pl.col("ep")).alias("ep"),
    )
    if _has("desc"):
        df = df.with_columns(
            pl.when(pl.col("desc") == pl.lit("END QUARTER 2")).then(None).otherwise(pl.col("ep")).alias("ep"),
        )

    df = df.drop([c for c in ("_tmp_posteam", "_home_ep", "_home_epa", "_end_game") if c in df.columns])

    # Per-game cumulative EPA totals (add_ep_variables L735-801) — computed on
    # the FINAL ``epa`` (post end-of-half / end-of-game overlays), matching the
    # R mutate order.
    return _add_epa_running_totals(df)


def _derive_qb_epa(df: pl.DataFrame) -> pl.DataFrame:
    """Add ``qb_epa`` — EPA crediting the QB on completed-pass-then-fumble plays.

    Mirrors nflfastR's ``add_qb_epa`` (``helper_additional_functions.R``).  On
    every play ``qb_epa == epa`` EXCEPT plays where the receiver caught the ball
    and *then* lost a fumble (``complete_pass == 1 & fumble_lost == 1``).  Those
    plays are RE-SPOTTED as if the receiver had simply been tackled at the
    fumble spot (no turnover): the post-completion game state is recomputed
    (``yardline_100 -= yards_gained`` for the air+YAC gain, ``down`` / ``ydstogo``
    incl. first-down resets, turnover-on-downs → possession change with field /
    timeout flip, goal-line ``ydstogo`` clamp), EP is re-scored with the existing
    :func:`calculate_expected_points`, and ``qb_epa = ep_respotted - ep_before``
    (negated when the re-spot is a turnover on downs).  The QB thereby gets
    credit for the completion + YAC and is NOT penalized for the fumble turnover.

    The function is a no-op-shaped addition: on every play *not* matching the
    fumble condition (or when the required columns are absent), ``qb_epa == epa``
    exactly.  ``qb_epa`` is float64 and null-safe (null wherever ``epa`` is null).

    Args:
        df: Enriched frame carrying start-of-play ``ep`` and possession-team
            ``epa`` (i.e. post-:func:`_derive_epa`), plus the nflverse columns
            ``complete_pass``, ``fumble_lost``, ``yards_gained``, ``down``,
            ``ydstogo``, ``yardline_100``, ``half_seconds_remaining``,
            ``posteam_timeouts_remaining``, ``defteam_timeouts_remaining``,
            ``season``, ``posteam``, ``home_team`` (``roof`` optional).

    Returns:
        ``df`` with a ``qb_epa`` column added (float64).
    """
    import sportsdataverse.nfl.ep_wp as _self

    df = df.drop([c for c in ("qb_epa",) if c in df.columns])

    required = ("complete_pass", "fumble_lost", "yards_gained", "ep", "epa", "down", "posteam", "defteam")
    if any(c not in df.columns for c in required):
        # Required inputs absent — qb_epa is exactly epa (faithful no-op fallback).
        return df.with_columns(pl.col("epa").cast(pl.Float64).alias("qb_epa"))

    # Stable join key independent of play_id uniqueness.
    df = df.with_row_index("_qbepa_idx")

    fumbles = df.filter(
        (pl.col("complete_pass") == 1)
        & (pl.col("fumble_lost") == 1)
        & pl.col("epa").is_not_null()
        & pl.col("down").is_not_null()
    )

    if fumbles.height == 0:
        return df.drop("_qbepa_idx").with_columns(pl.col("epa").cast(pl.Float64).alias("qb_epa"))

    # Re-spot the play as if the receiver were tackled at the fumble spot.
    respotted = (
        fumbles.with_columns(
            # The play consumed ~6 seconds before the fumble was recovered.
            pl.when(pl.col("half_seconds_remaining") <= 6)
            .then(pl.lit(0.0))
            .otherwise(pl.col("half_seconds_remaining").cast(pl.Float64) - 6.0)
            .alias("half_seconds_remaining"),
            pl.col("down").cast(pl.Float64).alias("down"),
            pl.col("posteam_timeouts_remaining").alias("_pos_to_pre"),
            pl.col("defteam_timeouts_remaining").alias("_def_to_pre"),
            pl.col("posteam").alias("_posteam_pre"),
            pl.col("defteam").alias("_defteam_pre"),
            pl.col("ep").alias("_ep_old"),
        )
        # New yard line from the play result.
        .with_columns((pl.col("yardline_100") - pl.col("yards_gained")).alias("yardline_100"))
        # New down: 1st down if the gain made the sticks, else down + 1.
        .with_columns(
            pl.when(pl.col("yards_gained") >= pl.col("ydstogo"))
            .then(pl.lit(1.0))
            .otherwise(pl.col("down") + 1.0)
            .alias("down")
        )
        # down == 5 → turnover on downs at the fumble spot → possession change.
        .with_columns(
            pl.when(pl.col("down") == 5).then(pl.lit(1)).otherwise(pl.lit(0)).alias("_change"),
        )
        .with_columns(
            pl.when(pl.col("down") == 5).then(pl.lit(1.0)).otherwise(pl.col("down")).alias("down"),
        )
        # ydstogo: 10 on a fresh first down, else what's left after the gain.
        .with_columns(
            pl.when(pl.col("down") == 1)
            .then(pl.lit(10.0))
            .otherwise(pl.col("ydstogo") - pl.col("yards_gained"))
            .alias("ydstogo"),
        )
        # Possession change → 10 yards to go, flip field + timeouts.
        .with_columns(
            pl.when(pl.col("_change") == 1).then(pl.lit(10.0)).otherwise(pl.col("ydstogo")).alias("ydstogo"),
            pl.when(pl.col("_change") == 1)
            .then(100 - pl.col("yardline_100"))
            .otherwise(pl.col("yardline_100"))
            .alias("yardline_100"),
            pl.when(pl.col("_change") == 1)
            .then(pl.col("_def_to_pre"))
            .otherwise(pl.col("_pos_to_pre"))
            .alias("posteam_timeouts_remaining"),
            pl.when(pl.col("_change") == 1)
            .then(pl.col("_pos_to_pre"))
            .otherwise(pl.col("_def_to_pre"))
            .alias("defteam_timeouts_remaining"),
            # Flip possession too: calculate_expected_points derives features from
            # posteam/home_team, so a turnover-on-downs re-spot must score from the
            # NEW possessing team's perspective (then -ep negates back below).
            pl.when(pl.col("_change") == 1)
            .then(pl.col("_defteam_pre"))
            .otherwise(pl.col("_posteam_pre"))
            .alias("posteam"),
            pl.when(pl.col("_change") == 1)
            .then(pl.col("_posteam_pre"))
            .otherwise(pl.col("_defteam_pre"))
            .alias("defteam"),
        )
        # Goal-line clamp: can't have more yards to go than yards to the end zone.
        .with_columns(
            pl.when(pl.col("yardline_100") < pl.col("ydstogo"))
            .then(pl.col("yardline_100"))
            .otherwise(pl.col("ydstogo"))
            .alias("ydstogo"),
        )
        .with_columns(pl.col("down").cast(pl.Int64).alias("down"))
    )

    # Re-score EP on the re-spotted state with the existing scorer.
    scored = _self.calculate_expected_points(
        respotted.drop([c for c in ("ep", *_EP_CLASS_NAMES) if c in respotted.columns])
    )

    fixed = scored.select(
        pl.col("_qbepa_idx"),
        (pl.when(pl.col("_change") == 1).then(-pl.col("ep")).otherwise(pl.col("ep")) - pl.col("_ep_old")).alias(
            "_fixed_epa"
        ),
    )

    df = df.join(fixed, on="_qbepa_idx", how="left").with_columns(
        pl.coalesce(pl.col("_fixed_epa"), pl.col("epa")).cast(pl.Float64).alias("qb_epa")
    )

    return df.drop([c for c in ("_qbepa_idx", "_fixed_epa") if c in df.columns])


def _wp_team(scored: pl.Expr) -> pl.Expr:
    """The possession team ``wp`` is relative to: ``posteam`` on ``scored`` rows, filled up per game.

    nflfastR ``add_wp_variables`` (#606) nulls ``tmp_posteam`` wherever the model ``wp`` is NA or
    ``posteam`` is NA and fills it up with ``wp``, so ``home_wp`` / ``wpa`` of a non-play row are
    oriented by the team of the row its ``wp`` came from, never by the row's own stale ``posteam``.
    """
    return (
        pl.when(scored & pl.col("posteam").is_not_null())
        .then(pl.col("posteam"))
        .otherwise(None)
        .fill_null(strategy="backward")
        .over("game_id")
    )


def _derive_wpa(df: pl.DataFrame, *, keep_wp_team: bool = False) -> pl.DataFrame:
    """Derive home/away/def WP and ``wpa`` natively, per nflfastR.

    Mirrors ``add_wp_variables`` tail (``helper_add_ep_wp.R`` L1074-1184):

    * ``wp`` / ``vegas_wp`` filled *up* within each game; the team they are relative
      to is filled up from the same rows (:func:`_wp_team`), so a non-play row with a
      stale or NA ``posteam`` is oriented by the play its ``wp`` came from.
    * ``home_wp`` / ``vegas_home_wp`` flip the possession-team WP into the home
      frame (``wp`` if ``posteam == home_team`` else ``1 - wp``).
    * On the end-of-game row both are set to ``final_value`` (1 / 0 / 0.5 by
      final score); ``away_wp = 1 - home_wp``; ``def_wp = 1 - wp``.
    * ``home_wpa = lead(home_wp) - home_wp`` over ``game_id``; ``wpa`` flips into
      the possession-team frame (``home_wpa`` if ``posteam == home_team`` else
      ``-home_wpa``).  Kneels and end-of-game rows get NA ``wpa`` / ``vegas_wpa``.

    All leads are grouped by ``game_id`` so no value leaks across games.

    Args:
        df: nflverse-shape play-by-play with model ``wp`` / ``vegas_wp``.
        keep_wp_team: Keep the team ``wp`` is relative to as ``_wp_team`` so
            :func:`_add_wp_post` orients ``*_wp_post`` by the same team (nflfastR
            ``tmp_posteam``) instead of re-deriving it after the fill-up.
    """
    grp = "game_id"

    # The team ``wp`` belongs to, taken from the same row ``wp`` is filled from (nflfastR #606): a
    # non-play row (END QUARTER 2, a delay note) can carry a stale ``posteam`` while its filled-up
    # ``wp`` is the next play's, which belongs to the other team. Computed before the fill-up,
    # while the non-play rows still hold their own model score.
    valued = _wp_valued_expr(df)
    df = df.with_columns(_wp_team(valued & pl.col("wp").is_not_null()).alias("_tmp_posteam"))

    # NA the model-scored ``wp`` / ``vegas_wp`` on non-play (marker / timeout)
    # rows and fill UP per game (R: tidyr::fill .direction="up") so a real
    # play's lead never reads a garbage marker-row WP.
    df = _fill_up_nonplay(df, ("wp", "vegas_wp"), is_play=valued)

    df = df.with_columns(
        pl.col("wp").fill_null(strategy="backward").over(grp),
        pl.col("vegas_wp").fill_null(strategy="backward").over(grp),
    )

    df = df.with_columns(
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("wp"))
        .otherwise(1.0 - pl.col("wp"))
        .alias("home_wp"),
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("vegas_wp"))
        .otherwise(1.0 - pl.col("vegas_wp"))
        .alias("vegas_home_wp"),
    )

    if "desc" in df.columns:
        df = df.with_columns(
            pl.when(pl.col("desc").str.to_lowercase().str.contains(r"(?:end of game)|(?:end game)"))
            .then(pl.lit(1))
            .otherwise(pl.lit(0))
            .alias("_end_game")
        )
    else:
        df = df.with_columns(pl.lit(0).alias("_end_game"))

    if "home_score" in df.columns and "away_score" in df.columns:
        final_value = (
            pl.when(pl.col("home_score") > pl.col("away_score"))
            .then(1.0)
            .when(pl.col("away_score") > pl.col("home_score"))
            .then(0.0)
            .otherwise(0.5)
        )
        df = df.with_columns(
            pl.when(pl.col("_end_game") == 1).then(final_value).otherwise(pl.col("home_wp")).alias("home_wp"),
            pl.when(pl.col("_end_game") == 1)
            .then(final_value)
            .otherwise(pl.col("vegas_home_wp"))
            .alias("vegas_home_wp"),
        )

    df = df.with_columns(
        (1.0 - pl.col("home_wp")).alias("away_wp"),
        pl.when(pl.col("_end_game") == 1).then(None).otherwise(pl.col("vegas_wp")).alias("vegas_wp"),
        pl.when(pl.col("_end_game") == 1).then(None).otherwise(pl.col("wp")).alias("wp"),
    )
    df = df.with_columns((1.0 - pl.col("wp")).alias("def_wp"))

    # WPA: lead of home WP, flipped into possession-team frame.  nflfastR keeps
    # ``vegas_home_wpa`` as a public column (add_wp_variables L1153) — the plain
    # home-frame lead difference, deliberately NOT NA'd on kneel/end-of-game
    # rows (only ``wpa`` / ``vegas_wpa`` are) — while ``home_wpa`` "isn't saved".
    df = df.with_columns(
        (pl.col("vegas_home_wp").shift(-1).over(grp) - pl.col("vegas_home_wp"))
        .cast(pl.Float64)
        .alias("vegas_home_wpa"),
        (pl.col("home_wp").shift(-1).over(grp) - pl.col("home_wp")).alias("_home_wpa"),
    )
    df = df.with_columns(
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("vegas_home_wpa"))
        .otherwise(-pl.col("vegas_home_wpa"))
        .alias("vegas_wpa"),
        pl.when(pl.col("_tmp_posteam") == pl.col("home_team"))
        .then(pl.col("_home_wpa"))
        .otherwise(-pl.col("_home_wpa"))
        .alias("wpa"),
    )

    if "desc" in df.columns:
        kneel_or_end = pl.col("desc").str.to_lowercase().str.contains(r"(?:\skneels\s)|(?:end of game)|(?:end game)")
        df = df.with_columns(
            pl.when(kneel_or_end).then(None).otherwise(pl.col("vegas_wpa")).alias("vegas_wpa"),
            pl.when(kneel_or_end).then(None).otherwise(pl.col("wpa")).alias("wpa"),
        )

    if keep_wp_team:
        df = df.rename({"_tmp_posteam": "_wp_team"})
    df = df.drop([c for c in ("_tmp_posteam", "_end_game", "_home_wpa") if c in df.columns])

    # Per-game cumulative rush/pass WPA totals (add_wp_variables L1252-1324) —
    # computed on the FINAL ``wpa`` (post kneel / end-of-game NA overrides),
    # matching the R mutate order.
    return _add_wpa_running_totals(df)


# ---------------------------------------------------------------------------
# Air / YAC EPA-WPA column family + per-game running totals
# (nflfastR helper_add_ep_wp.R — add_air_yac_ep[_variables],
#  add_air_yac_wp[_variables], and the totals blocks of add_ep_variables /
#  add_wp_variables)
# ---------------------------------------------------------------------------

#: Average seconds elapsed on a pass play; subtracted from the clock before the
#: air-yards EP / WP re-score (nflfastR ``helper_add_ep_wp.R``, same literal in
#: both the air-yac EP and air-yac WP functions).
_PASS_TIME_ELAPSED: float = 5.704673

#: Probability a touchdown's try adds the extra point, by season (nflfastR master
#: ``conversion_value()``): the end-zone catch in the air-WP state is valued as
#: ``p * WP(after 7) + (1 - p) * WP(after 6)``.
_AIR_TD_CONVERSION: tuple[tuple[int, float], ...] = ((2014, 0.99), (2022, 0.94))
_AIR_TD_CONVERSION_LATER: float = 0.96

#: Yardline the other team starts from after the try's kickoff, by kickoff-rule regime
#: (nflfastR master ``wp_kickoff_start()``, ``wp_vegas_model$kick_start`` with
#: breaks ``ot_kick_first = c(2011, 2016, 2024, 2025)``): fitted, not a rule spot.
_AIR_TD_KICK_START_BREAKS: tuple[int, ...] = (2011, 2016, 2024, 2025)
_AIR_TD_KICK_START: tuple[float, ...] = (72.0, 78.0, 75.0, 70.0, 69.0)

#: Per-game running totals emitted by the ``add_ep_variables`` tail (L735-801).
_EPA_RUNNING_TOTAL_COLS: tuple[str, ...] = (
    "total_home_epa",
    "total_away_epa",
    "total_home_rush_epa",
    "total_away_rush_epa",
    "total_home_pass_epa",
    "total_away_pass_epa",
)

#: Per-game running totals emitted by the ``add_wp_variables`` tail
#: (L1252-1324).  nflfastR has NO ``total_home_wpa`` / ``total_away_wpa`` —
#: only the rush/pass splits.
_WPA_RUNNING_TOTAL_COLS: tuple[str, ...] = (
    "total_home_rush_wpa",
    "total_away_rush_wpa",
    "total_home_pass_wpa",
    "total_away_pass_wpa",
)

#: Public air/YAC EPA family columns (``add_air_yac_ep_variables``).  The
#: intermediate signed columns the R computes (``home_team_comp_air_epa`` etc.)
#: are folded into the cumulative expressions and never materialized — the
#: published nflverse play-by-play drops them, so this is the shipped surface.
_AIR_YAC_EPA_COLS: tuple[str, ...] = (
    "air_epa",
    "yac_epa",
    "comp_air_epa",
    "comp_yac_epa",
    "total_home_comp_air_epa",
    "total_away_comp_air_epa",
    "total_home_comp_yac_epa",
    "total_away_comp_yac_epa",
    "total_home_raw_air_epa",
    "total_away_raw_air_epa",
    "total_home_raw_yac_epa",
    "total_away_raw_yac_epa",
)

#: Public air/YAC WPA family columns (``add_air_yac_wp_variables``) — exact
#: WPA mirrors of :data:`_AIR_YAC_EPA_COLS`.
_AIR_YAC_WPA_COLS: tuple[str, ...] = tuple(c.replace("epa", "wpa") for c in _AIR_YAC_EPA_COLS)

#: §5 input columns ``_derive_air_yac_epa`` needs; when any is absent the
#: family is emitted as all-null Float64 (schema-stable degradation).
_AIR_YAC_EPA_REQUIRED: tuple[str, ...] = (
    "game_id",
    "air_yards",
    "play_type",
    "yardline_100",
    "ydstogo",
    "down",
    "half_seconds_remaining",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
    "posteam",
    "home_team",
    "away_team",
    "season",
    "ep",
    "epa",
    "complete_pass",
    "penalty",
    "yards_after_catch",
    "two_point_attempt",
)

#: §5 input columns ``_derive_air_yac_wpa`` needs (same degradation rule).
_AIR_YAC_WPA_REQUIRED: tuple[str, ...] = (
    "game_id",
    "season",
    "air_yards",
    "play_type",
    "yardline_100",
    "ydstogo",
    "down",
    "half_seconds_remaining",
    "game_seconds_remaining",
    "qtr",
    "score_differential",
    "posteam_timeouts_remaining",
    "defteam_timeouts_remaining",
    "posteam",
    "home_team",
    "away_team",
    "wp",
    "wpa",
    "complete_pass",
    "penalty",
    "yards_after_catch",
    "two_point_attempt",
)


def _r_ifelse(
    cond: pl.Expr,
    if_true: Union[pl.Expr, float, None],
    if_false: Union[pl.Expr, float, None],
) -> pl.Expr:
    """``dplyr::if_else`` semantics: a null condition yields null.

    polars' ``when/then/otherwise`` sends a Kleene-null condition down the
    ``otherwise`` branch, which silently rewrites R's NA-propagation into the
    false branch — this helper restores the R behavior.
    """
    return pl.when(cond.is_null()).then(None).when(cond).then(if_true).otherwise(if_false)


def _signed_to_team(value: pl.Expr, team_col: str) -> pl.Expr:
    """nflfastR's signed-then-zeroed team attribution, as one expression.

    ``dplyr::if_else(posteam == <team>, v, -v)`` followed by ``NA -> 0`` —
    a null ``posteam`` or null ``v`` contributes ``0`` to the cumulative
    totals (R L745-753 and the equivalent blocks in the air/yac functions).
    """
    return (
        pl.when(pl.col("posteam") == pl.col(team_col))
        .then(value)
        .when(pl.col("posteam") != pl.col(team_col))
        .then(-value)
        .otherwise(None)
        .fill_null(0.0)
        .cast(pl.Float64)
    )


def _add_epa_running_totals(df: pl.DataFrame) -> pl.DataFrame:
    """Add the per-game cumulative EPA totals (nflfastR ``add_ep_variables`` tail).

    Ports L735-801 of ``helper_add_ep_wp.R``: ``home_team_epa`` /
    ``away_team_epa`` flip ``epa`` into the home/away frame (NA -> 0), the
    rush/pass gates zero everything except ``play_type == "run"`` /
    ``"pass"`` rows (NA ``play_type`` -> 0), and each series is ``cumsum``'d
    **within** ``game_id``.  The single shared implementation is called from
    both :func:`_derive_epa` (nflverse lead_diff path) and
    :func:`calculate_epa` (ESPN construction path).

    Requires ``game_id`` / ``posteam`` / ``home_team`` / ``away_team`` /
    ``play_type`` / ``epa``; when any is absent (e.g. the ESPN internal frame,
    which carries ``start.pos_team.id`` / ``type.text`` instead) the frame is
    returned unchanged.
    """
    required = ("game_id", "posteam", "home_team", "away_team", "play_type", "epa")
    if any(c not in df.columns for c in required):
        return df
    df = df.drop([c for c in _EPA_RUNNING_TOTAL_COLS if c in df.columns])

    epa = pl.col("epa").cast(pl.Float64)
    home_epa = _signed_to_team(epa, "home_team")
    away_epa = _signed_to_team(epa, "away_team")
    is_run = pl.col("play_type") == "run"
    is_pass = pl.col("play_type") == "pass"
    home_rush = _r_ifelse(is_run, home_epa, 0.0).fill_null(0.0)
    away_rush = _r_ifelse(is_run, away_epa, 0.0).fill_null(0.0)
    home_pass = _r_ifelse(is_pass, home_epa, 0.0).fill_null(0.0)
    away_pass = _r_ifelse(is_pass, away_epa, 0.0).fill_null(0.0)

    return df.with_columns(
        home_epa.cum_sum().over("game_id").alias("total_home_epa"),
        away_epa.cum_sum().over("game_id").alias("total_away_epa"),
        home_rush.cum_sum().over("game_id").cast(pl.Float64).alias("total_home_rush_epa"),
        away_rush.cum_sum().over("game_id").cast(pl.Float64).alias("total_away_rush_epa"),
        home_pass.cum_sum().over("game_id").cast(pl.Float64).alias("total_home_pass_epa"),
        away_pass.cum_sum().over("game_id").cast(pl.Float64).alias("total_away_pass_epa"),
    )


def _add_wpa_running_totals(df: pl.DataFrame) -> pl.DataFrame:
    """Add the per-game cumulative rush/pass WPA totals (``add_wp_variables`` tail).

    Ports L1252-1324 of ``helper_add_ep_wp.R``.  Identical structure to
    :func:`_add_epa_running_totals` but on ``wpa``, and — matching nflfastR —
    emitting ONLY the rush/pass splits (there is no ``total_home_wpa``).
    Called from both :func:`_derive_wpa` and :func:`calculate_wpa`; returns
    the frame unchanged when the nflverse input columns are absent.
    """
    required = ("game_id", "posteam", "home_team", "away_team", "play_type", "wpa")
    if any(c not in df.columns for c in required):
        return df
    df = df.drop([c for c in _WPA_RUNNING_TOTAL_COLS if c in df.columns])

    wpa = pl.col("wpa").cast(pl.Float64)
    home_wpa = _signed_to_team(wpa, "home_team")
    away_wpa = _signed_to_team(wpa, "away_team")
    is_run = pl.col("play_type") == "run"
    is_pass = pl.col("play_type") == "pass"
    home_rush = _r_ifelse(is_run, home_wpa, 0.0).fill_null(0.0)
    away_rush = _r_ifelse(is_run, away_wpa, 0.0).fill_null(0.0)
    home_pass = _r_ifelse(is_pass, home_wpa, 0.0).fill_null(0.0)
    away_pass = _r_ifelse(is_pass, away_wpa, 0.0).fill_null(0.0)

    return df.with_columns(
        home_rush.cum_sum().over("game_id").cast(pl.Float64).alias("total_home_rush_wpa"),
        away_rush.cum_sum().over("game_id").cast(pl.Float64).alias("total_away_rush_wpa"),
        home_pass.cum_sum().over("game_id").cast(pl.Float64).alias("total_home_pass_wpa"),
        away_pass.cum_sum().over("game_id").cast(pl.Float64).alias("total_away_pass_wpa"),
    )


def _null_air_yac(df: pl.DataFrame, cols: tuple[str, ...]) -> pl.DataFrame:
    """Emit *cols* as all-null ``Float64`` (short-circuit / degraded input)."""
    return df.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in cols])


def _air_yac_family_block(df: pl.DataFrame, *, kind: str) -> pl.DataFrame:
    """Completion gating + signed per-game cumulative totals for air/yac columns.

    Shared tail of ``add_air_yac_ep_variables`` / ``add_air_yac_wp_variables``
    (the ``group_by(game_id) |> mutate(...)`` block): ``comp_air_* `` /
    ``comp_yac_*`` gate the raw values to ``complete_pass == 1`` (R
    ``dplyr::if_else`` — a null ``complete_pass`` yields null), then the
    completion-gated and raw values are home/away-signed (NA -> 0) and
    ``cumsum``'d within ``game_id``.  The R's intermediate
    ``home_team_comp_air_*`` columns are folded into the cumulative
    expressions (the published nflverse frame does not carry them).

    Args:
        df: Frame already carrying ``air_<kind>`` / ``yac_<kind>``.
        kind: ``"epa"`` or ``"wpa"`` (column-name suffix).
    """
    air, yac = f"air_{kind}", f"yac_{kind}"
    complete = pl.col("complete_pass").cast(pl.Float64)
    df = df.with_columns(
        _r_ifelse(complete == 1, pl.col(air), 0.0).cast(pl.Float64).alias(f"comp_air_{kind}"),
        _r_ifelse(complete == 1, pl.col(yac), 0.0).cast(pl.Float64).alias(f"comp_yac_{kind}"),
    )
    comp_air = pl.col(f"comp_air_{kind}")
    comp_yac = pl.col(f"comp_yac_{kind}")
    raw_air = pl.col(air)
    raw_yac = pl.col(yac)
    return df.with_columns(
        _signed_to_team(comp_air, "home_team").cum_sum().over("game_id").alias(f"total_home_comp_air_{kind}"),
        _signed_to_team(comp_air, "away_team").cum_sum().over("game_id").alias(f"total_away_comp_air_{kind}"),
        _signed_to_team(comp_yac, "home_team").cum_sum().over("game_id").alias(f"total_home_comp_yac_{kind}"),
        _signed_to_team(comp_yac, "away_team").cum_sum().over("game_id").alias(f"total_away_comp_yac_{kind}"),
        _signed_to_team(raw_air, "home_team").cum_sum().over("game_id").alias(f"total_home_raw_air_{kind}"),
        _signed_to_team(raw_air, "away_team").cum_sum().over("game_id").alias(f"total_away_raw_air_{kind}"),
        _signed_to_team(raw_yac, "home_team").cum_sum().over("game_id").alias(f"total_home_raw_yac_{kind}"),
        _signed_to_team(raw_yac, "away_team").cum_sum().over("game_id").alias(f"total_away_raw_yac_{kind}"),
    )


def _derive_air_yac_epa(df: pl.DataFrame) -> pl.DataFrame:
    """Add the nflfastR air/YAC EPA family (``add_air_yac_ep[_variables]``).

    Faithful port of ``helper_add_ep_wp.R`` L1345-1584 plus the
    ``add_air_yac_ep`` all-NA short-circuit (L13-47).  For every non-sack pass
    attempt (``air_yards`` non-null and ``play_type == "pass"``) the game state
    is projected to the catch spot — ``yardline_100 - air_yards`` (flipped to
    the opponent frame when a 4th-down throw comes up short of the sticks:
    ``Turnover_Ind``), ``down`` / ``ydstogo`` advanced, the half clock
    decremented by :data:`_PASS_TIME_ELAPSED` — and re-scored with the EP model
    (:func:`calculate_expected_points`, resolved off the module so tests can
    stub it).  Then:

    * ``airEP = 0`` when the projected clock is <= 0;
    * ``air_epa = 7 - ep`` when the throw crossed the goal line,
      ``-2 - ep`` when it overshot its own endzone (> 99), ``-airEP - ep`` on
      a ``Turnover_Ind`` play, else ``airEP - ep`` (``ep`` = the play's
      start-of-play EP);
    * two-point attempts get null ``air_epa`` (no real air yards);
    * ``yac_epa = epa - air_epa``; a zero-YAC completion (``penalty == 0 &
      yards_after_catch == 0 & complete_pass == 1``) forces ``yac_epa = 0``
      and ``air_epa = epa``;
    * completion-gated ``comp_*`` variants and the 8 home/away signed
      cumulative totals are added via :func:`_air_yac_family_block` — every
      ``cum_sum`` is ``.over("game_id")``.

    Frames with no non-null ``air_yards`` (the R short-circuit) or missing any
    :data:`_AIR_YAC_EPA_REQUIRED` input emit the whole family as all-null
    ``Float64`` — schema-stable degradation instead of raising.

    Args:
        df: Play-by-play frame carrying :data:`_AIR_YAC_EPA_REQUIRED`
            (``roof`` optional).  Existing family columns are dropped and
            recomputed.

    Returns:
        The frame plus the 12 :data:`_AIR_YAC_EPA_COLS` (all ``Float64``).
    """
    import sportsdataverse.nfl.ep_wp as _self

    df = df.drop([c for c in _AIR_YAC_EPA_COLS if c in df.columns])
    if any(c not in df.columns for c in _AIR_YAC_EPA_REQUIRED):
        return _null_air_yac(df, _AIR_YAC_EPA_COLS)
    if df.filter(pl.col("air_yards").is_not_null()).height == 0:
        # R add_air_yac_ep: "No non-NA air_yards detected" -> all NA.
        return _null_air_yac(df, _AIR_YAC_EPA_COLS)

    if "_ay_idx" in df.columns:
        df = df.drop("_ay_idx")
    df = df.with_row_index("_ay_idx")
    pass_df = df.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass"))

    if pass_df.height > 0:
        air = pl.col("air_yards").cast(pl.Float64)
        yl = pl.col("yardline_100").cast(pl.Float64)
        tg = pl.col("ydstogo").cast(pl.Float64)
        down = pl.col("down").cast(pl.Float64)
        pos_to = pl.col("posteam_timeouts_remaining").cast(pl.Float64)
        def_to = pl.col("defteam_timeouts_remaining").cast(pl.Float64)

        pass_df = pass_df.with_columns(
            _r_ifelse((down == 4) & (air < tg), 1.0, 0.0).alias("_ay_turnover"),
        )
        t = pl.col("_ay_turnover")
        converted = (air >= tg) | (t == 1)
        pass_df = pass_df.with_columns(
            _r_ifelse(t == 0, yl - air, 100.0 - (yl - air)).alias("_ay_yardline_100"),
            _r_ifelse(converted, 10.0, tg - air).alias("_ay_ydstogo"),
            _r_ifelse(converted, 1.0, down + 1.0).alias("_ay_down"),
            (pl.col("half_seconds_remaining").cast(pl.Float64) - _PASS_TIME_ELAPSED).alias("_ay_half_seconds"),
            _r_ifelse(t == 1, def_to, pos_to).alias("_ay_pos_to"),
            _r_ifelse(t == 1, pos_to, def_to).alias("_ay_def_to"),
        )

        # Feature view for the EP re-score (air-yards-projected state).  The
        # identity columns ride along for stubbed scorers / debuggability.
        id_cols = [c for c in ("game_id", "play_id", "roof") if c in pass_df.columns]
        feat = pass_df.select(
            *[pl.col(c) for c in id_cols],
            pl.col("season"),
            pl.col("posteam"),
            pl.col("home_team"),
            pl.col("_ay_half_seconds").alias("half_seconds_remaining"),
            pl.col("_ay_yardline_100").alias("yardline_100"),
            pl.col("_ay_down").alias("down"),
            pl.col("_ay_ydstogo").alias("ydstogo"),
            pl.col("_ay_pos_to").alias("posteam_timeouts_remaining"),
            pl.col("_ay_def_to").alias("defteam_timeouts_remaining"),
        )
        scored = _self.calculate_expected_points(feat)
        scored_df = scored if isinstance(scored, pl.DataFrame) else pl.from_pandas(scored)
        pass_df = pass_df.with_columns(scored_df["ep"].cast(pl.Float64).alias("_ay_air_ep"))
        pass_df = pass_df.with_columns(
            pl.when(pl.col("_ay_half_seconds") <= 0).then(0.0).otherwise(pl.col("_ay_air_ep")).alias("_ay_air_ep"),
        )

        ep0 = pl.col("ep").cast(pl.Float64)
        epa0 = pl.col("epa").cast(pl.Float64)
        pass_df = pass_df.with_columns(
            # The 4-scenario airEPA (R L632-643): TD in the air / overshot own
            # endzone / turnover-in-air flip / plain airEP - ep.  Nested
            # _r_ifelse mirrors R's nested base ifelse: a null yardline_100 or
            # null Turnover_Ind yields null airEPA (NA propagation), not the
            # innermost fall-through branch.
            _r_ifelse(
                (yl - air) <= 0,
                7.0 - ep0,
                _r_ifelse(
                    (yl - air) > 99.0,
                    -2.0 - ep0,
                    _r_ifelse(
                        t == 1,
                        -1.0 * pl.col("_ay_air_ep") - ep0,
                        pl.col("_ay_air_ep") - ep0,
                    ),
                ),
            ).alias("air_epa"),
        )
        pass_df = pass_df.with_columns(
            # R: ifelse(two_point_attempt == 1, NA, airEPA) — a null flag
            # yields NA, so _r_ifelse (not a raw when-chain) is required.
            _r_ifelse(pl.col("two_point_attempt").cast(pl.Float64) == 1, None, pl.col("air_epa")).alias("air_epa"),
        )
        pass_df = pass_df.with_columns((epa0 - pl.col("air_epa")).alias("yac_epa"))
        zero_yac = (
            (pl.col("penalty").cast(pl.Float64) == 0)
            & (pl.col("yards_after_catch").cast(pl.Float64) == 0)
            & (pl.col("complete_pass").cast(pl.Float64) == 1)
        )
        pass_df = pass_df.with_columns(
            # R base ifelse: a truly-null condition (e.g. null
            # yards_after_catch on a completion) yields NA in both columns.
            _r_ifelse(zero_yac, 0.0, pl.col("yac_epa")).alias("yac_epa"),
            _r_ifelse(zero_yac, epa0, pl.col("air_epa")).alias("air_epa"),
        )
        merged = df.join(
            pass_df.select(
                "_ay_idx",
                pl.col("air_epa").cast(pl.Float64),
                pl.col("yac_epa").cast(pl.Float64),
            ),
            on="_ay_idx",
            how="left",
        )
    else:
        merged = _null_air_yac(df, ("air_epa", "yac_epa"))

    return _air_yac_family_block(merged, kind="epa").drop("_ay_idx")


def _score_wp_naive(features: pl.DataFrame) -> np.ndarray:
    """Score the naive WP model (``wp_naive.ubj``) on a prepared feature frame.

    Mirrors nflfastR's ``get_preds_wp`` — the air/YAC WPA derivation resolves
    this off the module so tests can stub the model.  *features* must carry
    :data:`WP_NAIVE_FEATURES`.
    """
    from xgboost import DMatrix

    X = features.select(WP_NAIVE_FEATURES).to_numpy(allow_copy=True).astype(np.float32)
    preds = _load_model("wp_naive.ubj").predict(DMatrix(X, feature_names=WP_NAIVE_FEATURES))
    return np.asarray(preds, dtype=np.float64)


def _r_pmin(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    """R ``pmin`` for two values: NA in, NA out (polars ``min_horizontal`` skips nulls)."""
    return _r_ifelse(a < b, a, b)


def _r_pmax(a: pl.Expr, b: pl.Expr) -> pl.Expr:
    """R ``pmax`` for two values: NA in, NA out."""
    return _r_ifelse(a > b, a, b)


def _wp_from_score(sd: pl.Expr) -> pl.Expr:
    """WP once the clock has run out: R ``fcase(sd > 0, 1, sd < 0, 0, !is.na(sd), 0.5)``."""
    return pl.when(sd > 0).then(1.0).when(sd < 0).then(0.0).when(sd.is_not_null()).then(0.5)


def _air_td_conversion(season: pl.Expr) -> pl.Expr:
    """nflfastR master ``conversion_value(season)``: the try's success rate after a touchdown.

    An R ``fcase`` with no default, so a null season stays null.
    """
    (last0, p0), *rest = _AIR_TD_CONVERSION
    conv = pl.when(season <= last0).then(p0)
    for last, p in rest:
        conv = conv.when(season <= last).then(p)
    return conv.when(season > _AIR_TD_CONVERSION[-1][0]).then(_AIR_TD_CONVERSION_LATER)


def _air_td_kick_start(season: pl.Expr) -> pl.Expr:
    """nflfastR master ``wp_kickoff_start(season)``: where the kickoff receiver starts.

    R maps a missing season to the current rules (``regime[is.na(regime)] <- length(st)``).
    """
    start = pl.lit(_AIR_TD_KICK_START[-1])
    for brk, val in reversed(list(zip(_AIR_TD_KICK_START_BREAKS, _AIR_TD_KICK_START[:-1], strict=True))):
        start = pl.when(season < brk).then(val).otherwise(start)
    return start


def _combine_air_wp(flags: pl.DataFrame) -> pl.Series:
    """Pick each row's air WP from the scored states (``air``, ``after7``, ``after6``) and its flags."""
    c = pl.col
    td_at_gun = c("conv") * _wp_from_score(c("sd") + 7.0) + (1.0 - c("conv")) * _wp_from_score(c("sd") + 6.0)
    return flags.select(
        pl.when(c("end_reg") & c("ez"))
        .then(td_at_gun)  # touchdown at the gun: the try is still played
        .when(c("end_reg"))
        .then(_wp_from_score(c("sd")))
        .when(c("ez"))
        .then(1.0 - (c("conv") * c("after7") + (1.0 - c("conv")) * c("after6")))
        .otherwise(_r_ifelse(c("to"), 1.0 - c("air"), c("air")))
        .alias("air_wp")
    ).to_series()


def _air_wp(pass_df: pl.DataFrame, receive_2h_ko: pl.Expr) -> pl.Series:
    """WP of the state where the pass arrives (nflfastR master ``add_air_yac_wp_variables``).

    The ball moves by ``air_yards`` (kept in the 1..99); reaching the line to gain is a first
    down, else the next down; a 4th-down throw short of it is a turnover on downs, scored from
    the other team and flipped back. Both clocks lose :data:`_PASS_TIME_ELAPSED` (R
    ``air_clock()``). A regulation end-zone catch is a touchdown valued after its try; a pass
    at the final gun is decided by the score. Overtime rows are scored here too and replaced by
    :func:`_with_ot_air_wp`.
    """
    import sportsdataverse.nfl.ep_wp as _self

    def f64(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Float64)

    air, tg, yl, down, sd0 = (
        f64("air_yards"),
        f64("ydstogo"),
        f64("yardline_100"),
        f64("down"),
        f64("score_differential"),
    )
    qtr = f64("qtr")
    season = pl.col("season").cast(pl.Int64)
    home0 = pl.when(pl.col("posteam") == pl.col("home_team")).then(1.0).otherwise(0.0)
    r2k0 = receive_2h_ko.cast(pl.Float64)
    pos_to, def_to = f64("posteam_timeouts_remaining"), f64("defteam_timeouts_remaining")
    hs = f64("half_seconds_remaining") - _PASS_TIME_ELAPSED
    gs = f64("game_seconds_remaining") - _PASS_TIME_ELAPSED
    to = (down == 4) & (air < tg)
    first = air >= tg
    new_yl = yl - air

    def scored(
        home: pl.Expr, r2k: pl.Expr, sd: pl.Expr, dn: pl.Expr, ytg: pl.Expr, y: pl.Expr, swap: pl.Expr
    ) -> np.ndarray:
        game = _r_ifelse(qtr <= 2, _r_pmax(gs, pl.lit(1800.0)), gs)  # R air_clock()
        elapsed = (3600.0 - _r_pmax(game, pl.lit(0.0))) / 3600.0
        feat = pass_df.select(
            r2k.alias("receive_2h_ko"),
            home.alias("home"),
            _r_pmax(hs, pl.lit(0.0)).alias("half_seconds_remaining"),
            game.alias("game_seconds_remaining"),
            (sd / (SPREAD_TIME_DECAY_EXPONENT * elapsed).exp()).alias("Diff_Time_Ratio"),
            sd.alias("score_differential"),
            dn.alias("down"),
            ytg.alias("ydstogo"),
            y.alias("yardline_100"),
            _r_ifelse(swap, def_to, pos_to).alias("posteam_timeouts_remaining"),
            _r_ifelse(swap, pos_to, def_to).alias("defteam_timeouts_remaining"),
        )
        return np.asarray(_self._score_wp_naive(feat), dtype=np.float64)

    y_air = _r_ifelse(to, 100.0 - new_yl, new_yl).clip(1.0, 99.0)
    air_wp = scored(
        _r_ifelse(to, 1.0 - home0, home0),
        _r_ifelse(to & (qtr <= 2), 1.0 - r2k0, r2k0),
        _r_ifelse(to, -sd0, sd0),
        _r_ifelse(first | to, 1.0, down + 1.0),
        _r_pmin(_r_ifelse(first | to, 10.0, tg - air), y_air),
        y_air,
        to,
    )

    def after_td(pts: float) -> np.ndarray:  # the other team receives the kickoff after the try
        return scored(
            1.0 - home0,
            _r_ifelse(qtr <= 2, 1.0 - r2k0, r2k0),
            -(sd0 + pts),
            pl.lit(1.0),
            pl.lit(10.0),
            _air_td_kick_start(season),
            pl.lit(True),
        )

    ez = (~to.fill_null(True)) & (new_yl <= 0).fill_null(False) & (qtr <= 4).fill_null(False)
    end_reg = (qtr == 4).fill_null(False) & (gs <= 0).fill_null(False)
    flags = pass_df.select(
        to.alias("to"),
        ez.alias("ez"),
        end_reg.alias("end_reg"),
        _air_td_conversion(season).alias("conv"),
        sd0.alias("sd"),
    ).with_columns(
        pl.Series("air", air_wp, dtype=pl.Float64),
        pl.Series("after7", after_td(7.0), dtype=pl.Float64),
        pl.Series("after6", after_td(6.0), dtype=pl.Float64),
    )
    return _combine_air_wp(flags)


def _with_ot_air_wp(df: pl.DataFrame, pass_df: pl.DataFrame) -> pl.DataFrame:
    """Replace ``_ay_air_wp`` on overtime passes with the overtime model (nflfastR ``add_ot_air_wp``).

    nflfastR values the state an overtime pass reaches with its overtime model, not the regulation
    booster (:func:`sportsdataverse.nfl._ot_wp.ot_air_wp`); a pass with no down or possession
    number gets null, as does every overtime pass when the frame lacks a model input (its ``wp``
    is null then too, :func:`_apply_ot_wp_overlay`).

    Args:
        df: The whole frame, with the ``_ay_idx`` row index (the possession number needs every row).
        pass_df: Its pass rows, carrying ``_ay_idx`` and the regulation ``_ay_air_wp``.

    Returns:
        ``pass_df`` with ``_ay_air_wp`` replaced on ``qtr > 4`` rows.
    """
    is_ot = (pl.col("qtr").cast(pl.Float64).fill_nan(None) > 4).fill_null(False)
    if not pass_df.select(is_ot.any()).item():
        return pass_df
    if _ot_wp.missing_ot_inputs(df):
        ot_air = np.full(pass_df.height, np.nan)
    else:
        phase = _ot_wp.ot_possession_number(df)[pass_df["_ay_idx"].to_numpy()]
        ot_air = _ot_wp.ot_air_wp(pass_df, phase, _PASS_TIME_ELAPSED)
    return pass_df.with_columns(
        pl.when(is_ot)
        .then(pl.Series("_ot_air", ot_air, dtype=pl.Float64).fill_nan(None))
        .otherwise(pl.col("_ay_air_wp"))
        .alias("_ay_air_wp")
    )


def _derive_air_yac_wpa(df: pl.DataFrame) -> pl.DataFrame:
    """Add the nflfastR air/YAC WPA family (``add_air_yac_wp[_variables]``).

    Port of nflfastR **master** ``add_air_yac_wp_variables`` (the #625 air-WP rewrite,
    2026-11), plus the ``add_air_yac_wp`` all-NA short-circuit. For every non-sack pass
    attempt, ``air_wp`` is the WP where the ball arrives (:func:`_air_wp`: the ball moved by
    the air yards, the new down and distance, a turnover on downs seen from the other team,
    an end-zone catch valued as a touchdown). v5.0.0 rescored the snap's own field position
    with 5.7 s off the clock, which left ``air_wpa`` with no air-yards signal. Then:

    * ``air_wpa = air_wp - wp``; ``yac_wpa = wpa - air_wpa``; two-point
      attempts get null in both;
    * a zero-YAC completion forces ``yac_wpa = 0`` and ``air_wpa = wpa``;
    * completion-gated ``comp_*`` variants and the 8 signed cumulative totals
      via :func:`_air_yac_family_block` (every ``cum_sum`` over ``game_id``).

    Overtime passes are valued by nflfastR's overtime model (:func:`_with_ot_air_wp`).

    Frames with no non-null ``air_yards`` or missing any
    :data:`_AIR_YAC_WPA_REQUIRED` input emit the family as all-null
    ``Float64``.

    Args:
        df: Play-by-play frame carrying :data:`_AIR_YAC_WPA_REQUIRED`
            (``receive_2h_ko`` is derived when absent).
            Existing family columns are dropped and recomputed.

    Returns:
        The frame plus the 12 :data:`_AIR_YAC_WPA_COLS` (all ``Float64``).
    """
    df = df.drop([c for c in _AIR_YAC_WPA_COLS if c in df.columns])
    if any(c not in df.columns for c in _AIR_YAC_WPA_REQUIRED):
        return _null_air_yac(df, _AIR_YAC_WPA_COLS)
    if df.filter(pl.col("air_yards").is_not_null()).height == 0:
        return _null_air_yac(df, _AIR_YAC_WPA_COLS)

    if "_ay_idx" in df.columns:
        df = df.drop("_ay_idx")
    df = df.with_row_index("_ay_idx")

    # receive_2h_ko: the frame's own column (enrich path), else derived on the FULL frame before
    # the pass filter (the opening defense is the game's first defteam over ALL plays), as
    # _add_wp_aux does; ``_r2k_col`` names whichever column holds it.
    if "receive_2h_ko" in df.columns:
        _r2k_col = "receive_2h_ko"
    elif "defteam" in df.columns:
        df = df.with_columns(
            pl.when(
                (pl.col("qtr") <= 2) & (pl.col("posteam") == pl.col("defteam").drop_nulls().first().over("game_id"))
            )
            .then(1.0)
            .otherwise(0.0)
            .alias("_ay_r2k")
        )
        _r2k_col = "_ay_r2k"
    else:
        df = df.with_columns(pl.lit(0.0).alias("_ay_r2k"))
        _r2k_col = "_ay_r2k"

    pass_df = df.filter(pl.col("air_yards").is_not_null() & (pl.col("play_type") == "pass"))

    if pass_df.height > 0:
        pass_df = pass_df.with_columns(_air_wp(pass_df, pl.col(_r2k_col)).alias("_ay_air_wp"))
        pass_df = _with_ot_air_wp(df, pass_df)
        wp0 = pl.col("wp").cast(pl.Float64)
        wpa0 = pl.col("wpa").cast(pl.Float64)
        two_pt = pl.col("two_point_attempt").cast(pl.Float64) == 1
        is_ot = (pl.col("qtr").cast(pl.Float64).fill_nan(None) > 4).fill_null(False)

        def drop_two_pt(col: str) -> pl.Expr:
            # R: fifelse(two_point_attempt == 1, NA, x) on BOTH columns, where a null flag yields NA
            # (so _r_ifelse, not a raw when-chain); overtime rows are then overwritten and blanked
            # only at which(two_point_attempt == 1), so there a null flag keeps the value.
            return (
                pl.when(is_ot)
                .then(pl.when(two_pt.fill_null(False)).then(None).otherwise(pl.col(col)))
                .otherwise(_r_ifelse(two_pt, None, pl.col(col)))
                .alias(col)
            )

        pass_df = pass_df.with_columns((pl.col("_ay_air_wp") - wp0).alias("air_wpa"))
        pass_df = pass_df.with_columns((wpa0 - pl.col("air_wpa")).alias("yac_wpa"))
        pass_df = pass_df.with_columns(drop_two_pt("air_wpa"), drop_two_pt("yac_wpa"))
        zero_yac = (
            (pl.col("penalty").cast(pl.Float64) == 0)
            & (pl.col("yards_after_catch").cast(pl.Float64) == 0)
            & (pl.col("complete_pass").cast(pl.Float64) == 1)
        )
        pass_df = pass_df.with_columns(
            # R base ifelse: a truly-null condition yields NA in both columns.
            _r_ifelse(zero_yac, 0.0, pl.col("yac_wpa")).alias("yac_wpa"),
            _r_ifelse(zero_yac, wpa0, pl.col("air_wpa")).alias("air_wpa"),
        )
        merged = df.join(
            pass_df.select(
                "_ay_idx",
                pl.col("air_wpa").cast(pl.Float64),
                pl.col("yac_wpa").cast(pl.Float64),
            ),
            on="_ay_idx",
            how="left",
        )
    else:
        merged = _null_air_yac(df, ("air_wpa", "yac_wpa"))

    drop_cols = ["_ay_idx"] + (["_ay_r2k"] if _r2k_col == "_ay_r2k" else [])
    return _air_yac_family_block(merged, kind="wpa").drop(drop_cols)


def _add_success_first_down(df: pl.DataFrame) -> pl.DataFrame:
    """nflfastR's ``success`` and ``first_down``, when the frame lacks them.

    ``success`` is 1 when ``epa`` is positive, 0 when it is not, and null with ``epa`` (nflfastR's
    ``add_ep``). ``first_down`` is 1 when the play earned a first down by rush, pass or penalty
    (nflfastR's ``first_down_rush | first_down_pass | first_down_penalty``, with R's NA logic: 1 if any part
    is 1, else null if any part is null, else 0), and only from all three parts. Both are Float64, as in
    nflfastR's pbp. A frame that already has a column keeps it.
    """
    exprs = []
    if "success" not in df.columns and "epa" in df.columns:
        exprs.append(
            pl.when(pl.col("epa").is_null()).then(None).otherwise((pl.col("epa") > 0).cast(pl.Float64)).alias("success")
        )
    parts = ("first_down_rush", "first_down_pass", "first_down_penalty")
    if "first_down" not in df.columns and all(c in df.columns for c in parts):
        # any_horizontal is Kleene OR, as R's `|` is: a missing part leaves no first down unknown, not 0
        exprs.append(
            pl.any_horizontal([pl.col(c).cast(pl.Float64) == 1 for c in parts]).cast(pl.Float64).alias("first_down")
        )
    return df.with_columns(exprs) if exprs else df


#: The two-point make probability nflverse's pbp gives every try (nflfastR's ``two_point_prob_from_2``; measured
#: constant on 2007, 2014 and 2024 -- nflfastR's development version varies it by the snap spot).
_TWO_POINT_CONVERSION_PROB = 0.49


def _apply_try_values(df: pl.DataFrame, *, strict: bool = False) -> pl.DataFrame:
    """nflfastR's try value: ``extra_point_prob`` / ``two_point_conversion_prob`` and the ``ep`` they set.

    ``add_ep_variables`` (``helper_add_ep_wp.R``) never scores a try with the EP model: it zeroes the seven
    score classes and sets ``ep`` to ``extra_point_prob + 2 * two_point_conversion_prob``. A kick try (an
    ``extra_point_attempt`` or an ``extra_point`` play type, two-point tries aside) gets the field-goal make
    probability at its snap spot (the bundled ``fg_model``, roof outdoors when unknown); a two-point try gets
    0.49 (:data:`_TWO_POINT_CONVERSION_PROB`). Both probabilities are 0 on every other play, as in nflverse.

    Without the ``fg_model``, *strict* raises ``FileNotFoundError``; otherwise a kick try's
    ``extra_point_prob`` is null and it keeps the EP model's ``ep`` (a null ``ep`` would be filled from
    the next play).
    """
    from sportsdataverse.nfl.nfl_fourth_down import _WARNED_MISSING, fg_make_probability

    def flag(col: str) -> pl.Expr:
        return (pl.col(col) == 1) if col in df.columns else pl.lit(False)

    two = flag("two_point_attempt").fill_null(False)
    kick = flag("extra_point_attempt").fill_null(False)
    if "play_type" in df.columns:
        kick = kick | (pl.col("play_type") == "extra_point").fill_null(False)
    kick = kick & (two == False)  # noqa: E712
    season = df["season"].cast(pl.Float64).to_numpy()
    era = np.eye(5)[np.searchsorted(np.asarray(ERA_SEASON_CUTS), season, side="left").clip(0, 4)]
    roof = df["roof"].cast(pl.Utf8) if "roof" in df.columns else pl.Series([None] * df.height, dtype=pl.Utf8)
    outdoors = (roof.is_null() | (roof == "outdoors")).cast(pl.Float64).to_numpy()
    make = fg_make_probability(df["yardline_100"].cast(pl.Float64).to_numpy(), outdoors, era)
    if make is None:
        if strict:
            raise FileNotFoundError("fg_model.ubj: the field-goal model a try's extra_point_prob needs")
        if "fg_model.ubj" not in _WARNED_MISSING:
            _WARNED_MISSING.add("fg_model.ubj")
            warnings.warn(
                "fg_model.ubj is unavailable, so a kick try's extra_point_prob is null and its ep stays the "
                "EP model's 1st-and-10 proxy. Pass strict=True to raise instead.",
                RuntimeWarning,
                stacklevel=2,
            )
        make = np.full(df.height, np.nan)
    df = df.with_columns(
        extra_point_prob=pl.when(kick).then(pl.Series(make).fill_nan(None)).otherwise(0.0),
        two_point_conversion_prob=pl.when(two).then(pl.lit(_TWO_POINT_CONVERSION_PROB)).otherwise(0.0),
    )
    is_try = kick | two
    return df.with_columns(
        *[pl.when(is_try).then(0.0).otherwise(pl.col(c)).alias(c) for c in _EP_CLASS_NAMES if c in df.columns],
        ep=pl.when(is_try)
        .then(pl.coalesce(pl.col("extra_point_prob") + 2 * pl.col("two_point_conversion_prob"), pl.col("ep")))
        .otherwise(pl.col("ep")),
    )


def _add_wp_post(df: pl.DataFrame) -> pl.DataFrame:
    """nflfastR's ``home_wp_post`` / ``away_wp_post`` (``add_wp_variables``, ``helper_add_ep_wp.R``).

    Each side's WP after the play: its ``home_wp`` / ``away_wp`` plus ``wpa`` when it had the ball, minus it
    otherwise (null without a possession team). "Had the ball" is the team ``wpa`` is relative to
    (nflfastR #606 ``post_team``), not a non-play row's own stale ``posteam``: the ``_wp_team`` column
    :func:`_derive_wpa` leaves with ``keep_wp_team=True`` (dropped here). Without it (a frame whose WP columns came
    from elsewhere) the team is re-derived from the real plays, which differs only where a real play had no model
    ``wp``. A tied overtime play followed by the game's end is 0.5 for both; the end-of-game row, and a ``no_play``
    after a ``no_play``, repeat the previous row's values.
    """
    if not {"game_id", "posteam", "home_team", "away_team", "home_wp", "away_wp", "wpa"} <= set(df.columns):
        return df.drop("_wp_team", strict=False)
    grp = "game_id"
    # nflfastR: post_team <- fifelse(is.na(posteam), NA, tmp_posteam)
    if "_wp_team" in df.columns:
        team_of_wp = pl.col("_wp_team")
    elif "down" in df.columns:
        team_of_wp = _wp_team(_wp_valued_expr(df))
    else:
        team_of_wp = pl.col("posteam")
    post_team = pl.when(pl.col("posteam").is_not_null()).then(team_of_wp)
    # no desc: no end-of-game row to spot (a null text would null every row through _r_ifelse)
    lower = pl.col("desc").str.to_lowercase() if "desc" in df.columns else pl.lit("", pl.Utf8)
    end_game = r"(?:end of game)|(?:end game)"
    posts = {}
    for side in ("home", "away"):
        wp, team = pl.col(f"{side}_wp"), pl.col(f"{side}_team")
        post = _r_ifelse(post_team == team, wp + pl.col("wpa"), wp - pl.col("wpa"))
        if {"qtr", "score_differential_post"} <= set(df.columns):
            ot_tie = (
                (pl.col("qtr") >= 5)
                & lower.shift(-1).over(grp).str.contains(end_game)
                & (pl.col("score_differential_post") == 0)
            )
            post = _r_ifelse(ot_tie, 0.5, post)
        posts[f"{side}_wp_post"] = post
    df = df.with_columns(**posts)
    use_prior = lower.str.contains(end_game)
    if "play_type" in df.columns:
        no_play = pl.col("play_type") == "no_play"
        use_prior = use_prior | (no_play.shift(1).over(grp) & no_play)
    return df.with_columns(
        _r_ifelse(use_prior, pl.col(c).shift(1).over(grp), pl.col(c)).alias(c) for c in ("home_wp_post", "away_wp_post")
    ).drop("_wp_team", strict=False)


#: What nflfastR ``clean_pbp``'s player aliases read: its cleaned names and ids, the raw stat players and
#: ``qb_scramble``.
_ALIAS_INPUTS = (
    "passer",
    "passer_id",
    "rusher",
    "rusher_id",
    "receiver",
    "receiver_id",
    "rusher_player_name",
    "rusher_player_id",
    "receiver_player_name",
    "receiver_player_id",
    "qb_scramble",
)


def _add_clean_pbp_columns(df: pl.DataFrame) -> pl.DataFrame:
    """nflfastR ``clean_pbp``'s ``play`` flag, and its ``name`` / ``id`` / ``fantasy*`` aliases.

    ``play`` (Float64, as nflverse) is 1 for a scored play with a possession team whose ``play_type`` is
    ``pass`` / ``run`` / ``no_play``, other than a ``Timeout`` or an under-review row. The aliases are added
    only when the frame carries ``clean_pbp``'s ``passer`` / ``rusher`` / ``receiver`` (and ids): the native
    build gets those season-wide, before enrichment.
    """
    if {"epa", "posteam", "desc", "play_type"} <= set(df.columns):
        desc = pl.col("desc")
        df = df.with_columns(
            play=(
                pl.col("epa").is_not_null()
                & pl.col("posteam").is_not_null()
                & (desc != "*** play under review ***")
                & (desc.str.starts_with("Timeout ") == False)  # noqa: E712
                & pl.col("play_type").is_in(["no_play", "pass", "run"]).fill_null(False)
            ).cast(pl.Float64)
        )
    if set(_ALIAS_INPUTS) <= set(df.columns):
        from sportsdataverse.nfl.nfl_clean import _player_alias_exprs

        df = df.with_columns(**_player_alias_exprs())
    return df


def _derive_qbr_epa(df: pl.DataFrame) -> pl.DataFrame:
    """Add the per-play Total-QBR EPA components (nflverse port of ``__process_qbr``).

    Mirrors ``NFLPlayProcess.__process_qbr`` (the ESPN construction path) in
    nflverse column space.  These are the per-play *inputs* to the ESPN Total-QBR
    rating (the rating itself is an aggregation performed downstream); this
    function emits the same component contract the ESPN path produces so the two
    builders agree column-for-column.

    Mapping ESPN -> nflverse columns:

    * ``EPA`` -> ``qb_epa`` (the QB-credited EPA; equals ``epa`` except on
      completed-pass-then-fumble plays — see :func:`_derive_qb_epa`).  The QBR
      clamp / fumble floor reads ``qb_epa`` so the components stay QB-centric.
    * ``fumble_vec`` -> ``fumble`` ; ``sack_vec`` -> ``sack`` ;
      ``penalty_flag`` -> ``penalty`` ; ``home_wp_before`` -> ``home_wp``.
    * ``pass`` / ``rush`` are the nflverse 0/1 dropback / rush indicators.

    Adds (all float64 / bool, null where the gating play-type does not apply):

    * ``qbr_epa`` — ``qb_epa`` clamped at ``-5.0`` (or ``-3.5`` on a fumble play).
    * ``weight`` — win-probability leverage weight (low-leverage blowout states
      are down-weighted, matching ESPN's QBR clutch weighting).
    * ``non_fumble_sack`` — sack without a fumble.
    * ``sack_epa`` / ``pass_epa`` / ``rush_epa`` / ``pen_epa`` — ``qbr_epa``
      partitioned by play family.
    * ``sack_weight`` / ``pass_weight`` / ``rush_weight`` / ``pen_weight`` — the
      matching ``weight`` partition.
    * ``action_play`` — ``qb_epa != 0`` (a play that moved the needle).

    The function is a no-op-shaped addition: when the required columns are absent
    it returns ``df`` unchanged.  ``qb_epa`` must already be present (run after
    :func:`_derive_qb_epa`); ``home_wp`` after the WP / WPA step.

    Args:
        df: Enriched nflverse frame carrying ``qb_epa`` and ``home_wp`` plus the
            nflverse play-family flags ``pass`` / ``rush`` / ``sack`` / ``fumble``
            / ``penalty``.

    Returns:
        ``df`` with the QBR component columns added.
    """
    required = ("qb_epa", "home_wp", "pass", "rush")
    if any(c not in df.columns for c in required):
        return df

    # nflverse play-family flags may be Int (0/1) or Bool depending on source;
    # build boolean expressions defensively so the gating is dtype-agnostic.
    def _flag(col: str) -> pl.Expr:
        if col in df.columns:
            return pl.col(col).cast(pl.Float64).fill_null(0.0) == 1.0
        return pl.lit(False)

    pass_flag = _flag("pass")
    rush_flag = _flag("rush")
    sack_flag = _flag("sack")
    fumble_flag = _flag("fumble")
    penalty_flag = _flag("penalty")

    qb_epa = pl.col("qb_epa").cast(pl.Float64)
    home_wp = pl.col("home_wp").cast(pl.Float64)

    df = df.with_columns(
        qbr_epa=pl.when(qb_epa < -5.0).then(-5.0).when(fumble_flag).then(-3.5).otherwise(qb_epa),
        weight=pl.when(home_wp < 0.1)
        .then(0.6)
        .when((home_wp >= 0.1) & (home_wp < 0.2))
        .then(0.9)
        .when((home_wp >= 0.8) & (home_wp < 0.9))
        .then(0.9)
        .when(home_wp > 0.9)
        .then(0.6)
        .otherwise(1.0),
        non_fumble_sack=(sack_flag & ~fumble_flag),
    )
    df = df.with_columns(
        sack_epa=pl.when(pl.col("non_fumble_sack")).then(pl.col("qbr_epa")).otherwise(None),
        pass_epa=pl.when(pass_flag).then(pl.col("qbr_epa")).otherwise(None),
        rush_epa=pl.when(rush_flag).then(pl.col("qbr_epa")).otherwise(None),
        pen_epa=pl.when(penalty_flag).then(pl.col("qbr_epa")).otherwise(None),
    )
    df = df.with_columns(
        sack_weight=pl.when(pl.col("non_fumble_sack")).then(pl.col("weight")).otherwise(None),
        pass_weight=pl.when(pass_flag).then(pl.col("weight")).otherwise(None),
        rush_weight=pl.when(rush_flag).then(pl.col("weight")).otherwise(None),
        pen_weight=pl.when(penalty_flag).then(pl.col("weight")).otherwise(None),
    )
    df = df.with_columns(action_play=(qb_epa != 0))
    return df


def _ensure_home_opening_kickoff(df: pl.DataFrame) -> pl.DataFrame:
    """Derive ``home_opening_kickoff`` when absent (1 iff the home team received
    the opening kickoff, i.e. it had the game's first possession).

    The nfl4th 4th-down decision features require it (it sets ``home_receive_2h_ko``).
    nflverse pbp and the ESPN construction path carry it, but native producers
    reconstructed from the Shield feed (``native_pbp``) do not — without it
    :func:`_add_fourth_down_decisions` skips the whole decision step on a
    ``KeyError``.  Mirrors the ``receive_2h_ko`` derivation in :func:`_add_wp_aux`:
    derived only when absent (never overrides an upstream column), and only when
    the source columns exist.  The first-possession lookup is ordered by
    ``play_id`` so the flag is deterministic regardless of input row order.
    """
    if (
        "home_opening_kickoff" in df.columns
        or "posteam" not in df.columns
        or "home_team" not in df.columns
        or "game_id" not in df.columns
        or "play_id" not in df.columns
    ):
        return df
    return df.with_columns(
        pl.when(pl.col("posteam").sort_by("play_id").drop_nulls().first().over("game_id") == pl.col("home_team"))
        .then(1)
        .otherwise(0)
        # nflverse ships home_opening_kickoff as Float64; match it so a native-derived
        # frame stays schema-compatible with nflverse-sourced frames under diagonal_relaxed.
        .cast(pl.Float64)
        .alias("home_opening_kickoff"),
    )


def _with_ot_possession(df: pl.DataFrame) -> pl.DataFrame:
    """``df`` with an ``ot_possession`` column when it has overtime rows and none, for the fourth-down subset.

    The overtime model values an overtime fourth down by its possession number, which only the full
    game gives; derive it here (fixed_drive when present, as the calculator reads it) for the subset.
    """
    if (
        "ot_possession" not in df.columns
        and {"game_id", "qtr", "posteam"} <= set(df.columns)
        and ("drive" in df.columns or "fixed_drive" in df.columns)
        and (df["qtr"].cast(pl.Float64) > 4).fill_null(False).any()
    ):
        return df.with_columns(
            pl.Series("ot_possession", _ot_wp.ot_possession_number(df, prefer_fixed_drive=True), dtype=pl.Float64)
        )
    return df


def _add_fourth_down_decisions(
    df: pl.DataFrame,
    *,
    return_as_pandas: bool = False,
    strict: bool = False,
) -> pl.DataFrame:
    """Attach the nfl4th 4th-down decision columns to a full nflverse frame.

    Filters ``df`` to the qualifying 4th-down rows (``down == 4`` with a
    non-null ``yardline_100``), scores them through
    :func:`sportsdataverse.nfl.nfl_fourth_down.get_4th_down_probs`, and merges
    the decision columns back onto every row (non-4th-down rows receive null
    decision columns).  ``get_4th_down_probs`` returns pandas, so the result is
    converted back to polars and joined on ``(game_id, play_id)``.

    The 4th-down models (``fd_model`` / ``wp_model``) are download-on-demand; if
    they are unavailable offline the decision columns are emitted as all-null so
    the frame keeps a stable column set, with one ``RuntimeWarning`` per missing
    model; ``strict=True`` raises the ``FileNotFoundError`` instead.

    Args:
        df: Full nflverse-shape play-by-play frame (every play, not just 4th
            downs).  Must carry the columns
            :func:`get_4th_down_probs` requires (``game_id``, ``play_id``,
            ``season``, ``posteam``, ``roof``, ``qtr``,
            ``quarter_seconds_remaining``, ``ydstogo``, ``yardline_100``,
            ``score_differential``, the timeout columns, ``home_opening_kickoff``,
            ``spread_line``, ``total_line``).
        return_as_pandas: unused here (the caller controls final conversion);
            retained for signature symmetry.
        strict: Raise when a 4th-down model cannot be obtained.

    Returns:
        ``df`` with the 14 decision columns added (null on non-4th-down rows).

    Raises:
        FileNotFoundError: ``strict`` and ``fd_model.ubj`` / ``wp_model.ubj`` cannot be obtained.
    """
    import sportsdataverse.nfl.nfl_fourth_down as _fd

    if strict:  # resolve both up front: get_4th_down_probs degrades a missing model to nulls
        _load_model(_fd._FD_MODEL_FILE)
        _load_model(_fd._WP_MODEL_FILE)

    decision_cols = [
        "go_wp",
        "first_down_prob",
        "wp_succeed",
        "wp_fail",
        "fg_make_prob",
        "make_fg_wp",
        "miss_fg_wp",
        "fg_wp",
        "punt_wp",
        "go_boost",
        "go_wp_diff",
        "punt_wp_diff",
        "fg_wp_diff",
        "fourth_down_recommendation",
    ]

    def _with_null_decisions(frame: pl.DataFrame) -> pl.DataFrame:
        """Emit a stable, all-null decision-column set (schema stability)."""
        return frame.with_columns(
            [
                (
                    pl.lit(None, dtype=pl.Utf8).alias(c)
                    if c == "fourth_down_recommendation"
                    else pl.lit(None, dtype=pl.Float64).alias(c)
                )
                for c in decision_cols
                if c not in frame.columns
            ]
        )

    # Stable join keys must be present; if not, return unchanged + null columns.
    if not all(c in df.columns for c in ("game_id", "play_id", "down", "yardline_100")):
        return _with_null_decisions(df)

    # Derive home_opening_kickoff if the producer didn't supply it (native_pbp);
    # the nfl4th features require it. Done on the full frame so the per-game
    # first-possession lookup sees every play, not just the 4th-down subset.
    df = _ensure_home_opening_kickoff(df)

    scored = _with_ot_possession(df)
    fourth = scored.filter((pl.col("down") == 4) & pl.col("yardline_100").is_not_null())

    if fourth.height == 0:
        return _with_null_decisions(df)

    try:
        probs_pd = _fd.get_4th_down_probs(fourth)
    except Exception as exc:  # degrade gracefully on any scoring failure
        if strict:
            raise
        # The 4th-down models (fd_model / wp_model) are download-on-demand and
        # may be unavailable (FileNotFoundError), or an incompatible cached
        # booster can raise an xgboost feature-count error (XGBoostError) — in
        # either case skip the step and emit null decision columns rather than
        # failing the whole enrichment.
        import warnings

        warnings.warn(
            f"enrich_nfl_pbp: skipping 4th-down decision step — {type(exc).__name__}: {exc}.",
            RuntimeWarning,
            stacklevel=2,
        )
        return _with_null_decisions(df)

    probs = pl.from_pandas(probs_pd)
    keep = ["game_id", "play_id", *[c for c in decision_cols if c in probs.columns]]
    probs = probs.select(keep)

    # Align join-key dtypes to the left frame so the merge lines up exactly.
    cast_exprs = []
    for key in ("game_id", "play_id"):
        if key in probs.columns and probs.schema[key] != df.schema[key]:
            cast_exprs.append(pl.col(key).cast(df.schema[key]).alias(key))
    if cast_exprs:
        probs = probs.with_columns(cast_exprs)

    # Drop any pre-existing decision columns so this is idempotent.
    df = df.drop([c for c in decision_cols if c in df.columns])
    return df.join(probs, on=["game_id", "play_id"], how="left")


def enrich_nfl_pbp(
    df: pl.DataFrame,
    *,
    method: str = "lead_diff",
    models_dir: Union[str, None] = None,
    add_fourth_down: bool = True,
    league: str = "nfl",
    touchback_yardline: Union[int, None] = None,
    ep_point_values: Union[np.ndarray, None] = None,
    return_as_pandas: bool = False,
    strict: bool | None = None,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Enrich an nflverse-shape PBP frame with EP/EPA/WP/WPA/CP/CPOE/xYAC.

    ``method="lead_diff"`` (the default and only implemented method) is a
    NFLVERSE-NATIVE derivation that mirrors nflfastR's ``helper_add_ep_wp.R``.
    It runs EP -> EPA -> WP -> WPA -> CP/CPOE -> xYAC, deriving ``epa`` / ``wpa``
    with grouped lead-differences (over ``game_id``) and the nflfastR scoring /
    end-of-half / OT overlays — it does **not** call ``calculate_epa`` /
    ``calculate_wpa`` (those consume ESPN-internal columns absent from a
    nflverse frame).  Kickoffs have their EP model features substituted
    (the season's rule touchback ``yardline_100``, ``down=1``, ``ydstogo=10``)
    before EP scoring and down-NA plays (PATs, two-point conversions) are
    scored on their own spot as 1st-and-10 — see
    :func:`_apply_feature_substitution`.  Regulation tries and kickoffs get
    nflfastR's try and kickoff ``wp`` / ``vegas_wp`` (the other team's, or the
    receiving team's, first snap after them; :func:`_apply_try_kickoff_wp_overlay`),
    and overtime ``wp`` / ``vegas_wp`` come from nflfastR's rule-aware overtime
    model (:func:`_apply_ot_wp_overlay`).

    The orchestrator is idempotent: stale ``ep`` / ``epa`` / ``wp`` / ``wpa`` /
    ``cp`` / ``cpoe`` / xYAC columns are recomputed on each call.

    Args:
        df: Play-by-play DataFrame in nflverse shape.  Must satisfy the
            ``NFLVERSE_FRAME_CONTRACT`` minimum (``game_id``, ``season``,
            ``posteam``, ``home_team``, ``yardline_100``, ``ydstogo``,
            ``down``, ``half_seconds_remaining``, the timeout columns, plus the
            WP inputs ``score_differential`` / ``game_seconds_remaining`` /
            ``spread_line`` / ``receive_2h_ko``).
        method: ``"lead_diff"`` (default) — the native, nflfastR-faithful
            EPA/WPA derivation and the canonical parity path. It is the only
            supported method; any other value raises ``ValueError``. (The param
            is retained for forward extensibility / API stability.)
        models_dir: Optional directory to load the xYAC model
            (``xyac_model.ubj``) from instead of downloading/caching it —
            for offline use or a custom-trained model.  When ``None``
            (default) the bundled EP/WP/CP models load from
            ``sportsdataverse/nfl/models/`` and the large xYAC model is
            resolved bundled → cache → downloaded-from-release.
        add_fourth_down: When ``True`` (default), attach the nfl4th 4th-down
            decision columns (``go_wp`` / ``fg_wp`` / ``punt_wp`` / ``go_boost``
            / ``fourth_down_recommendation`` etc.) — scored only on the
            qualifying 4th-down rows and null elsewhere.  The 4th-down models are
            download-on-demand; when they are unavailable offline the columns are
            emitted as all-null (with a ``RuntimeWarning``).  Set ``False`` to
            skip the step entirely.
        league: ``"nfl"`` (default) applies the NFL overtime model.
            The spring-football port passes its league (``"xfl"`` / ``"ufl"``
            / ``"cfl"``), whose shootout overtime has no NFL model:
            overtime ``wp`` / ``vegas_wp`` are left null there.
        touchback_yardline: Fixed kickoff-touchback yards-to-endzone for the
            EP feature substitution.  ``None``
            (default) resolves the NFL rule spot per season
            (:func:`~sportsdataverse.nfl.model_vars.touchback_yardline`);
            the spring-football port passes its league-season constant.
        ep_point_values: 7-class point vector collapsing the EP class
            probabilities into ``ep`` (see :func:`calculate_expected_points`).
            ``None`` (default) is the NFL vector.  The air-yards / qb_epa
            re-scores keep the NFL vector; today every league's vector equals
            it, so nothing diverges.
        return_as_pandas: When ``True``, return a ``pandas.DataFrame``.
        strict: When ``True``, a model that cannot be obtained (the
            download-on-demand xYAC / nfl4th boosters offline with an empty
            cache) raises instead of warning and nulling the columns it feeds.
            ``None`` (default) reads ``SDV_PY_MODELS_STRICT`` (``1`` = strict);
            a producer that must not publish null model columns turns it on.

    Returns:
        polars.DataFrame (or pandas.DataFrame when *return_as_pandas* is
        ``True``) — the input frame with the following columns added or
        recomputed:

        * ``ep`` — start-of-play expected points (float64, clipped to [-10, 10]).
        * ``epa`` — expected points added (float64; null on terminal/timeout rows).
        * ``qb_epa`` — EPA crediting the QB (float64).  Equals ``epa`` on every
          play except completed passes the receiver then loses to a fumble
          (``complete_pass == 1 & fumble_lost == 1``), which are re-spotted at the
          fumble spot (no turnover) and re-scored so the QB keeps completion + YAC
          credit and is not penalized for the turnover (nflfastR ``add_qb_epa``).
        * ``wp`` — naive win probability from the ``wp_naive`` model (float64).
        * ``vegas_wp`` — spread-adjusted win probability from ``wp_spread``
          (falls back to ``wp`` when ``spread_line`` is null).
        * ``def_wp`` — defensive team win probability (``1 - wp``).
        * ``home_wp`` — home-team win probability (possession-team frame flip).
        * ``away_wp`` — away-team win probability (``1 - home_wp``).
        * ``wpa`` — win probability added (float64; null on kneel/terminal rows).
        * ``vegas_wpa`` — spread-adjusted WPA.
        * ``vegas_home_wpa`` — home-frame spread-adjusted WPA lead difference
          (kept as a real column per nflfastR; NOT null'd on kneel rows).
        * ``vegas_home_wp`` — home-team spread-adjusted win probability.
        * ``home_wp_post`` / ``away_wp_post`` — each team's win probability after
          the play (``home_wp`` / ``away_wp`` plus or minus ``wpa``; null without a
          possession team, 0.5 after a tied overtime ends the game).
        * ``extra_point_prob`` / ``two_point_conversion_prob`` — the try's make
          probability (field-goal model at the snap spot / 0.49), 0 on other plays;
          a try's ``ep`` is ``extra_point_prob + 2 * two_point_conversion_prob``
          and its seven score classes are 0, as in nflfastR.
        * ``play`` — nflfastR ``clean_pbp``'s 1/0 "normal play" filter (Float64).
        * ``name``, ``id``, ``fantasy``, ``fantasy_id``, ``fantasy_player_name``,
          ``fantasy_player_id`` — ``clean_pbp``'s player aliases, only when the
          frame carries its ``passer`` / ``rusher`` / ``receiver`` and their ids.
        * ``total_home_epa``, ``total_away_epa``, ``total_home_rush_epa``,
          ``total_away_rush_epa``, ``total_home_pass_epa``,
          ``total_away_pass_epa``, ``total_home_rush_wpa``,
          ``total_away_rush_wpa``, ``total_home_pass_wpa``,
          ``total_away_pass_wpa`` — per-game cumulative home/away-signed
          EPA/WPA running totals (nflfastR ``add_ep_variables`` /
          ``add_wp_variables`` tails; every cumsum is within ``game_id``).
        * ``air_epa``, ``yac_epa``, ``comp_air_epa``, ``comp_yac_epa``,
          ``total_home_comp_air_epa``, ``total_away_comp_air_epa``,
          ``total_home_comp_yac_epa``, ``total_away_comp_yac_epa``,
          ``total_home_raw_air_epa``, ``total_away_raw_air_epa``,
          ``total_home_raw_yac_epa``, ``total_away_raw_yac_epa`` — the air/YAC
          EPA family (nflfastR ``add_air_yac_ep_variables``): an EP re-score
          on the air-yards-projected state splits ``epa`` into its air and
          yards-after-catch components; ``comp_*`` gate to completions; the
          totals are per-game signed cumulative sums.  Null on non-qualifying
          plays (all float64).
        * ``air_wpa``, ``yac_wpa``, ``comp_air_wpa``, ``comp_yac_wpa``, and
          the eight ``total_{home,away}_{comp,raw}_{air,yac}_wpa`` mirrors —
          the air/YAC WPA family (``add_air_yac_wp_variables``), same
          structure on ``wp`` / ``wpa``.
        * ``cp`` — completion probability for intended pass plays (null
          otherwise; float64).
        * ``cpoe`` — completion probability over expected, percentage-point
          scale (null when ``complete_pass`` absent; float64).
        * ``xpass`` — expected dropback (pass) probability from the
          ``binary:logistic`` xpass model (faithful to nflfastR's ``add_xpass``;
          null outside the ``valid_play`` filter — ``season < 2006`` or any
          required input null; float64).  ``xpass_model.ubj`` is bundled with the
          package (no download); a ``models_dir`` without it falls back to the
          bundled copy.  Only when no copy can be found (a stripped install) is the
          xpass step skipped, with a ``RuntimeWarning``, and ``xpass`` / ``pass_oe``
          stay null.
        * ``pass_oe`` — dropback percent over expected, ``100 * (pass - xpass)``
          (null when ``xpass`` is null and when ``rush == 0 & pass == 0``;
          float64).
        * ``xyac_epa``, ``xyac_mean_yardage``, ``xyac_median_yardage``,
          ``xyac_success``, ``xyac_fd`` — expected yards after catch, derived
          from the single multinomial xYAC model (faithful to nflfastR's
          ``add_xyac``; null on non-qualifying plays).  ``xyac_model.ubj``
          (~34 MB) is **not** bundled in the wheel — on first use it is
          downloaded from the ``nfl_model_artifacts`` GitHub release and cached
          under ``<cache_dir>/models/`` (preserved across ``clear_cache()``).
          If the model is unavailable offline (no cache + no network) the xYAC
          step is skipped with a ``RuntimeWarning`` and the five columns stay
          null while the rest of the enrichment proceeds.
        * ``qbr_epa``, ``weight``, ``non_fumble_sack``, ``sack_epa``,
          ``pass_epa``, ``rush_epa``, ``pen_epa``, ``sack_weight``,
          ``pass_weight``, ``rush_weight``, ``pen_weight``, ``action_play`` —
          the per-play Total-QBR EPA components (nflverse port of the ESPN
          ``__process_qbr`` step): ``qb_epa`` clamped at ``-5``/``-3.5`` (fumble),
          the win-probability leverage ``weight``, and the play-family EPA /
          weight partitions.  These are the inputs the QBR rating aggregates
          downstream (the rating itself is not computed here).
        * ``go_wp``, ``first_down_prob``, ``wp_succeed``, ``wp_fail``,
          ``fg_make_prob``, ``make_fg_wp``, ``miss_fg_wp``, ``fg_wp``,
          ``punt_wp``, ``go_boost``, ``go_wp_diff``, ``punt_wp_diff``,
          ``fg_wp_diff``, ``fourth_down_recommendation`` — the nfl4th 4th-down
          decision surface (default-on; see *add_fourth_down*).  Scored only on
          4th-down rows (``down == 4`` with a non-null ``yardline_100``); null on
          every other play.  Omitted / all-null when *add_fourth_down* is
          ``False`` or the 4th-down models are unavailable offline.

    Raises:
        ValueError: when ``method`` is not ``"lead_diff"``, or required
            contract columns are absent from ``df``.
        FileNotFoundError: in strict mode, when a model cannot be obtained
            (the message names the artifact).

    Example:
        Quick start::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp

            pbp = load_nfl_pbp([2023])
            enriched = enrich_nfl_pbp(pbp)
            print(enriched.select("ep", "epa", "wp", "wpa").head())

        Pandas output::

            from sportsdataverse.nfl import load_nfl_pbp
            from sportsdataverse.nfl.ep_wp import enrich_nfl_pbp

            enriched_pd = enrich_nfl_pbp(load_nfl_pbp([2023]), return_as_pandas=True)
            print(enriched_pd[["ep", "epa", "wp", "wpa"]].head())

        Pipeline next step::

            enriched.filter(pl.col("play_type") == "pass").select("posteam", "epa", "cp", "cpoe").head()

        See Also:
            * `nflfastR`_ -- the R package whose ``helper_add_ep_wp.R`` this
              method mirrors.
            * `nflreadpy`_ -- Python parity wrapper for nflverse loaders.

        .. _nflfastR: https://www.nflfastr.com
        .. _nflreadpy: https://github.com/nflverse/nflreadpy
    """
    if method != "lead_diff":
        raise ValueError(
            f"enrich_nfl_pbp: unknown method {method!r}; expected 'lead_diff' (the only supported method)."
        )

    _validate_enrich_input(df)
    strict = _models_strict(strict)

    # Resolve the scorers off the module so monkeypatched stubs in tests and any
    # future indirection are honored.
    import sportsdataverse.nfl.ep_wp as _self

    # 1. EP — score on the feature-substituted frame (kickoff / down-NA), then
    #    keep ``ep`` as the start-of-play estimate.  We score a substituted COPY
    #    so the original raw feature columns survive for the EPA overlays.
    substituted = _apply_feature_substitution(df, touchback_yardline=touchback_yardline)
    # The NFL path calls the scorer exactly as before (test stubs rely on the bare call).
    if ep_point_values is None:
        scored = _self.calculate_expected_points(substituted)
    else:
        scored = _self.calculate_expected_points(substituted, ep_point_values=ep_point_values)
    # Carry the freshly-scored ``ep`` (+ class probs) back onto the ORIGINAL
    # (un-substituted) frame so downstream overlays read the real columns.
    ep_cols = ["ep", *_EP_CLASS_NAMES]
    raw = df.drop([c for c in ep_cols if c in df.columns])
    raw = pl.concat([raw, scored.select([c for c in ep_cols if c in scored.columns])], how="horizontal")
    # 1b. Tries: nflfastR's make probabilities replace the model's 1st-and-10 proxy.
    raw = _apply_try_values(raw, strict=strict)

    # 2. EPA — native lead-difference + scoring/end-of-half/OT overlays.
    raw = _derive_epa(raw)

    # 2b. qb_epa — equals epa everywhere except completed-pass-then-fumble plays,
    #     which are re-spotted at the fumble spot (no turnover) and re-scored so
    #     the QB keeps completion + YAC credit (nflfastR add_qb_epa).
    raw = _derive_qb_epa(raw)

    # 2c. Air/YAC EPA family — nflfastR add_air_yac_ep_variables (an EP
    #     re-score on the air-yards-projected state; nflfastR order runs it
    #     right after the EP/EPA step and before WP).  Also the point where
    #     air_epa becomes a real column, which calculate_xyac (step 6) then
    #     consumes verbatim instead of re-deriving it.
    raw = _self._derive_air_yac_epa(raw)

    # 3. WP — naive + spread-adjusted.
    raw = raw.drop([c for c in ("wp", "vegas_wp") if c in raw.columns])
    # overtime=False: step 3b's overlay values every qtr > 4 row from the full pbp (kickoffs and tries included)
    raw = _self.calculate_win_probability(raw, overtime=False)

    # 3a. Regulation tries and kickoffs — nflfastR overwrites the model's value of a try with the
    #     value of the other team's first snap after it (weighted by the make probability) and the
    #     value of a kickoff with the receiving team's first snap (add_wp_variables' PAT and kickoff
    #     fixes).  Overtime rows are left to step 3b.
    raw = _self._apply_try_kickoff_wp_overlay(raw, league=league)

    # 3b. Overtime — nflfastR runs the WP boosters on regulation only and values
    #     qtr > 4 with its rule-aware overtime model (helper_add_ot_wp.R, ported in
    #     _ot_wp).  Without this, overtime WP is a model extrapolation outside its
    #     own training domain.  Spring-football leagues get null.
    raw = _self._apply_ot_wp_overlay(raw, league=league)

    # 4. WPA + home/away/def WP — native lead-of-home-WP + posteam perspective.
    raw = raw.drop([c for c in ("home_wp", "away_wp", "def_wp", "wpa", "vegas_wpa") if c in raw.columns])
    raw = _derive_wpa(raw, keep_wp_team=True)
    raw = _add_wp_post(raw)

    # 4b. Air/YAC WPA family — nflfastR master add_air_yac_wp_variables (naive WP of the
    #     state where the pass arrives; overtime passes through the overtime model).
    raw = _self._derive_air_yac_wpa(raw)

    # 5. CP / CPOE.
    raw = _self.calculate_completion_probability(raw)

    # 5b. xpass / pass_oe — faithful nflfastR add_xpass (single binary:logistic
    # xpass_model.ubj).  Needs wp / vegas_wp (present after the WP step).  When
    # the model is genuinely unavailable offline we skip gracefully with a
    # RuntimeWarning and emit null xpass / pass_oe so the column set stays stable.
    try:
        raw = _self.calculate_xpass(raw, models_dir=models_dir)
    except FileNotFoundError as exc:
        if strict:
            raise
        import warnings

        warnings.warn(
            f"enrich_nfl_pbp: skipping xpass step — {type(exc).__name__}: {exc}.",
            RuntimeWarning,
            stacklevel=2,
        )
        raw = raw.with_columns([pl.lit(None, dtype=pl.Float64).alias(c) for c in ("xpass", "pass_oe")])

    # 6. xYAC — faithful nflfastR add_xyac (single multinomial xyac_model.ubj +
    # the EP-rescored derivation). When the model file is present this populates
    # the five xyac_* columns; if it is genuinely missing we skip gracefully with
    # a RuntimeWarning rather than failing the whole enrichment.
    try:
        raw = _self.calculate_xyac(raw, models_dir=models_dir)
    except (FileNotFoundError, pl.exceptions.ColumnNotFoundError) as exc:
        if strict and isinstance(exc, FileNotFoundError):
            raise
        import warnings

        # FileNotFoundError → xyac_model.ubj genuinely unavailable (offline,
        # no cache).  ColumnNotFoundError is a defensive catch: calculate_xyac
        # now derives air_epa from the yac == 0 outcome when it is absent, so a
        # missing-column failure should no longer fire on the Shield-native
        # path — but if some other required input column is genuinely missing
        # we degrade gracefully rather than failing the whole enrichment.
        warnings.warn(
            f"enrich_nfl_pbp: skipping xYAC step — {type(exc).__name__}: {exc}.",
            RuntimeWarning,
            stacklevel=2,
        )
        # Schema stability: emit the five xyac_* columns as all-null so the
        # returned frame has a stable column set whether or not the model
        # could be obtained (matches calculate_xyac + the ESPN __process_xyac
        # contract — callers can always select the columns).
        raw = raw.with_columns(
            [pl.lit(None, dtype=pl.Float64).alias(c) for c in _XYAC_OUT_COLS if c not in raw.columns]
        )

    # 7. QBR components — nflverse port of the ESPN __process_qbr step. Needs
    #    qb_epa (step 2b) and home_wp (step 4) which are now both present.
    raw = _derive_qbr_epa(raw)

    # 7b. nflfastR's success and first_down, which the Shield-built frame did not carry.
    raw = _add_success_first_down(raw)
    raw = _add_clean_pbp_columns(raw)

    # 8. 4th-down decision surface — default-on, scored only on the qualifying
    #    4th-down rows and null elsewhere (nfl4th add_4th_probs + recommendation).
    if add_fourth_down:
        raw = _add_fourth_down_decisions(raw, strict=strict)

    if return_as_pandas:
        return raw.to_pandas()
    return raw
