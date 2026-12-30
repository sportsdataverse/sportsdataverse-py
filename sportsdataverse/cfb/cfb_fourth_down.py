"""Fourth-down decision surface for college football (cfb4th port).

Faithful Python port of `cfb4th <https://github.com/sportsdataverse/cfb4th>`_'s
``add_4th_probs()`` against THIS package's bundled EP (8-feat softprob) and
WP-spread (13-feat logistic) boosters. The surface mirrors the R reference's
three decision paths plus the max-WP recommendation:

* **go** — :func:`get_go_wp` (cfb4th ``get_go_wp``): a 76-class yards-gained
  distribution (``fd_model``) is expanded per play, each outcome's hypothetical
  post-play game state is scored with EP -> WP, and the option value is the
  prob-weighted WP. Emits ``go_wp`` / ``first_down_prob`` / ``wp_succeed`` /
  ``wp_fail``.
* **punt** — :func:`get_punt_wp` (cfb4th ``get_punt_wp``): a bundled punt
  end-yardline distribution (``punt_distribution``) is joined per play, field +
  possession are flipped, and the option value is the prob-weighted WP of the
  receiving team's ensuing drive (from the punting team's perspective). Emits
  ``punt_wp``.
* **field goal** — :func:`get_fg_wp` (cfb4th ``get_fg_wp``): a make-probability
  model (``fg_model``, the cfb4th ``mgcv::bam(result ~ s(yards_to_goal))``
  binomial GAM) weights the made-FG WP (opponent receives a kickoff, +3) against
  the missed-FG WP (opponent takes over at the spot). Emits ``fg_make_prob`` /
  ``make_fg_wp`` / ``miss_fg_wp`` / ``fg_wp``.

The combiner :func:`get_4th_down_probs` adds all of the above plus a
``fourth_down_recommendation`` (the max-WP choice among go/punt/field_goal) and a
per-option ``*_wp_diff`` (option WP minus the recommended option's WP, so the
recommended option's diff is 0 and the others are <= 0).

Feature-contract mapping (cfb4th name -> this package's processed ``plays_json``
column), identical to the reviewed GO-path port in ``cfbfastR-cfb-data``::

    down                          start.down
    distance                      start.distance
    yards_to_goal                 start.yardsToEndzone
    pos_team_spread               start.pos_team_spread
    pos_score_diff_start          pos_score_diff_start
    TimeSecsRem                   start.TimeSecsRem
    adj_TimeSecsRem               start.adj_TimeSecsRem
    pos_team_receives_2H_kickoff  start.pos_team_receives_2H_kickoff
    pos_team_timeouts_rem_before  start.posTeamTimeouts
    def_pos_team_timeouts_rem_before  start.defPosTeamTimeouts
    is_home                       start.is_home
    period                        period
    season                        season
    overUnder                     overUnder
    homeTeamSpread                homeTeamSpread

FG-model availability
---------------------
The cfb4th field-goal make-probability model is an R ``mgcv::bam`` GAM serialized
inside ``cfb4th``'s ``sysdata.rda`` / ``cfbfastR-data/models/fg_model.Rdata``.
It is bundled here as ``cfb/models/fg_model.ubj`` **only when a usable conversion
is present**. When the bundled file is absent, the go + punt surface is fully
computed and the FG columns are emitted as nulls (never fabricated); the
recommendation is taken over whichever options are available. Check
:data:`FG_MODEL_AVAILABLE` to know which mode is active.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
import polars as pl
from xgboost import Booster, DMatrix

from sportsdataverse._xgb import xgb_threads as _xgb_threads
from sportsdataverse.cfb.cfb_pbp import (
    _cfb_resource_filename,
)
from sportsdataverse.cfb.cfb_pbp import (
    ep_model as _ep_model,
)
from sportsdataverse.cfb.cfb_pbp import (
    wp_model as _wp_model,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    adjust_wp as _adjust_wp,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    infer_second_possession as _infer_second,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    ot_forced_two_point as _ot_forced_two_point,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    ot_live_wp as _ot_live_wp,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    ot_possession_over_wp as _ot_possession_over_wp,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    ot_state_impossible as _ot_state_impossible,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    ot_touchdown_wp as _ot_touchdown_wp,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    regulation_final_wp as _regulation_final_wp,
)
from sportsdataverse.cfb.cfb_wp_overtime import (
    tie_value as _tie_value,
)

#: Read from each model's published card rather than restated here. A retrain
#: that changes a feature set now propagates instead of silently disagreeing --
#: the failure mode of cfbfastR-cfb-data#70, one layer down.
from sportsdataverse.cfb.model_cards import card_features as _card_features
from sportsdataverse.cfb.model_vars import (
    CFB_MODEL_ERA_CUTS,
    _cfb_touchback_yardline_np,
    ep_class_to_score_mapping,
)

__all__ = [
    "FG_MODEL_AVAILABLE",
    "get_4th_down_probs",
    "get_fg_wp",
    "get_go_wp",
    "get_punt_wp",
]

# --- inference contracts (mirror cfbfastR-cfb-data fourth_down constants) ---
# The fourth-down model uses one-hot rule-era dummies (era0..era3), which beat the
# ordinal factor out-of-fold (first-down cal-MAE 0.0035 -> 0.0027). Cuts 2006/2013/2020.
FD_FEATURES = _card_features("fd_model")
FD_NUM_CLASS = 76  # gain class k -> yards = k - 10, range -10..65
FD_ERA_BOUNDS = CFB_MODEL_ERA_CUTS  # one-hot CFB rule-era factor cuts (2006/2013/2020)

EP_FEATURES = _card_features("ep_model")
WP_SPREAD_FEATURES = _card_features("wp_spread")
_EP_SCORES = np.array(
    [ep_class_to_score_mapping[i] for i in range(len(ep_class_to_score_mapping))],
    dtype=np.float64,
)

# cfb4th state field -> processed plays_json column
_PBP_COLS = {
    "down": "start.down",
    "distance": "start.distance",
    "yards_to_goal": "start.yardsToEndzone",
    "pos_team_spread": "start.pos_team_spread",
    "pos_score_diff_start": "pos_score_diff_start",
    "TimeSecsRem": "start.TimeSecsRem",
    "adj_TimeSecsRem": "start.adj_TimeSecsRem",
    "pos_team_receives_2H_kickoff": "start.pos_team_receives_2H_kickoff",
    "pos_team_timeouts_rem_before": "start.posTeamTimeouts",
    "def_pos_team_timeouts_rem_before": "start.defPosTeamTimeouts",
    "is_home": "start.is_home",
    "period": "period",
    "season": "season",
    "overUnder": "overUnder",
    "homeTeamSpread": "homeTeamSpread",
    # optional: second possession of an overtime period (CFBPlayProcess passes it;
    # without it a non-zero margin implies the second possession, a tie the first)
    "ot_second": "ot_second_possession",
    # optional: the period's first team has already scored (CFBPlayProcess passes it; a second-team
    # snap at level after that score is a feed defect, valued at the tie value)
    "ot_first_scored": "ot_first_scored",
}

# --- bundled small models ---
_punt_distribution_file = _cfb_resource_filename("sportsdataverse", "cfb/models/punt_distribution.parquet")
punt_distribution = pl.read_parquet(_punt_distribution_file)


# --- fourth-down yards model: bundled in the package (~16 MB era one-hot model) ---
# The era one-hot model (9 features) ships with the package under cfb/models/fd_model.ubj.
# _load_fd_model prefers the bundled copy, so it is version-pinned by the package. The release
# download stays only as a fallback for trimmed installs; its default cache path is keyed by the
# release tag, so a copy cached from the retired espn_cfb_model_artifacts tag is never read.
_FD_MODEL_TAG = "cfb_model_artifacts"
_FD_MODEL_URL = (
    f"https://github.com/sportsdataverse/sportsdataverse-data/releases/download/{_FD_MODEL_TAG}/fd_model.ubj"
)


def _cfb_model_cache_dir() -> Path:
    """Cache dir for download-on-demand CFB models (override: ``SDV_PY_CFB_MODEL_DIR``)."""
    override = os.environ.get("SDV_PY_CFB_MODEL_DIR")
    return Path(override) if override else Path.home() / ".cache" / "sportsdataverse" / "cfb_models"


def _fd_model_cache_path() -> Path:
    """Where the fallback looks for, and writes, ``fd_model.ubj``.

    An explicit ``SDV_PY_CFB_MODEL_DIR`` is a model the user supplied, read as
    ``<dir>/fd_model.ubj``. The default cache adds the release tag to the path.
    """
    if os.environ.get("SDV_PY_CFB_MODEL_DIR"):
        return _cfb_model_cache_dir() / "fd_model.ubj"
    return _cfb_model_cache_dir() / _FD_MODEL_TAG / "fd_model.ubj"


def _load_booster(path: Path | str) -> Booster:
    b = Booster({"nthread": _xgb_threads()})
    b.load_model(str(path))
    return b


@lru_cache(maxsize=1)
def _load_fd_model() -> Booster:
    """Load the fourth-down yards model (``fd_model.ubj``).

    Resolution order: the bundled copy (``cfb/models/fd_model.ubj``, shipped with the
    package — the normal path) -> the cache dir -> download from the
    ``cfb_model_artifacts`` release (written atomically) as a trimmed-install
    fallback. Raises :class:`FileNotFoundError` when unobtainable (offline + no cache),
    so callers / tests can skip or degrade gracefully.
    """
    name = "fd_model.ubj"
    bundled = Path(_cfb_resource_filename("sportsdataverse", f"cfb/models/{name}"))
    if bundled.exists():
        return _load_booster(bundled)
    cached = _fd_model_cache_path()
    if cached.exists():
        return _load_booster(cached)
    try:
        from sportsdataverse._codegen_runtime import _check_response
        from sportsdataverse.dl_utils import download

        cached.parent.mkdir(parents=True, exist_ok=True)
        resp = download(_FD_MODEL_URL, num_retries=5)
        _check_response(resp, _FD_MODEL_URL)  # a 403/5xx body cached as the model poisons every later load
        content = resp.content
        if not content:  # so would an empty 200
            raise ValueError(f"{_FD_MODEL_URL} answered HTTP {resp.status_code} with an empty body")
        tmp = cached.with_suffix(cached.suffix + ".tmp")
        with open(tmp, "wb") as fh:
            fh.write(content)
        os.replace(tmp, cached)
        return _load_booster(cached)
    except Exception as exc:  # pragma: no cover - network dependent
        raise FileNotFoundError(
            f"Could not obtain the fourth-down model '{name}' (not bundled, cache miss, "
            f"download from {_FD_MODEL_URL} failed: {exc}). Pre-place it at "
            f"{cached} or set SDV_PY_CFB_MODEL_DIR=<dir> holding fd_model.ubj."
        ) from exc


# FG make-probability model is optional: bundled cfb/models/fg_model.ubj when a
# usable conversion of the cfb4th GAM is present; otherwise FG columns are null.
fg_model: Booster | None = None
try:
    _fg_model_file = _cfb_resource_filename("sportsdataverse", "cfb/models/fg_model.ubj")
    import os as _os

    if _os.path.exists(_fg_model_file):
        fg_model = Booster({"nthread": _xgb_threads()})
        fg_model.load_model(_fg_model_file)
    else:  # pragma: no cover - depends on bundling
        fg_model = None
except Exception:  # pragma: no cover - defensive
    fg_model = None

FG_MODEL_AVAILABLE: bool = fg_model is not None


# --------------------------------------------------------------------------- #
# state -> EP / WP scorers (shared by go / punt / fg paths)
# --------------------------------------------------------------------------- #
#: Source columns of :data:`_PBP_COLS` the models cannot be scored without.
#:
#: ``overUnder`` / ``homeTeamSpread`` are excluded because :func:`_posteam_total`
#: has a documented fallback for them, ``ot_second`` because it is inferred from the
#: margin when absent. ``season`` is excluded because both model
#: paths already raise their own, more specific error naming the era features it
#: feeds -- see :func:`_require_season`.
_REQUIRED_PBP_COLS = tuple(
    src
    for short, src in _PBP_COLS.items()
    if short not in ("overUnder", "homeTeamSpread", "season", "ot_second", "ot_first_scored")
)


def _decision_array(value: object) -> np.ndarray:
    """Keep the model's native precision and reject scalar or frame results."""
    if not isinstance(value, np.ndarray):
        raise TypeError(f"expected a fourth-down array, got {type(value).__name__}")
    return value


def _require_season(st: pd.DataFrame, model: str) -> np.ndarray:
    """The season column, or a loud error naming what it feeds.

    A missing ``season`` makes every era dummy zero, which is not a valid
    one-hot -- the model then scores against a rule era that never existed and
    returns a plausible number. The field-goal path has always failed loudly
    here; the go-for-it path did not, and silently degraded instead.
    """
    if "season" not in st.columns or st["season"].isna().all():
        raise ValueError(
            f"the era-aware {model} requires a non-null 'season' column "
            "(era features would otherwise silently degrade to all-zero); pass "
            "'season' in the input frame -- see "
            "sportsdataverse.cfb.cfb_fourth_down._PBP_COLS"
        )
    return _decision_array(st["season"].to_numpy().astype(float))


def _to_pandas(df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Accept polars or pandas; return a pandas copy with the cfb4th-named state cols.

    Raises:
        KeyError: when a required source column is absent. Substituting ``NaN``
            instead -- the previous behavior -- did not fail anywhere near the
            mistake: the NaN poisoned the turnover bucketing, the pivot came back
            missing a bucket, and the caller died several frames later with
            ``AttributeError: 'float' object has no attribute 'to_numpy'``, which
            names neither the column nor the frame. See #395.
    """
    if hasattr(df, "to_pandas"):  # polars.DataFrame
        df = df.to_pandas()
    missing = [src for src in _REQUIRED_PBP_COLS if src not in df.columns]
    if missing:
        raise KeyError(
            "cfb_fourth_down: play-by-play frame is missing required column(s) "
            f"{missing}. Expected the cfb4th state contract "
            "(sportsdataverse.cfb.cfb_fourth_down._PBP_COLS)."
        )
    out = pd.DataFrame(index=range(len(df)))
    for short, src in _PBP_COLS.items():
        out[short] = df[src].to_numpy() if src in df.columns else np.nan
    return out


def _posteam_total(state: pd.DataFrame) -> np.ndarray:
    """(homeTeamSpread + overUnder)/2 if posteam is home else (overUnder - homeTeamSpread)/2."""
    is_home = state["is_home"].to_numpy().astype(bool)
    ou = state["overUnder"].to_numpy().astype(float)
    hs = state["homeTeamSpread"].to_numpy().astype(float)
    return _decision_array(np.where(is_home, (hs + ou) / 2.0, (ou - hs) / 2.0))


def _era_onehot(season: np.ndarray) -> dict[str, np.ndarray]:
    """One-hot CFB rule-era dummies (era0..era3) from season — cuts FD_ERA_BOUNDS.

    Matches the cfbfastR-cfb-data training construction (ERA_BOUNDS 2006/2013/2020).
    """
    lo, mid, hi = FD_ERA_BOUNDS
    return {
        "era0": (season <= lo).astype(np.int32),
        "era1": ((season > lo) & (season <= mid)).astype(np.int32),
        "era2": ((season > mid) & (season <= hi)).astype(np.int32),
        "era3": (season > hi).astype(np.int32),
    }


def _predict_ep(state: pd.DataFrame) -> np.ndarray:
    """EP for each state row: prep_ep + add_ep, using this package's softprob EP model."""
    down = state["down"].to_numpy().astype(int)
    X = pd.DataFrame(
        {
            "TimeSecsRem": state["TimeSecsRem"].to_numpy().astype(float),
            "yards_to_goal": state["yards_to_goal"].to_numpy().astype(float),
            "distance": state["distance"].to_numpy().astype(float),
            "down_1": (down == 1).astype(int),
            "down_2": (down == 2).astype(int),
            "down_3": (down == 3).astype(int),
            "down_4": (down == 4).astype(int),
            "pos_score_diff_start": state["pos_score_diff_start"].to_numpy().astype(float),
        }
    )[EP_FEATURES]
    probs = _ep_model.predict(DMatrix(X))
    if probs.ndim == 1:
        probs = probs.reshape(-1, len(_EP_SCORES))
    return _decision_array(probs @ _EP_SCORES)


def _predict_wp(state: pd.DataFrame, ep: np.ndarray) -> np.ndarray:
    """WP for each state row: prep_wp (ExpScoreDiff/spread_time/...) + add_wp."""
    adj = state["adj_TimeSecsRem"].to_numpy().astype(float)
    pos_diff = state["pos_score_diff_start"].to_numpy().astype(float)
    exp_score_diff = pos_diff + ep
    exp_ratio = exp_score_diff / (adj + 1.0)
    elapsed_share = (3600.0 - adj) / 3600.0
    # spread_time MUST match the trained-on convention: pbp_full's start.spread_time is
    # +pos_team_spread * exp(-4 * elapsed_share) (verified MAE 0.0 against the training
    # frame; mirrors NFL ep_wp.py / nfl_fourth_down.py). The previous `-1.0 *` form fed
    # the WP model a sign-inverted spread (favorites scored as underdogs).
    spread_time = state["pos_team_spread"].to_numpy().astype(float) * np.exp(-4.0 * elapsed_share)
    X = pd.DataFrame(
        {
            "pos_team_receives_2H_kickoff": state["pos_team_receives_2H_kickoff"].to_numpy().astype(float),
            "spread_time": spread_time,
            "TimeSecsRem": state["TimeSecsRem"].to_numpy().astype(float),
            "adj_TimeSecsRem": adj,
            "ExpScoreDiff_Time_Ratio": exp_ratio,
            "pos_score_diff_start": pos_diff,
            "down": state["down"].to_numpy().astype(float),
            "distance": state["distance"].to_numpy().astype(float),
            "yards_to_goal": state["yards_to_goal"].to_numpy().astype(float),
            "is_home": state["is_home"].to_numpy().astype(float),
            "pos_team_timeouts_rem_before": state["pos_team_timeouts_rem_before"].to_numpy().astype(float),
            "def_pos_team_timeouts_rem_before": state["def_pos_team_timeouts_rem_before"].to_numpy().astype(float),
            "period": state["period"].to_numpy().astype(float),
        }
    )[WP_SPREAD_FEATURES]
    # Every caller scores the state a decision LEADS to. The booster never saw a game
    # that reached overtime (see cfb_wp_overtime), and a state with no regulation time
    # left after the play is decided outright: a win, a loss, or overtime if level.
    wp = _adjust_wp(_wp_model.predict(DMatrix(X)), X, forced=_ot_forced(state))
    return _decision_array(
        _regulation_final_wp(
            wp, pos_diff, adj, state["period"].to_numpy(), _tie_value(state["pos_team_spread"].to_numpy())
        )
    )


def _ot_forced(st: pd.DataFrame) -> np.ndarray:
    """Per row: must a touchdown in this period be followed by a two-point try? (season + period)"""
    season = st["season"].to_numpy().astype(float) if "season" in st.columns else np.nan
    return _decision_array(_ot_forced_two_point(season, st["period"].to_numpy().astype(float)))


def _ot_rows(st: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray | None]:
    """Overtime rows of ``st`` with their margin, tie value, possession order, forced-try flag and
    whether the period's first team has already scored (None when the frame does not say)."""
    ot = st["period"].to_numpy().astype(float) >= 5
    margin = st["pos_score_diff_start"].to_numpy().astype(float)
    tie = _tie_value(st["pos_team_spread"].to_numpy())
    second = _infer_second(st["ot_second"].to_numpy() if "ot_second" in st.columns else None, margin)
    first_scored = (
        pd.Series(st["ot_first_scored"]).astype("boolean").fillna(False).to_numpy(dtype=bool)
        if "ot_first_scored" in st.columns
        else None
    )
    return ot, margin, tie, second, _ot_forced(st), first_scored


def _end_game_clamp(
    wp: np.ndarray,
    pos_diff: np.ndarray,
    adj: np.ndarray,
    period: np.ndarray,
    def_to: np.ndarray,
    value: float = 0.0,
) -> np.ndarray:
    """cfb4th ``end_game_fn``: leading + late + defense out of timeouts -> WP clamps.

    Every argument must come from the **resulting** (already-flipped) frame, not
    from the pre-play one. cfb4th applies this after ``flip_team()``, so
    ``pos_diff`` belongs to the team that just *received* the ball and ``def_to``
    to the team that just gave it up: *the team now holding the ball leads, and
    the team it took the ball from cannot stop the clock, so whoever is asking
    loses.*

    Feeding the original team's own columns inverts the rule -- it pins the win
    probability of the team that is AHEAD to zero. See #395.

    ``value`` is what a clamped row is pinned to, and it depends on WHOSE win
    probability ``wp`` holds. When possession changed, ``wp`` belongs to the team
    that gave the ball up, so the kneel-out is a loss (``0.0``, the default).
    When possession did not change -- a punt return touchdown hands the ball
    straight back -- ``wp`` belongs to the team doing the kneeling, so the same
    situation is a win (``1.0``).
    """
    leading_in_fourth = (pos_diff > 0) & (period == 4)
    for timeouts, seconds in enumerate((120, 80, 40)):
        wp = np.where(leading_in_fourth & (def_to == timeouts) & (adj < seconds), value, wp)
    return wp


def _flip_team_state(state: pd.DataFrame) -> pd.DataFrame:
    """cfb4th ``flip_team``: hand the ball to the other team, 1st-and-10, 6s runoff.

    Mutates a copy of ``state`` to the possession-flipped frame (timeouts swapped,
    score negated, spread negated, 2H-kickoff indicator toggled in the 1st half,
    is_home toggled, down=1, distance=10). Yard line is NOT set here (each caller
    sets ``yards_to_goal`` to its scenario value).
    """
    s = state.copy()
    period = s["period"].to_numpy().astype(float)
    recv = s["pos_team_receives_2H_kickoff"].to_numpy().astype(float)
    recv = np.where((period <= 2) & (recv == 0), 1.0, np.where((period <= 2) & (recv == 1), 0.0, recv))
    pos_to = s["pos_team_timeouts_rem_before"].to_numpy().astype(float)
    def_to = s["def_pos_team_timeouts_rem_before"].to_numpy().astype(float)
    s["pos_team_timeouts_rem_before"] = def_to
    s["def_pos_team_timeouts_rem_before"] = pos_to
    s["pos_score_diff_start"] = -s["pos_score_diff_start"].to_numpy().astype(float)
    s["pos_team_spread"] = -s["pos_team_spread"].to_numpy().astype(float)
    s["pos_team_receives_2H_kickoff"] = recv
    s["is_home"] = 1.0 - s["is_home"].to_numpy().astype(float)
    s["down"] = 1
    s["distance"] = 10
    s["TimeSecsRem"] = np.maximum(s["TimeSecsRem"].to_numpy().astype(float) - 6.0, 0.0)
    s["adj_TimeSecsRem"] = np.maximum(s["adj_TimeSecsRem"].to_numpy().astype(float) - 6.0, 0.0)
    return s


# --------------------------------------------------------------------------- #
# GO path (faithful port of cfb4th get_go_wp)
# --------------------------------------------------------------------------- #
def _gain_distribution(st: pd.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Combine capped gains before valuing conversions and turnovers."""
    n_plays = len(st)
    # step 1: fd_model 76-class yards-gained distribution per play
    fd_X = pd.DataFrame(
        {
            "down": st["down"].to_numpy().astype(float),
            "distance": st["distance"].to_numpy().astype(float),
            "yards_to_goal": st["yards_to_goal"].to_numpy().astype(float),
            "posteam_total": _posteam_total(st),
            "posteam_spread": st["pos_team_spread"].to_numpy().astype(float),
            **_era_onehot(_require_season(st, "fd_model")),
        }
    )[FD_FEATURES]
    fd_probs = _load_fd_model().predict(DMatrix(fd_X))
    if fd_probs.ndim == 1:
        fd_probs = fd_probs.reshape(n_plays, FD_NUM_CLASS)

    # step 2: expand to long (play x gain)
    gains: np.ndarray = np.arange(FD_NUM_CLASS) - 10  # -10..65
    play_idx: np.ndarray = np.repeat(np.arange(n_plays), FD_NUM_CLASS)
    gain = np.tile(gains, n_plays).astype(np.int64)
    prob = fd_probs.reshape(-1).astype(np.float64)

    ytg0 = st["yards_to_goal"].to_numpy()[play_idx].astype(np.int64)

    # step 3: cap at TD, floor impossible loss (ball on the 1)
    gain = np.where(gain > ytg0, ytg0, gain)
    gain = np.where(ytg0 - gain >= 100, ytg0 - 99, gain)

    # collapse duplicate (play, gain) rows produced by the cap (combine TD prob mass)
    long = (
        pd.DataFrame({"play_idx": play_idx, "gain": gain, "prob": prob})
        .groupby(["play_idx", "gain"], as_index=False)["prob"]
        .sum()
    )
    play_idx = long["play_idx"].to_numpy()
    gain = long["gain"].to_numpy()
    prob = long["prob"].to_numpy()
    return play_idx, gain, prob


def _states_after_gain(
    st: pd.DataFrame, play_idx: np.ndarray, gain: np.ndarray
) -> tuple[pd.DataFrame, np.ndarray, np.ndarray]:
    """Keep the offense after a conversion and hand off possession after a stop or score."""
    state = st.iloc[play_idx].reset_index(drop=True).copy()

    # step 4: update game situation per outcome
    ytg = state["yards_to_goal"].to_numpy().astype(np.int64) - gain
    turnover = (gain < state["distance"].to_numpy().astype(np.int64)).astype(int)
    state["down"] = 1

    to_mask = turnover == 1
    ytg = np.where(to_mask, 100 - ytg, ytg)

    pos_to = state["pos_team_timeouts_rem_before"].to_numpy().astype(float)
    def_to = state["def_pos_team_timeouts_rem_before"].to_numpy().astype(float)
    new_pos_to = np.where(to_mask, def_to, pos_to)
    new_def_to = np.where(to_mask, pos_to, def_to)

    period = state["period"].to_numpy().astype(float)
    recv = state["pos_team_receives_2H_kickoff"].to_numpy().astype(float)
    # one toggle, as cfb4th's case_when: two sequential np.where calls flip every 0 -> 1 back to 0
    recv = np.where((period <= 2) & to_mask, 1.0 - recv, recv)

    is_home = state["is_home"].to_numpy().astype(float)
    is_home = np.where(to_mask, 1.0 - is_home, is_home)

    spread = state["pos_team_spread"].to_numpy().astype(float)
    spread = np.where(to_mask, -spread, spread)
    pos_diff = state["pos_score_diff_start"].to_numpy().astype(float)
    pos_diff = np.where(to_mask, -pos_diff, pos_diff)

    # touchdown: ytg hit 0 (after TD cap). Score offense (+6), other team receives
    # kickoff touchback (ytg 75 from 2012, 80 before: TOUCHBACK_YARDLINE_BY_SEASON) -- same
    # possession-flip bookkeeping again.
    td_mask = ytg == 0
    pos_diff = np.where(td_mask, -pos_diff - 6.0, pos_diff)
    ytg = np.where(td_mask, _cfb_touchback_yardline_np(state["season"]), ytg)
    td_pos_to = np.where(td_mask, new_def_to, new_pos_to)
    td_def_to = np.where(td_mask, new_pos_to, new_def_to)
    new_pos_to, new_def_to = td_pos_to, td_def_to
    # one toggle, as cfb4th's case_when: two sequential np.where calls flip every 0 -> 1 back to 0
    recv = np.where((period <= 2) & td_mask, 1.0 - recv, recv)
    is_home = np.where(td_mask, 1.0 - is_home, is_home)
    spread = np.where(td_mask, -spread, spread)

    tsr = np.maximum(state["TimeSecsRem"].to_numpy().astype(float) - 6.0, 0.0)
    adj = np.maximum(state["adj_TimeSecsRem"].to_numpy().astype(float) - 6.0, 0.0)
    distance = np.where(ytg < 10, ytg, 10)

    state["yards_to_goal"] = ytg
    state["distance"] = distance
    state["pos_team_timeouts_rem_before"] = new_pos_to
    state["def_pos_team_timeouts_rem_before"] = new_def_to
    state["pos_team_receives_2H_kickoff"] = recv
    state["is_home"] = is_home
    state["pos_team_spread"] = spread
    state["pos_score_diff_start"] = pos_diff
    state["TimeSecsRem"] = tsr
    state["adj_TimeSecsRem"] = adj
    return state, turnover, td_mask


def _gain_win_probabilities(
    st: pd.DataFrame, play_idx: np.ndarray, state: pd.DataFrame, turnover: np.ndarray, td_mask: np.ndarray
) -> np.ndarray:
    """Restate each resulting board for the team that elected to go."""
    ytg = state["yards_to_goal"].to_numpy()
    distance = state["distance"].to_numpy()
    pos_diff = state["pos_score_diff_start"].to_numpy()
    adj = state["adj_TimeSecsRem"].to_numpy()
    new_def_to = state["def_pos_team_timeouts_rem_before"].to_numpy()
    is_home = state["is_home"].to_numpy()
    to_mask = turnover == 1
    # step 5: EP then WP of each resulting state
    ep = _predict_ep(state)
    wp = _predict_wp(state, ep)

    orig_is_home = st["is_home"].to_numpy().astype(float)[play_idx]
    flipped = is_home != orig_is_home
    wp = np.where(flipped, 1.0 - wp, wp)

    # end_game_fn kneel-out clamps
    succ_alive = (turnover == 0) & (~td_mask) & (ytg > 0) & (pos_diff > 0)
    wp = np.where(succ_alive & (adj < 120) & (new_def_to == 0), 1.0, wp)
    wp = np.where(succ_alive & (adj < 80) & (new_def_to == 1), 1.0, wp)
    wp = np.where(succ_alive & (adj < 40) & (new_def_to == 2), 1.0, wp)
    # `pos_diff` here is the POST-turnover value, already negated above, so
    # `> 0` means the team that just TOOK the ball leads and can kneel it out --
    # which is why the offense's win probability goes to zero. `< 0` inverted
    # it and pinned a team that turned the ball over while LEADING to a certain
    # loss (cfb4th decision_functions.R:365-367, #395).
    fail_lead = (turnover == 1) & (pos_diff > 0)
    wp = np.where(fail_lead & (adj < 120) & (new_def_to == 0), 0.0, wp)
    wp = np.where(fail_lead & (adj < 80) & (new_def_to == 1), 0.0, wp)
    wp = np.where(fail_lead & (adj < 40) & (new_def_to == 2), 0.0, wp)

    # Overtime has no clock, and a possession that ends -- stopped on downs, or a
    # touchdown and its try -- hands the other team the ball at the 25 or ends the
    # period. The regulation states built above (the opponent at the spot) don't exist.
    ot, margin0, tie0, second0, forced0, scored0 = _ot_rows(st)
    if ot.any():
        m, w, sec, fz = margin0[play_idx], tie0[play_idx], second0[play_idx], forced0[play_idx]
        fs = None if scored0 is None else scored0[play_idx]
        ot_wp = np.where(
            to_mask,
            _ot_possession_over_wp(m, w, sec, fz),
            np.where(td_mask, _ot_touchdown_wp(m, w, sec, fz), _ot_live_wp(m, 1, distance, ytg, w, sec, fz, fs)),
        )
        wp = np.where(ot[play_idx], ot_wp, wp)
    return _decision_array(wp)


def _aggregate_go_wp(
    base: pd.DataFrame, play_idx: np.ndarray, turnover: np.ndarray, prob: np.ndarray, wp: np.ndarray
) -> pd.DataFrame:
    n_plays = len(base)
    # step 6: aggregate
    res = pd.DataFrame({"play_idx": play_idx, "turnover": turnover, "prob": prob, "wp": wp})
    res["wt_wp"] = res["prob"] * res["wp"]
    go = res.groupby("play_idx").agg(go_wp=("wt_wp", "sum")).reset_index()

    grp = res.groupby(["play_idx", "turnover"])
    cond = grp.apply(
        lambda g: pd.Series({"pct": g["prob"].sum(), "wp": (g["prob"] * g["wp"]).sum() / g["prob"].sum()}),
        include_groups=False,
    ).reset_index()
    piv = cond.pivot(index="play_idx", columns="turnover")
    pct0 = piv["pct"].get(0)
    wp0 = piv["wp"].get(0)
    wp1 = piv["wp"].get(1)
    report = pd.DataFrame({"play_idx": piv.index})

    def _bucket(col: pd.Series | None, fill: float) -> np.ndarray:
        """A turnover bucket that no outcome landed in, as a full-length column.

        `.to_numpy()` used to be applied to the scalar fallback rather than to
        the Series, so an absent bucket raised `AttributeError: 'float' object
        has no attribute 'to_numpy'` instead of filling (#395).
        """
        if col is None:
            return np.full(len(piv.index), fill, dtype=float)
        return _decision_array(col.to_numpy())

    report["first_down_prob"] = _bucket(pct0, 0.0)
    report["wp_succeed"] = _bucket(wp0, np.nan)
    report["wp_fail"] = _bucket(wp1, np.nan)

    merged = (
        pd.DataFrame({"play_idx": np.arange(n_plays)})
        .merge(go, on="play_idx", how="left")
        .merge(report, on="play_idx", how="left")
    )
    out = base.copy()
    out["go_wp"] = merged["go_wp"].to_numpy()
    out["first_down_prob"] = merged["first_down_prob"].to_numpy()
    out["wp_succeed"] = merged["wp_succeed"].to_numpy()
    out["wp_fail"] = merged["wp_fail"].to_numpy()
    return out


def get_go_wp(pbp_df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Expected win probability of going for it on 4th down (cfb4th ``get_go_wp``).

    Args:
        pbp_df: Play-by-play frame (polars or pandas) of fourth-down situations
            carrying the ``start.*`` state columns in :data:`_PBP_COLS`.

    Returns:
        A pandas copy of ``pbp_df`` plus ``go_wp`` (prob-weighted WP of going for
        it), ``first_down_prob`` (P(conversion)), ``wp_succeed`` (mean WP over
        conversion outcomes) and ``wp_fail`` (mean WP over failure outcomes).
        ``go_wp`` is always in [0, 1]; the conditional columns are in [0, 1] but
        can be NaN for degenerate goal-line plays where one outcome bucket is
        empty (matches the R reference ``pivot_wider`` NA behavior).

    Raises:
        KeyError: If ``pbp_df`` is missing a required state column from
            :data:`_PBP_COLS`. The frame is validated up front rather than
            substituting ``NaN``, which used to surface far downstream as
            ``AttributeError: 'float' object has no attribute 'to_numpy'``.
        ValueError: If ``season`` is absent or all-null. The era-aware models
            would otherwise score against an all-zero one-hot -- a rule era that
            never existed -- and return a plausible number.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_fourth_down import get_go_wp

            import polars as pl

            # The `start.*` state contract -- a 4th & 10 from midfield, tied,
            # early in the 2nd quarter. Every column here is required; a missing
            # one raises KeyError naming it.
            fourth_down_rows = pl.DataFrame(
                [
                    {
                        "start.down": 4,
                        "start.distance": 10,
                        "start.yardsToEndzone": 50,
                        "start.pos_team_spread": 3.0,
                        "pos_score_diff_start": 0,
                        "start.TimeSecsRem": 900,
                        "start.adj_TimeSecsRem": 1800,
                        "start.pos_team_receives_2H_kickoff": 1,
                        "start.posTeamTimeouts": 3,
                        "start.defPosTeamTimeouts": 3,
                        "start.is_home": 1,
                        "period": 2,
                        "season": 2023,
                        "overUnder": 55.5,
                        "homeTeamSpread": -3.0,
                    }
                ]
            )

            out = get_go_wp(fourth_down_rows)
            print(out[["go_wp", "first_down_prob"]].head())
    """
    n_plays = len(pbp_df)
    base = (pbp_df.to_pandas() if hasattr(pbp_df, "to_pandas") else pd.DataFrame(pbp_df)).reset_index(drop=True)
    if n_plays == 0:
        out = base.copy()
        for c in ("go_wp", "first_down_prob", "wp_succeed", "wp_fail"):
            out[c] = pd.Series([], dtype=float)
        return out

    st = _to_pandas(pbp_df)

    # A play with no yards_to_goal or distance (e.g. a penalty or timeout row tagged down 4) has no
    # go-for-it outcome. Its NaN used to be cast to int64 below, giving a garbage gain distribution
    # instead of NaN. Each play is independent, so the rest are computed alone, unchanged.
    ok = (st["yards_to_goal"].notna() & st["distance"].notna()).to_numpy()
    if not ok.all():
        part = get_go_wp(base[ok].reset_index(drop=True))
        out = base.copy()
        for c in ("go_wp", "first_down_prob", "wp_succeed", "wp_fail"):
            out[c] = np.nan
            out.loc[ok, c] = part[c].to_numpy()
        return out

    play_idx, gain, prob = _gain_distribution(st)
    state, turnover, td_mask = _states_after_gain(st, play_idx, gain)
    wp = _gain_win_probabilities(st, play_idx, state, turnover, td_mask)
    return _aggregate_go_wp(base, play_idx, turnover, prob, wp)


# --------------------------------------------------------------------------- #
# PUNT path (faithful port of cfb4th get_punt_wp)
# --------------------------------------------------------------------------- #
def _punt_outcomes(supported: pd.DataFrame, st: pd.DataFrame) -> pd.DataFrame:
    """Weight the receiving team's field position, including possession after a return TD."""
    state = supported.copy()
    ytg_end = supported["yards_to_goal_end"].to_numpy().astype(np.int64)
    pct = supported["pct"].to_numpy().astype(float)

    # flip possession to the receiving team's ensuing drive
    flipped_state = _flip_team_state(state[list(_PBP_COLS.keys())])
    # receiving team starts at (100 - yards_to_goal_end); a return TD (end==100)
    # is handled by giving the punting team a kickoff touchback (handled via flip-back)
    return_td = ytg_end == 100
    new_ytg = 100 - ytg_end
    # return TD: receiving team scored, punting team now receives a kickoff touchback.
    # net effect on the (already once-flipped) receiving-team frame: flip score by
    # -7 and place the ball at the season's touchback spot (TOUCHBACK_YARDLINE_BY_SEASON)
    # from the punting team's perspective. cfb4th sets yards_to_goal = 75 (every season)
    # and pos_score_diff_start = -pos_diff - 7 on the punting team.
    new_ytg = np.where(return_td, _cfb_touchback_yardline_np(flipped_state["season"]), new_ytg)
    flipped_state["yards_to_goal"] = new_ytg
    # the punt distribution has the muffs the receiving team recovered, not those it lost; on a return TD undo the
    # one flip so the punting team is the possessing team again (receives kickoff)
    pos_diff_flipped = flipped_state["pos_score_diff_start"].to_numpy().astype(float)
    # cfb4th negates the ALREADY-FLIPPED differential and then subtracts seven,
    # which leaves the punting team's own lead minus the return touchdown:
    # -(-orig) - 7 == orig - 7. The previous `-(-pos_diff_flipped) - 7` was a
    # double negation that reduced to `-orig - 7`, turning a 10-point lead into
    # a 17-point deficit (#395).
    rtd_pos_diff = -pos_diff_flipped - 7.0
    flipped_state["pos_score_diff_start"] = np.where(return_td, rtd_pos_diff, pos_diff_flipped)
    # on a return TD restore is_home / spread / timeouts / kickoff to the punting team
    orig = state[list(_PBP_COLS.keys())]
    for col in (
        "is_home",
        "pos_team_spread",
        "pos_team_receives_2H_kickoff",
        "pos_team_timeouts_rem_before",
        "def_pos_team_timeouts_rem_before",
    ):
        flipped_state[col] = np.where(
            return_td, orig[col].to_numpy().astype(float), flipped_state[col].to_numpy().astype(float)
        )
    # goal-to-go distance shrink on the new field position
    flipped_state["distance"] = np.where(new_ytg < 10, new_ytg, 10)

    ep = _predict_ep(flipped_state)
    wp = _predict_wp(flipped_state, ep)

    # WP is from whoever possesses in flipped_state; flip back to the punting team
    # unless we already restored possession (return TD).
    new_is_home = flipped_state["is_home"].to_numpy().astype(float)
    orig_is_home = orig["is_home"].to_numpy().astype(float)
    possession_changed = new_is_home != orig_is_home
    wp = np.where(possession_changed, 1.0 - wp, wp)

    # end_game_fn, read off the RESULTING frame exactly as cfb4th does: the
    # receiving team leads and the punting team is out of timeouts, so the
    # punting team's win probability is zero. Passing `orig`'s differential here
    # inverted it and pinned the team that was AHEAD to zero (#395).
    #
    # The kneel-out is only a LOSS for the team being asked about when the ball
    # actually changed hands. A punt return touchdown hands it straight back, so
    # on those rows `wp` already belongs to the kneeling team and the same
    # situation is a WIN. cfb4th clamps both to zero, which pins a punting team
    # still leading after conceding the score to a certain loss; return-TD rows
    # carry under 1% of the mass on average, so this is a small deliberate divergence
    # rather than a faithful port.
    clamp_args = (
        flipped_state["pos_score_diff_start"].to_numpy().astype(float),
        flipped_state["adj_TimeSecsRem"].to_numpy().astype(float),
        flipped_state["period"].to_numpy().astype(float),
        flipped_state["def_pos_team_timeouts_rem_before"].to_numpy().astype(float),
    )
    wp = np.where(
        possession_changed,
        _end_game_clamp(wp, *clamp_args, value=0.0),
        _end_game_clamp(wp, *clamp_args, value=1.0),
    )

    # overtime: a punt only ends the possession (see get_go_wp)
    ot, margin, tie, second, forced, _ = _ot_rows(st)
    idx = supported["play_idx"].to_numpy()
    wp = np.where(ot[idx], _ot_possession_over_wp(margin[idx], tie[idx], second[idx], forced[idx]), wp)

    return (
        pd.DataFrame({"play_idx": idx, "wt_wp": pct * wp})
        .groupby("play_idx", as_index=False)["wt_wp"]
        .sum()
        .rename(columns={"wt_wp": "punt_wp"})
    )


def get_punt_wp(pbp_df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Expected win probability of punting on 4th down (cfb4th ``get_punt_wp``).

    Args:
        pbp_df: Play-by-play frame (polars or pandas) of fourth-down situations.

    Returns:
        A pandas copy of ``pbp_df`` plus ``punt_wp`` (prob-weighted WP of punting,
        from the punting team's perspective). ``punt_wp`` is NaN where the punt
        end-yardline distribution has no support for the play's ``yards_to_goal``
        (e.g. inside the 31, where punting is dominated and the cfb4th table is
        empty -- matching the R reference's left-join NA behavior).

    Raises:
        KeyError: If ``pbp_df`` is missing a required state column from
            :data:`_PBP_COLS`. The frame is validated up front rather than
            substituting ``NaN``, which used to surface far downstream as
            ``AttributeError: 'float' object has no attribute 'to_numpy'``.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_fourth_down import get_punt_wp

            import polars as pl

            # The `start.*` state contract -- a 4th & 10 from midfield, tied,
            # early in the 2nd quarter. Every column here is required; a missing
            # one raises KeyError naming it.
            fourth_down_rows = pl.DataFrame(
                [
                    {
                        "start.down": 4,
                        "start.distance": 10,
                        "start.yardsToEndzone": 50,
                        "start.pos_team_spread": 3.0,
                        "pos_score_diff_start": 0,
                        "start.TimeSecsRem": 900,
                        "start.adj_TimeSecsRem": 1800,
                        "start.pos_team_receives_2H_kickoff": 1,
                        "start.posTeamTimeouts": 3,
                        "start.defPosTeamTimeouts": 3,
                        "start.is_home": 1,
                        "period": 2,
                        "season": 2023,
                        "overUnder": 55.5,
                        "homeTeamSpread": -3.0,
                    }
                ]
            )

            out = get_punt_wp(fourth_down_rows)
            print(out[["punt_wp"]].head())
    """
    n_plays = len(pbp_df)
    base = (pbp_df.to_pandas() if hasattr(pbp_df, "to_pandas") else pd.DataFrame(pbp_df)).reset_index(drop=True)
    if n_plays == 0:
        out = base.copy()
        out["punt_wp"] = pd.Series([], dtype=float)
        return out

    st = _to_pandas(pbp_df)
    st["play_idx"] = np.arange(n_plays)

    pdist = punt_distribution.to_pandas()  # yards_to_goal, yards_to_goal_end, pct

    # join the punt end-yardline distribution per play
    long = st.merge(pdist, left_on="yards_to_goal", right_on="yards_to_goal", how="left", suffixes=("", "_dist"))
    has_dist = long["yards_to_goal_end"].notna().to_numpy()

    # plays with no distribution support -> punt_wp NaN (R left-join NA)
    supported = long[has_dist].reset_index(drop=True)
    if len(supported) == 0:
        out = base.copy()
        out["punt_wp"] = np.nan
        return out

    agg = _punt_outcomes(supported, st)
    merged = pd.DataFrame({"play_idx": np.arange(n_plays)}).merge(agg, on="play_idx", how="left")
    out = base.copy()
    out["punt_wp"] = merged["punt_wp"].to_numpy()
    return out


# --------------------------------------------------------------------------- #
# FG path (faithful port of cfb4th get_fg_wp)
# --------------------------------------------------------------------------- #
def _fg_make_prob(st: pd.DataFrame) -> np.ndarray:
    """Make-probability per play from the cfb4th GAM (``fg_model``) + its clamps.

    cfb4th evaluates ``mgcv::bam(result ~ s(yards_to_goal))`` then applies two
    post-clamps: zero out beyond 42 yards-to-goal (>~59 yd kick) and shrink kicks
    at/over 35 yards-to-goal by 0.9 (bot conservatism). Returns NaN when the FG
    model isn't bundled (callers null the FG columns).
    """
    ytg = st["yards_to_goal"].to_numpy().astype(float)
    if fg_model is None:
        return np.full(len(st), np.nan)
    # The bundled fg_model is the converted GAM; predict make-probability on the
    # single yards_to_goal feature, then apply the cfb4th post-clamps.
    X = pd.DataFrame({"yards_to_goal": ytg})
    fnames = fg_model.feature_names or ["yards_to_goal"]
    # The era-augmented fg_model expects era0..era3; add them only when the bundled
    # model declares them (keeps the single-feature GAM path working unchanged).
    if any(str(f).startswith("era") for f in fnames):
        # The era-aware fg_model needs `season` to build the era dummies. `_to_pandas`
        # backfills a missing source column with NaN rather than raising, which would
        # silently yield all-zero era features (wrong predictions). Fail loudly instead
        # -- `season` is a documented required column (see _PBP_COLS).
        if "season" not in st.columns or st["season"].isna().all():
            raise ValueError(
                "the bundled era-aware fg_model requires a non-null 'season' column "
                "(era features would otherwise silently degrade to all-zero); pass "
                "'season' in the input frame -- see sportsdataverse.cfb.cfb_fourth_down._PBP_COLS"
            )
        X = X.assign(**_era_onehot(st["season"].to_numpy().astype(float)))
    # float64: xgboost predicts float32, and a float32 make_prob keeps the 0.9 clamp and fg_wp's
    # (1 - make_prob) in float32 too (NumPy 2 scalar promotion), ~3e-8 of rounding that go_boost
    # multiplies by 100.
    prob = fg_model.predict(DMatrix(X[fnames] if set(fnames) <= set(X.columns) else X)).astype(np.float64)
    prob = np.where(ytg > 42, 0.0, prob)
    prob = np.where(ytg >= 35, 0.9 * prob, prob)
    return _decision_array(prob)


def _field_goal_outcomes(st: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Value a kickoff after a make and the turnover spot following a miss."""
    orig = st[list(_PBP_COLS.keys())]
    orig_is_home = orig["is_home"].to_numpy().astype(float)

    # made FG: kicking team kicks off, opponent receives touchback (ytg 75 from 2012, 80 before) and
    # the kicking team is now +3 (so the receiving team's pos_score_diff -3).
    make_state = _flip_team_state(orig)
    make_state["yards_to_goal"] = _cfb_touchback_yardline_np(make_state["season"])
    make_state["distance"] = 10
    make_state["pos_score_diff_start"] = make_state["pos_score_diff_start"].to_numpy().astype(float) - 3.0
    ep_make = _predict_ep(make_state)
    wp_make = _predict_wp(make_state, ep_make)
    make_changed = make_state["is_home"].to_numpy().astype(float) != orig_is_home
    wp_make = np.where(make_changed, 1.0 - wp_make, wp_make)
    # Read off the RESULTING frame, as cfb4th does -- see _end_game_clamp. The
    # pre-play columns pinned a team kicking while AHEAD to zero (#395).
    wp_make = _end_game_clamp(
        wp_make,
        make_state["pos_score_diff_start"].to_numpy().astype(float),
        make_state["adj_TimeSecsRem"].to_numpy().astype(float),
        make_state["period"].to_numpy().astype(float),
        make_state["def_pos_team_timeouts_rem_before"].to_numpy().astype(float),
    )

    # missed FG: opponent takes over at the spot (ytg = 100 - kicking ytg, capped 80).
    miss_state = _flip_team_state(orig)
    miss_ytg = 100 - orig["yards_to_goal"].to_numpy().astype(float)
    miss_ytg = np.where(miss_ytg > 80, 80, miss_ytg)
    miss_ytg = np.where(miss_ytg < 1, 1, miss_ytg)
    miss_state["yards_to_goal"] = miss_ytg
    miss_state["distance"] = np.where(miss_ytg < 10, miss_ytg, 10)
    ep_miss = _predict_ep(miss_state)
    wp_miss = _predict_wp(miss_state, ep_miss)
    miss_changed = miss_state["is_home"].to_numpy().astype(float) != orig_is_home
    wp_miss = np.where(miss_changed, 1.0 - wp_miss, wp_miss)
    wp_miss = _end_game_clamp(
        wp_miss,
        miss_state["pos_score_diff_start"].to_numpy().astype(float),
        miss_state["adj_TimeSecsRem"].to_numpy().astype(float),
        miss_state["period"].to_numpy().astype(float),
        miss_state["def_pos_team_timeouts_rem_before"].to_numpy().astype(float),
    )

    # overtime: the kick ends the possession either way (see get_go_wp)
    ot, margin, tie, second, forced, _ = _ot_rows(st)
    wp_make = np.where(ot, _ot_possession_over_wp(margin + 3.0, tie, second, forced), wp_make)
    wp_miss = np.where(ot, _ot_possession_over_wp(margin, tie, second, forced), wp_miss)
    return wp_make, wp_miss


def get_fg_wp(pbp_df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Expected win probability of attempting a field goal (cfb4th ``get_fg_wp``).

    Args:
        pbp_df: Play-by-play frame (polars or pandas) of fourth-down situations.

    Returns:
        A pandas copy of ``pbp_df`` plus ``fg_make_prob``, ``make_fg_wp``,
        ``miss_fg_wp`` and ``fg_wp`` (= make_prob*make_wp + (1-make_prob)*miss_wp,
        from the kicking team's perspective). All four are NaN when the FG model
        is not bundled (:data:`FG_MODEL_AVAILABLE` is False) -- probabilities are
        never fabricated.

    Raises:
        KeyError: If ``pbp_df`` is missing a required state column from
            :data:`_PBP_COLS`. The frame is validated up front rather than
            substituting ``NaN``, which used to surface far downstream as
            ``AttributeError: 'float' object has no attribute 'to_numpy'``.
        ValueError: If ``season`` is absent or all-null. The era-aware models
            would otherwise score against an all-zero one-hot -- a rule era that
            never existed -- and return a plausible number.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_fourth_down import get_fg_wp

            import polars as pl

            # The `start.*` state contract -- a 4th & 10 from midfield, tied,
            # early in the 2nd quarter. Every column here is required; a missing
            # one raises KeyError naming it.
            fourth_down_rows = pl.DataFrame(
                [
                    {
                        "start.down": 4,
                        "start.distance": 10,
                        "start.yardsToEndzone": 50,
                        "start.pos_team_spread": 3.0,
                        "pos_score_diff_start": 0,
                        "start.TimeSecsRem": 900,
                        "start.adj_TimeSecsRem": 1800,
                        "start.pos_team_receives_2H_kickoff": 1,
                        "start.posTeamTimeouts": 3,
                        "start.defPosTeamTimeouts": 3,
                        "start.is_home": 1,
                        "period": 2,
                        "season": 2023,
                        "overUnder": 55.5,
                        "homeTeamSpread": -3.0,
                    }
                ]
            )

            out = get_fg_wp(fourth_down_rows)
            print(out[["fg_make_prob", "fg_wp"]].head())
    """
    n_plays = len(pbp_df)
    base = (pbp_df.to_pandas() if hasattr(pbp_df, "to_pandas") else pd.DataFrame(pbp_df)).reset_index(drop=True)
    cols = ("fg_make_prob", "make_fg_wp", "miss_fg_wp", "fg_wp")
    if n_plays == 0:
        out = base.copy()
        for c in cols:
            out[c] = pd.Series([], dtype=float)
        return out

    st = _to_pandas(pbp_df)
    make_prob = _fg_make_prob(st)

    if fg_model is None:
        out = base.copy()
        for c in cols:
            out[c] = np.nan
        return out

    wp_make, wp_miss = _field_goal_outcomes(st)
    fg_wp = make_prob * wp_make + (1.0 - make_prob) * wp_miss
    out = base.copy()
    out["fg_make_prob"] = make_prob
    out["make_fg_wp"] = wp_make
    out["miss_fg_wp"] = wp_miss
    out["fg_wp"] = fg_wp
    return out


# --------------------------------------------------------------------------- #
# combiner (faithful port of cfb4th add_4th_probs) + recommendation
# --------------------------------------------------------------------------- #
def _recommend_fourth_down(out: pd.DataFrame) -> pd.DataFrame:
    """Compare available options in the original tie-breaking order."""
    go_wp = out["go_wp"].to_numpy().astype(float)
    fg_wp = out["fg_wp"].to_numpy().astype(float)
    punt_wp = out["punt_wp"].to_numpy().astype(float)

    # cfb4th go_boost: 100 * (go_wp - max(fg_wp, punt_prob)), punt NaN -> 0
    punt_prob = np.where(np.isnan(punt_wp), 0.0, punt_wp)
    max_non_go = np.nanmax(np.vstack([fg_wp, punt_prob]), axis=0)
    out["go_boost"] = 100.0 * (go_wp - max_non_go)

    # recommendation: argmax over available options
    option_names = np.array(["go", "field_goal", "punt"])
    stacked = np.vstack([go_wp, fg_wp, punt_wp])  # 3 x n
    # NaN options can't be chosen
    stacked_for_argmax = np.where(np.isnan(stacked), -np.inf, stacked)
    best_idx = np.argmax(stacked_for_argmax, axis=0)
    best_wp = stacked_for_argmax[best_idx, np.arange(stacked.shape[1])]
    rec = option_names[best_idx]
    rec = np.where(np.isneginf(best_wp), None, rec)  # no option available
    out["fourth_down_recommendation"] = rec

    best_wp_clean = np.where(np.isneginf(best_wp), np.nan, best_wp)
    out["go_wp_diff"] = go_wp - best_wp_clean
    out["fg_wp_diff"] = fg_wp - best_wp_clean
    out["punt_wp_diff"] = punt_wp - best_wp_clean
    return out


_DECISION_COLUMNS = (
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
)


def _fourth_down_options(base: pd.DataFrame, pbp_df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Attach each model's outputs in play order, independent of the input index."""
    go = get_go_wp(pbp_df)
    fg = get_fg_wp(pbp_df)
    punt = get_punt_wp(pbp_df)

    out = base.copy()
    out["go_wp"] = go["go_wp"].to_numpy()
    out["first_down_prob"] = go["first_down_prob"].to_numpy()
    out["wp_succeed"] = go["wp_succeed"].to_numpy()
    out["wp_fail"] = go["wp_fail"].to_numpy()
    out["fg_make_prob"] = fg["fg_make_prob"].to_numpy()
    out["make_fg_wp"] = fg["make_fg_wp"].to_numpy()
    out["miss_fg_wp"] = fg["miss_fg_wp"].to_numpy()
    out["fg_wp"] = fg["fg_wp"].to_numpy()
    out["punt_wp"] = punt["punt_wp"].to_numpy()

    return out


def _mask_impossible_overtime(out: pd.DataFrame, pbp_df: pl.DataFrame | pd.DataFrame) -> None:
    """Remove unavailable win probabilities before ranking the options."""
    # An overtime state its possession order can't have (cfb_wp_overtime.ot_state_impossible: a late score
    # or a mis-filed period in ESPN's feed) has no board: every option would be valued on a state that did
    # not happen (401677087's mis-filed second overtime read FG 0.977 / go 0.765 on a "level after the
    # other team scored" snap). The branches are NaN and there is no recommendation, as for a row with no
    # option available. The conversion and make probabilities don't read the margin and stay.
    ot, margin, _, second, _, first_scored = _ot_rows(_to_pandas(pbp_df))
    impossible = ot & _ot_state_impossible(margin, second, first_scored)
    if impossible.any():
        for c in ("go_wp", "wp_succeed", "wp_fail", "make_fg_wp", "miss_fg_wp", "fg_wp", "punt_wp"):
            out.loc[impossible, c] = np.nan


def get_4th_down_probs(pbp_df: pl.DataFrame | pd.DataFrame) -> pd.DataFrame:
    """Full 4th-down decision surface (cfb4th ``add_4th_probs``) + recommendation.

    Runs :func:`get_go_wp`, :func:`get_fg_wp`, :func:`get_punt_wp` on the
    fourth-down rows and adds the combined option columns plus the ones below. A
    post-score kickoff (go touchdown, punt return touchdown, made field goal) is a
    touchback at the season's spot (``model_vars.TOUCHBACK_YARDLINE_BY_SEASON``: 80 to go
    through 2011, 75 from 2012); a null season takes the pre-2012 spot (80).

    * ``fourth_down_recommendation`` -- the max-WP choice among ``{go, punt,
      field_goal}`` (NaN options are excluded; when the FG model isn't bundled,
      ``field_goal`` is excluded from the comparison). An overtime state its
      possession order can't have (``cfb_wp_overtime.ot_state_impossible``) has
      no board: its WP columns are NaN and the recommendation is None.
    * ``go_wp_diff`` / ``punt_wp_diff`` / ``fg_wp_diff`` -- each option's WP minus
      the recommended option's WP (the recommended option's diff is 0, the others
      <= 0). NaN where the option WP is NaN.
    * ``go_boost`` -- cfb4th's headline number: ``100 * (go_wp - max(fg_wp,
      punt_wp))`` in percentage points.

    Args:
        pbp_df: Play-by-play frame (polars or pandas) of fourth-down situations
            carrying the ``start.*`` state columns in :data:`_PBP_COLS`.

    Returns:
        A pandas copy of ``pbp_df`` with the decision columns added. Empty input
        returns the input plus empty decision columns.

    Raises:
        KeyError: If ``pbp_df`` is missing a required state column from
            :data:`_PBP_COLS`. The frame is validated up front rather than
            substituting ``NaN``, which used to surface far downstream as
            ``AttributeError: 'float' object has no attribute 'to_numpy'``.
        ValueError: If ``season`` is absent or all-null. The era-aware models
            would otherwise score against an all-zero one-hot -- a rule era that
            never existed -- and return a plausible number.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_fourth_down import get_4th_down_probs

            import polars as pl

            # The `start.*` state contract -- a 4th & 10 from midfield, tied,
            # early in the 2nd quarter. Every column here is required; a missing
            # one raises KeyError naming it.
            fourth_down_rows = pl.DataFrame(
                [
                    {
                        "start.down": 4,
                        "start.distance": 10,
                        "start.yardsToEndzone": 50,
                        "start.pos_team_spread": 3.0,
                        "pos_score_diff_start": 0,
                        "start.TimeSecsRem": 900,
                        "start.adj_TimeSecsRem": 1800,
                        "start.pos_team_receives_2H_kickoff": 1,
                        "start.posTeamTimeouts": 3,
                        "start.defPosTeamTimeouts": 3,
                        "start.is_home": 1,
                        "period": 2,
                        "season": 2023,
                        "overUnder": 55.5,
                        "homeTeamSpread": -3.0,
                    }
                ]
            )

            out = get_4th_down_probs(fourth_down_rows)
            print(out[["go_wp", "punt_wp", "fg_wp", "fourth_down_recommendation"]].head())
    """
    base = (pbp_df.to_pandas() if hasattr(pbp_df, "to_pandas") else pd.DataFrame(pbp_df)).reset_index(drop=True)
    if len(base) == 0:
        out = base.copy()
        for c in _DECISION_COLUMNS:
            out[c] = pd.Series([], dtype=object if c == "fourth_down_recommendation" else float)
        return out

    out = _fourth_down_options(base, pbp_df)
    _mask_impossible_overtime(out, pbp_df)
    return _recommend_fourth_down(out)
