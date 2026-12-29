"""Native v3 expected-goals (xG) scoring -- reuse of the published fastRhockey boosters.

Faithful port of fastRhockey's NHL xG pipeline (``fastRhockey/R/helpers_nhl.R`` --
``helper_nhl_prepare_xg_data`` + ``helper_nhl_calculate_xg``, and the Python mirror at
``fastRhockey-nhl-raw/python/nhl_raw/xg.py``), adapted to the sdv-py
``load_nhl_pbp_full`` v3 loader column names. The two published boosters (5v5 / special
teams) and the penalty-shot constant are reused **verbatim** -- this module only
re-implements the feature-preparation recipe; it never retrains (see Decision D1 in the
NHL/PWHL player-impact design spec).

Danger-zone / distance / angle / rebound / rush are **descriptive output columns**, not
model features (Decision D2) -- adding them as features would force a booster retrain
and break the boosters' embedded ``feature_names``.

Attribution: this module continues fastRhockey's implementation (Apache-2.0) -- see
``THIRD_PARTY_NOTICES``.
"""

from __future__ import annotations

from sportsdataverse._xgb import xgb_threads as _xgb_threads

import hashlib
import json
import os
import re
import tempfile
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, TypeGuard as _TypeGuard, TypedDict as _TypedDict

import numpy as np
import polars as pl

from sportsdataverse.dl_utils import download
from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.nhl.nhl_player_impact_constants import booster_cache_dir, get_constants

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["add_shot_geometry", "ensure_xg_models", "load_xg_models", "nhl_xg", "prepare_xg_features"]

_PS_DEFAULT = 0.3202197
_XG_RELEASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_xg_models"
# The release's xg_model_meta.json is its manifest: ``xg_model_ps``, a ``version`` and the
# sha256 of each model file, written by fastRhockey-nhl-data's ``nhl_data_build.xg_publish``.
# A cached booster that no longer matches it is replaced, so a retrain ships by publishing
# (fastRhockey's ``.xg_manifest`` / ``.xg_file`` do the same in R).
_XG_MANIFEST = "xg_model_meta.json"
_XG_BOOSTERS = ("xg_model_5v5.json", "xg_model_st.json")

# secondary_type normalization spanning the 2010-2022 (Title Case) and 2023+ (lowercase
# abbreviated) NHL APIs -> the canonical values the xG models were trained on.
_SHOT_TYPE_NORM = {
    "wrist": "Wrist Shot",
    "wrist shot": "Wrist Shot",
    "snap": "Snap Shot",
    "snap shot": "Snap Shot",
    "slap": "Slap Shot",
    "slap shot": "Slap Shot",
    "backhand": "Backhand",
    "deflected": "Deflected",
    "tip-in": "Tip-In",
    "wrap-around": "Wrap-around",
    "bat": "Batted",
    "batted": "Batted",
    "poke": "Poke",
    "between-legs": "Between Legs",
    "between legs": "Between Legs",
    "cradle": "Cradle",
    "penalty shot": "Penalty Shot",
}
_SHOT_TYPE_COL = {
    "Wrist Shot": "wrist_shot",
    "Snap Shot": "snap_shot",
    "Slap Shot": "slap_shot",
    "Backhand": "backhand",
    "Wrap-around": "wrap_around",
    "Tip-In": "tip_in",
    "Deflected": "deflected",
    "Poke": "poke",
    "Batted": "batted",
    "Between Legs": "between_legs",
    "Cradle": "cradle",
}
_LAST_EVENT_COL = {
    "FACEOFF": "last_faceoff",
    "GIVEAWAY": "last_giveaway",
    "TAKEAWAY": "last_takeaway",
    "BLOCKED_SHOT": "last_blocked_shot",
    "HIT": "last_hit",
    "MISSED_SHOT": "last_missed_shot",
    "SHOT": "last_shot",
    "STOP": "last_stop",
    "PENALTY": "last_penalty",
    "GOAL": "last_goal",
}
_VALID_LAST = list(_LAST_EVENT_COL.keys())
_UNBLOCKED = ["SHOT", "MISSED_SHOT", "GOAL"]


def _sha256(path: Path) -> str | None:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


class _ReleaseManifest(_TypedDict):
    files: dict[str, object]
    xg_model_ps: object


def _pins_models(value: object, boosters: tuple[str, ...]) -> _TypeGuard[_ReleaseManifest]:
    if not isinstance(value, dict) or "xg_model_ps" not in value:
        return False
    pins = value.get("files")
    return isinstance(pins, dict) and all(re.fullmatch(r"[0-9a-f]{64}", str(pins.get(fn, ""))) for fn in boosters)


def _read_manifest(raw: bytes, name: str = _XG_MANIFEST, boosters: tuple[str, ...] = _XG_BOOSTERS) -> _ReleaseManifest:
    """Parse a release manifest; raise ``ValueError`` unless it pins every booster."""
    manifest: object = json.loads(raw)
    if not _pins_models(manifest, boosters):
        raise ValueError(
            f"the nhl_xg_models release manifest {name} is not in the expected format: "
            f"it must carry xg_model_ps and a sha256 for each of {', '.join(boosters)}"
        )
    return manifest


def _commit_set(d: Path, files: dict[str, bytes]) -> None:
    """Write ``files`` into ``d`` as one set, in order (put the manifest last).

    Every file is first written in full to its own temp file -- where a full disk or a write
    error surfaces -- and only then moved over the cached copies, so a failed write leaves
    the previous set intact, and a process loading at the same time never reads a partial file.
    """
    staged: list[tuple[str, str]] = []
    try:
        for fn, data in files.items():
            fd, tmp = tempfile.mkstemp(prefix=f"{fn}-", dir=d)
            staged.append((fn, tmp))
            with os.fdopen(fd, "wb") as f:
                f.write(data)
        for fn, tmp in staged:
            os.replace(tmp, d / fn)
    finally:
        for _, tmp in staged:
            if os.path.exists(tmp):
                os.unlink(tmp)


def ensure_xg_models(model_dir: str | Path | None = None) -> Path:
    """Return a dir holding the published boosters, checked against the release manifest.

    Mirrors the fastRhockey/nflverse download-on-demand + cache pattern -- the documented
    exception to "no first-use download" (the boosters are a large, already-published,
    already-validated artifact; see Decision D1 in the design spec). Each call fetches
    the release's ``xg_model_meta.json`` manifest and re-downloads any cached booster
    whose sha256 differs from it, so a retrained release replaces an old cache once the new
    manifest is fetched. A refresh is staged: every replacement booster is downloaded and
    verified before any file is written, and the manifest is written last, so a refresh
    that fails part-way leaves the previous manifest and boosters intact. Offline, the
    cached manifest is used. An explicit ``model_dir`` that already holds both
    boosters (e.g. the committed offline test fixtures) is used as-is and never touches
    the network.

    Args:
        model_dir: directory of local models; ``None`` resolves the cache via
            ``booster_cache_dir()`` (env ``NHL_XG_MODEL_DIR`` override, else
            ``~/.cache/nhl_xg_models``). An explicit dir missing a booster is filled
            from the release like the cache.

    Returns:
        The resolved directory containing ``xg_model_5v5.json``, ``xg_model_st.json``
        and (except for local models that ship without one) ``xg_model_meta.json``.

    Raises:
        AssetFetchError: the manifest could not be fetched and no copy is cached, or a
            downloaded booster does not match the manifest (the release may be
            mid-update; try again shortly).
        ValueError: neither the fetched nor the cached manifest pins both boosters.
        requests.RequestException: a booster that is missing or stale in the cache
            could not be downloaded (after the retries of ``download``).
        NoDataError: a missing or stale booster is not on the release (404).

    Warns:
        UserWarning: the release's manifest could not be read, so the cached one was used.

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_xg import ensure_xg_models
            d = ensure_xg_models()  # downloads on first use, re-checked every load
    """
    return _ensure_release_models(model_dir, _XG_MANIFEST, _XG_BOOSTERS)


def _has_models(local: Path, manifest_name: str, boosters: tuple[str, ...]) -> bool:
    """Whether ``local`` holds every booster; one that does but lacks its v2 manifest raises."""
    if not all((local / fn).is_file() and (local / fn).stat().st_size > 0 for fn in boosters):
        return False
    if manifest_name != _XG_MANIFEST and not (local / manifest_name).is_file():
        raise FileNotFoundError(f"{local} holds the boosters but not {manifest_name}, which goes with them")
    return True


def _ensure_release_models(model_dir: str | Path | None, manifest_name: str, boosters: tuple[str, ...]) -> Path:
    """``ensure_xg_models`` for one manifest and the boosters it pins."""
    import requests

    if model_dir is not None and _has_models(Path(model_dir), manifest_name, boosters):
        return Path(model_dir)
    d = booster_cache_dir(model_dir)
    d.mkdir(parents=True, exist_ok=True)

    def get(fn: str) -> bytes:
        # cache_ttl=0: a cached manifest would hide a new release; boosters are cached here
        r = download(
            f"{_XG_RELEASE}/{fn}",
            timeout=60,
            headers={"User-Agent": os.environ.get("SDV_PY_USER_AGENT", "sportsdataverse-py")},
            cache_ttl=0,
        )
        r.raise_for_status()  # download returns, rather than raises, a spent retryable status
        content: bytes = r.content
        return content

    cached = d / manifest_name
    raw: bytes | None
    try:
        raw = get(manifest_name)
        manifest = _read_manifest(raw, manifest_name, boosters)
    except (requests.RequestException, NoDataError, ValueError) as exc:
        if not cached.is_file():
            if isinstance(exc, NoDataError) and manifest_name != _XG_MANIFEST:  # v2 may not be out yet
                raise NoDataError(f"the nhl_xg_models release has no {manifest_name}") from exc
            raise AssetFetchError(f"could not fetch the nhl_xg_models release manifest: {exc}") from exc
        raw = None
        manifest = _read_manifest(cached.read_bytes(), manifest_name, boosters)  # offline: the last manifest seen
        warnings.warn(
            f"the nhl_xg_models release's {manifest_name} could not be read ({exc}); using the cached copy, "
            "which may be out of date",
            UserWarning,
            stacklevel=2,
        )
    staged: dict[str, bytes] = {}
    for fn in boosters:
        pin = manifest["files"][fn]
        if _sha256(d / fn) == pin:
            continue
        data = get(fn)
        if hashlib.sha256(data).hexdigest() != pin:
            raise AssetFetchError(
                f"the downloaded {fn} does not match the nhl_xg_models release manifest; "
                "the release may be mid-update, try again shortly"
            )
        staged[fn] = data
    # Commit only a complete, verified set, the manifest last (see _commit_set).
    _commit_set(d, staged | ({manifest_name: raw} if raw is not None else {}))
    return d


def load_xg_models(model_dir: str | Path | None = None) -> dict:
    """Load the two published boosters (+ embedded feature names) and the penalty-shot constant.

    Args:
        model_dir: ``None`` uses the canonical ``nhl_xg_models`` release, cached under
            ``booster_cache_dir()`` and checked against the release manifest on every
            load (see ``ensure_xg_models``); pass a dir to use local models (the offline
            test suite always passes the committed fixture dir).

    Returns:
        dict with keys ``m5v5``/``mst`` (``xgboost.Booster``), ``feats_5v5``/``feats_st``
        (embedded feature-name lists), and ``ps`` (penalty-shot constant probability).

    Example:
        Quick start::

            from sportsdataverse.nhl.nhl_xg import load_xg_models
            models = load_xg_models("tests/fixtures/nhl_player_impact/xg_models")
    """
    import xgboost as xgb

    d = ensure_xg_models(model_dir)
    b5, bst = xgb.Booster({"nthread": _xgb_threads()}), xgb.Booster({"nthread": _xgb_threads()})
    b5.load_model(str(d / "xg_model_5v5.json"))
    bst.load_model(str(d / "xg_model_st.json"))
    meta = d / "xg_model_meta.json"
    ps = json.loads(meta.read_text()).get("xg_model_ps", _PS_DEFAULT) if meta.exists() else _PS_DEFAULT
    return {"m5v5": b5, "mst": bst, "feats_5v5": b5.feature_names, "feats_st": bst.feature_names, "ps": ps}


def _norm_secondary_type() -> pl.Expr:
    e = pl.col("secondary_type")
    expr = pl.when(e.is_null()).then(None)
    for raw, canon in _SHOT_TYPE_NORM.items():
        expr = expr.when(e.str.to_lowercase() == raw).then(pl.lit(canon))
    return expr.otherwise(e)


def _event_zone() -> pl.Expr:
    x, xf, eta = pl.col("x"), pl.col("x_fixed"), pl.col("event_team_abbr")
    home, away = pl.col("home_abbr"), pl.col("away_abbr")
    return (
        pl.when((x >= -25) & (x <= 25))
        .then(pl.lit("NZ"))
        .when(((xf < -25) & (eta == home)) | ((xf > 25) & (eta == away)))
        .then(pl.lit("DZ"))
        .when(((xf > 25) & (eta == home)) | ((xf < -25) & (eta == away)))
        .then(pl.lit("OZ"))
        .otherwise(None)
    )


def prepare_xg_features(pbp: pl.DataFrame) -> pl.DataFrame:
    """Port of ``helper_nhl_prepare_xg_data`` -- one row per unblocked shot, model features.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame (``x``, ``x_fixed``, ``strength_state``,
            ``home_skaters``/``away_skaters``, ``game_seconds``, ``event_id``,
            ``secondary_type``, ``event_team_abbr``, ``home_abbr``/``away_abbr``,
            ``season``, ``empty_net`` -- see ``load_nhl_pbp_full``'s returns table).

    Returns:
        polars.DataFrame: one row per unblocked shot (``SHOT``/``MISSED_SHOT``/``GOAL``)
        carrying every era one-hot, shot-type one-hot, last-event one-hot, and the
        derived ``rebound``/``rush``/``cross_ice_event``/``total_skaters_on``/
        ``event_team_advantage``/``empty_net`` columns the boosters expect. Empty/
        malformed input returns a zero-row frame (never raises).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_xg import prepare_xg_features
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            feat = prepare_xg_features(pbp)
            print(feat.shape)
    """
    df = pbp
    for col, default in (("strength_state", "5v5"), ("home_skaters", 5), ("away_skaters", 5)):
        if col not in df.columns:
            df = df.with_columns(pl.lit(default).alias(col))

    if df.height == 0:
        return df

    # The producer scored 342 shots missing strength with its default 5v5 booster.
    df = df.with_columns(
        secondary_type=_norm_secondary_type(), strength_state=pl.col("strength_state").fill_null("5v5")
    )
    df = df.filter(
        (pl.col("period_type") != "SHOOTOUT")
        & ((pl.col("secondary_type") != "Penalty Shot") | pl.col("secondary_type").is_null())
        & (pl.col("event_type") != "CHANGE")
    )
    if df.height == 0:
        return df

    grp = ["game_id", "period"]
    df = (
        df.with_columns(event_zone=_event_zone())
        .with_columns(
            last_event_type=pl.col("event_type").shift(1).over(grp),
            last_event_team=pl.col("event_team_abbr").shift(1).over(grp),
            time_since_last=(pl.col("game_seconds") - pl.col("game_seconds").shift(1).over(grp)),
            last_x=pl.col("x").shift(1).over(grp),
            last_y=pl.col("y").shift(1).over(grp),
            last_event_zone=pl.col("event_zone").shift(1).over(grp),
        )
        .with_columns(
            distance_from_last=(
                ((pl.col("y") - pl.col("last_y")) ** 2 + (pl.col("x") - pl.col("last_x")) ** 2).sqrt().round(1)
            ),
        )
    )

    df = df.filter(pl.col("event_type").is_in(_UNBLOCKED) & pl.col("last_event_type").is_in(_VALID_LAST))
    if df.height == 0:
        return df

    season = pl.col("season").cast(pl.Utf8)
    eta, home = pl.col("event_team_abbr"), pl.col("home_abbr")
    ets = pl.when(eta == home).then(pl.col("home_skaters")).otherwise(pl.col("away_skaters"))
    ots = pl.when(eta == home).then(pl.col("away_skaters")).otherwise(pl.col("home_skaters"))
    last_zone, last_type, tsl = pl.col("last_event_zone"), pl.col("last_event_type"), pl.col("time_since_last")
    df = df.with_columns(
        era_2011_2013=season.is_in(["20102011", "20112012", "20122013"]).cast(pl.Int64),
        era_2014_2018=season.is_in(["20132014", "20142015", "20152016", "20162017", "20172018"]).cast(pl.Int64),
        era_2019_2021=season.is_in(["20182019", "20192020", "20202021"]).cast(pl.Int64),
        era_2022_2024=season.is_in(["20212022", "20222023", "20232024"]).cast(pl.Int64),
        era_2025_on=(season.cast(pl.Float64) > 20232024).cast(pl.Int64),
        total_skaters_on=(ets + ots),
        event_team_advantage=(ets - ots),
        rebound=(last_type.is_in(["SHOT", "MISSED_SHOT", "GOAL"]) & (tsl <= 2)).cast(pl.Int64),
        rush=(last_zone.is_in(["NZ", "DZ"]) & (tsl <= 4)).cast(pl.Int64),
        cross_ice_event=(
            (last_zone == "OZ")
            & (((pl.col("last_y") > 3) & (pl.col("y") < -3)) | ((pl.col("last_y") < -3) & (pl.col("y") > 3)))
            & (tsl <= 2)
        ).cast(pl.Int64),
        empty_net=(pl.col("empty_net").cast(pl.Boolean).fill_null(False)).cast(pl.Int64),
    )

    onehots = {}
    for canon, col in _SHOT_TYPE_COL.items():
        onehots[col] = (pl.col("secondary_type") == canon).cast(pl.Int64)
    for raw, col in _LAST_EVENT_COL.items():
        onehots[col] = (pl.col("last_event_type") == raw).cast(pl.Int64)
    return df.with_columns(**onehots)


def add_shot_geometry(df: pl.DataFrame, *, league: str = "nhl") -> pl.DataFrame:
    """Attach ``distance_to_net`` / ``shot_angle`` / ``shot_danger`` (descriptive output only).

    Distance/angle are computed off ``x_fixed``/``y`` against the rink goal-line
    x-coordinate in ``LEAGUE_CONSTANTS[league].rink_x_goal_line``; ``shot_danger`` buckets
    into ``high``/``medium``/``low`` using the ``danger_high``/``danger_medium``
    distance+angle bands from the same config. These are output columns only -- never
    fed back into the boosters (Decision D2; a new feature would force a retrain).

    Args:
        df: any frame carrying ``x_fixed`` and ``y`` columns.
        league: ``"nhl"`` or ``"pwhl"`` -- selects the danger-zone bands.

    Returns:
        ``df`` with ``distance_to_net:Float64``, ``shot_angle:Float64``,
        ``shot_danger:Utf8`` appended.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_xg import add_shot_geometry
            out = add_shot_geometry(pl.DataFrame({"x_fixed": [80], "y": [0]}))
    """
    cfg = get_constants(league)
    goal_x = cfg.rink_x_goal_line
    dx = (goal_x - pl.col("x_fixed").abs()).abs()
    dy = pl.col("y").abs().cast(pl.Float64)
    distance = (dx**2 + dy**2).sqrt()
    angle = pl.arctan2(dy, dx) * (180.0 / np.pi)

    hi, med = cfg.danger_high, cfg.danger_medium
    danger = (
        pl.when((distance <= hi["max_distance"]) & (angle <= hi["max_angle"]))
        .then(pl.lit("high"))
        .when((distance <= med["max_distance"]) & (angle <= med["max_angle"]))
        .then(pl.lit("medium"))
        .otherwise(pl.lit("low"))
    )
    return df.with_columns(
        distance_to_net=distance.alias("distance_to_net"),
        shot_angle=angle.alias("shot_angle"),
        shot_danger=danger.alias("shot_danger"),
    )


def _feature_matrix(sub: pl.DataFrame, feats: list[str]) -> np.ndarray[tuple[int, int], np.dtype[np.float32]]:
    """Preserve the producer's row-level null encoding, but require the trained schema."""
    missing = sorted(set(feats) - set(sub.columns))
    if missing:
        raise ValueError(f"Missing required xG booster features: {', '.join(missing)}")
    arr: np.ndarray[tuple[int, int], np.dtype[np.float32]] = np.empty((sub.height, len(feats)), dtype=np.float32)
    for j, f in enumerate(feats):
        arr[:, j] = sub[f].cast(pl.Float64).fill_null(0).to_numpy()
    return arr


def _join_predictions(pbp: pl.DataFrame, xg_results: pl.DataFrame, penalty_shot: float) -> pl.DataFrame:
    # event_id is scoped PER-GAME (not globally unique) -- the join key must be the
    # composite (game_id, event_id), or rows from different games sharing an event_id
    # fan out into duplicate joined rows.
    for key in ("game_id", "event_id"):
        assert pbp.schema[key] == xg_results.schema[key], (
            f"{key} dtype mismatch: pbp={pbp.schema[key]} vs xg_results={xg_results.schema[key]}"
        )
    out = pbp.join(xg_results, on=["game_id", "event_id"], how="left")
    if "secondary_type" in out.columns:
        out = out.with_columns(
            xg=pl.when(pl.col("secondary_type") == "Penalty Shot").then(penalty_shot).otherwise(pl.col("xg")),
        )
    if "event_idx" in out.columns:
        out = out.sort("event_idx")
    return out


def _predict_shots(prep: pl.DataFrame, models: dict) -> pl.DataFrame:
    import xgboost as xgb

    parts = []
    for sub, feats, booster in (
        (prep.filter(pl.col("strength_state") == "5v5"), models["feats_5v5"], models["m5v5"]),
        (prep.filter(pl.col("strength_state") != "5v5"), models["feats_st"], models["mst"]),
    ):
        if sub.height == 0:
            continue
        dm = xgb.DMatrix(_feature_matrix(sub, feats), feature_names=list(feats))
        preds = booster.predict(dm)
        parts.append(sub.select("game_id", "event_id").with_columns(xg=pl.Series(preds, dtype=pl.Float64)))

    return (
        pl.concat(parts)
        if parts
        else pl.DataFrame(schema={"game_id": pl.Int64, "event_id": pl.Int64, "xg": pl.Float64})
    )


def nhl_xg(
    pbp: pl.DataFrame,
    *,
    model_dir: str | Path | None = None,
    league: str = "nhl",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Score every unblocked shot in ``pbp`` with the published ``nhl_xg_models`` boosters.

    Ports fastRhockey's ``helper_nhl_calculate_xg`` -- routes 5v5 shots (including missing strength) to the 5v5
    booster and every other strength state to the special-teams booster, overrides
    shots whose ``secondary_type`` is ``"Penalty Shot"`` with the constant
    ``xg_model_ps``, then left-joins ``xg`` back onto ``pbp`` by ``(game_id, event_id)``.
    Attaches the danger/distance/angle expansion (``add_shot_geometry``) after scoring.

    **NHL penalty shots.** The NHL feed names a penalty shot by its skaters alone
    (``strength_state`` ``"1v0"``) and gives ``secondary_type`` the kind of
    shot, so the constant never applies to one: the special-teams booster scores it, as
    in the published ``xg`` and fastRhockey. ``nhl_shot_quality`` treats it as a penalty shot.

    **Historical calibration.** The 2026-11-13 release replaced the April
    boosters after the producer corrected rink orientation and restricted the
    5v5 fit to 5v5 shots. Replaying this scorer on the 17 completed seasons
    from 2009-10 through 2025-26 reproduced the published shot probabilities.
    Observed goals divided by summed xG on scored unblocked shots were 1.002
    at 5v5 (1,431,744 shots) and 0.997 at other strengths (405,228 shots),
    excluding shootouts and penalty shots. These are descriptive checks on
    the historical corpus. See the
    `producer holdout <https://github.com/sportsdataverse/fastRhockey-nhl-data/pull/27>`_
    for independent evaluation.

    Explicit local directories and offline caches can still contain the old
    boosters, which inflated historical totals through 2023-24 by roughly
    25-30% (`issue 444 <https://github.com/sportsdataverse/sportsdataverse-py/issues/444>`_).
    Use the default online cache to refresh from the release manifest. Recompute
    saved aggregates from the corrected play-by-play if they used the old fit.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame.
        model_dir: booster directory; ``None`` downloads-and-caches on first use (see
            ``ensure_xg_models``). Offline callers should pass the committed fixture dir.
        league: ``"nhl"`` or ``"pwhl"`` -- selects the danger-zone geometry bands (the
            PWHL borrows the NHL boosters themselves; see ``xg_booster_league``).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        ``pbp`` with ``xg:Float64``, ``distance_to_net:Float64``, ``shot_angle:Float64``,
        ``shot_danger:Utf8`` appended (null/absent for non-shot rows). An ``xg`` already there is
        replaced, and the other columns of ``nhl_shot_quality`` are dropped with it. Empty input
        returns the input frame with a null ``xg`` column.

    Raises:
        ValueError: A shot frame lacks a required booster feature such as
            ``shot_distance`` or ``shot_angle``. Supply the producer geometry before
            scoring. For HockeyTech play-by-play use ``pwhl_shot_xg``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl.nhl_xg import nhl_xg
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            scored = nhl_xg(pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
            print(scored.filter(pl.col("xg").is_not_null()).height)

        Pandas round-trip::

            scored_pd = nhl_xg(pbp, return_as_pandas=True)

    See Also:
        * `fastRhockey`_ -- R companion package; this module ports its xG pipeline.

    .. _fastRhockey: https://fastRhockey.sportsdataverse.org
    """
    from sportsdataverse.nhl.nhl_shot_quality import _SCORES  # that module imports this one

    # The published play-by-play carries its own `xg`, and `nhl_shot_quality` leaves `x_on_goal` and the outcome
    # chances beside its own. None of them describes the `xg` computed here, and `x_on_goal` would name the wrong model.
    pbp = pbp.drop([c for c in _SCORES if c in pbp.columns])

    if pbp.height == 0:
        out = pbp.with_columns(xg=pl.lit(None, dtype=pl.Float64))
        out = add_shot_geometry(out, league=league) if {"x_fixed", "y"}.issubset(out.columns) else out
        return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out

    models = load_xg_models(model_dir)
    prep = prepare_xg_features(pbp)
    if prep.height == 0:
        out = pbp.with_columns(xg=pl.lit(None, dtype=pl.Float64))
        out = add_shot_geometry(out, league=league)
        return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out

    out = _join_predictions(pbp, _predict_shots(prep, models), models["ps"])
    out = add_shot_geometry(out, league=league)
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out


def _named_goalies(pbp: pl.DataFrame) -> pl.DataFrame:
    """``home_goalie_id`` / ``away_goalie_id`` with the goalie the league names on a shot, where it names one.

    The two columns come from the shift chart, which misses a goalie on up to one shot in a hundred and now and then
    lists the wrong one. ``event_goalie_id`` is the league's own answer for a shot on that net. The shootout is left
    alone: it has no goalies on the ice.
    """
    if not {"event_goalie_id", "event_team_abbr", "home_abbr", "home_goalie_id", "away_goalie_id"} <= set(pbp.columns):
        return pbp
    faced = pl.col("event_type").is_in(["SHOT", "MISSED_SHOT", "GOAL"])
    if "period_type" in pbp.columns:
        faced &= (pl.col("period_type") != "SHOOTOUT").fill_null(True)
    by_home = pl.col("event_team_abbr") == pl.col("home_abbr")
    named = pl.col("event_goalie_id").cast(pl.Int64)
    out = [
        pl.coalesce(pl.when(faced & shot).then(named), pl.col(c).cast(pl.Int64)).alias(c)
        for c, shot in (("home_goalie_id", by_home.not_()), ("away_goalie_id", by_home))
    ]
    if {"event_goalie_name", "home_goalie", "away_goalie"} <= set(pbp.columns):
        out += [
            pl.coalesce(
                pl.when(faced & shot & (named != pl.col(f"{c}_id")).fill_null(True)).then("event_goalie_name"),
                c,
                pl.when(faced & shot).then("event_goalie_name"),
            ).alias(c)
            for c, shot in (("home_goalie", by_home.not_()), ("away_goalie", by_home))
        ]
    return pbp.with_columns(out)
