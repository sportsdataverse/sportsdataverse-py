"""All-situations expected goals, and what a shot is expected to lead to when it does not score.

The second generation of the package's NHL shot model, next to the two boosters :func:`nhl_xg` reads:

* one model for every strength, told the skater counts and whether the net is empty;
* the shooter's position and shooting side, and how far onto the off wing the shot came from;
* the previous play's location and the puck's speed and turn since it, measured in the attacking frame;
* one model for 2010-11 to 2022-23 and one from 2023-24, when the league's feed changed how it times
  whistles, goals and rebounds;
* the same inputs scored for the five ways a shot can end without a goal, and for reaching the net.

:func:`nhl_shot_features` is the only definition of the inputs: the trainer in ``fastRhockey-nhl-data`` and
the scorer below both call it. Nothing about who is on the ice is used. Shift charts are edited after a
goal, so a player count read at the shot tells the model whether it went in.
"""

from __future__ import annotations

import hashlib
import math
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse._xgb import xgb_threads as _xgb_threads
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.nhl.nhl_xg import _ensure_release_models, _read_manifest

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["SHOT_FEATURES", "SHOT_OUTCOMES", "load_shot_quality_models", "nhl_shot_features", "nhl_shot_quality"]

_UNBLOCKED = ["SHOT", "MISSED_SHOT", "GOAL"]
_PLAYS = ["FACEOFF", "GIVEAWAY", "TAKEAWAY", "BLOCKED_SHOT", "HIT", *_UNBLOCKED, "STOP", "PENALTY"]
_SHOT_TYPES = (
    "wrist", "snap", "slap", "backhand", "wrap", "tip", "deflect", "poke", "bat", "between", "cradle",
)  # fmt: skip
_GOAL_LINE_X, _BLUE_LINE_X = 89.0, 25.0
#: First season (end year) of the recent model.
RECENT_FROM = 2024

#: The shot inputs, in training order. Both eras' models take ``season_end`` after them: goals per shot moved by up
#: to 5% from one season to the next with nothing else in the feed to explain it. A tree reads a season later than any
#: it trained on as the last one.
SHOT_FEATURES: tuple[str, ...] = (
    "distance", "angle", "x_attack", "y_abs", "is_empty_net", "skaters_for", "skaters_against",
    *(f"type_{t}" for t in _SHOT_TYPES),
    "seconds_since_last", "distance_from_last", "last_x_attack", "last_y_side", "last_same_team",
    "puck_speed", "angle_change", "own_rebound", "off_rush",
    *(f"last_{p.lower()}" for p in _PLAYS),
    "shooter_is_defence", "shooter_shoots_right", "y_off_wing",
)  # fmt: skip
#: The five ways an unblocked shot ends without a goal, in the outcome model's class order.
SHOT_OUTCOMES: tuple[str, ...] = ("rebound", "frozen", "stopped", "in_zone", "out_of_zone")

_MANIFEST = "xg_v2_meta.json"
_PARTS = ("goal", "outcome", "on_goal")
_BOOSTERS = tuple(f"xg_v2_{part}_{era}.json" for part in _PARTS for era in ("early", "recent"))
_REQUIRED = (
    "game_id", "event_id", "season", "period", "period_type", "game_seconds", "event_type", "secondary_type",
    "event_team_abbr", "home_abbr", "x_fixed", "y_fixed", "home_skaters", "away_skaters", "empty_net",
    "event_player_1_id",
)  # fmt: skip
_SCORES = ("xg", *(f"x_{o}" for o in SHOT_OUTCOMES), "x_on_goal")


def _require(frame: pl.DataFrame, columns: tuple[str, ...], what: str) -> None:
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise ValueError(f"{what} needs the columns {', '.join(missing)}")


def _penalty_shot() -> pl.Expr:
    """A penalty shot in play. The NHL feed marks one by its skaters alone, 1v0; other feeds name the shot type."""
    alone = pl.col("home_skaters").cast(pl.Int64) + pl.col("away_skaters").cast(pl.Int64) == 1
    named = pl.col("secondary_type").str.to_lowercase() == "penalty shot"
    return pl.col("event_type").is_in(_UNBLOCKED) & (alone.fill_null(False) | named.fill_null(False))


def nhl_shot_features(
    pbp: pl.DataFrame, players: pl.DataFrame | None = None, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Build the shot model's inputs: one row per unblocked shot, everything known before the puck left the stick.

    Shootout attempts and penalty shots are left out. Line changes, delayed-penalty rows and other rows that are
    not plays are skipped when looking for the previous play, and a previous play never crosses a period.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame, or HockeyTech plays through ``adapt_pwhl_pbp``.
        players: one row or more per player with ``player_id``, ``position_code`` and ``shoots_catches``, such as
            ``load_nhl_rosters``. Without it, or for a player it does not list, the three shooter inputs are null and the
            models use the branch they learned for an unknown shooter.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: ``game_id``, ``event_id``, ``season_end`` and the ``SHOT_FEATURES`` columns. An input the
        feed does not give is null; the yes/no inputs are 0 when unknown.

        |col_name             |type    |description                                                                          |
        |:--------------------|:-------|:------------------------------------------------------------------------------------|
        |game_id              |integer |Game id.                                                                             |
        |event_id             |integer |Event id, unique within a game.                                                      |
        |season_end           |integer |Season as its end year.                                                              |
        |distance             |double  |Feet from the shot to the middle of the net.                                         |
        |angle                |double  |Degrees off the line straight out from the net.                                      |
        |x_attack             |double  |Shot x with the attacked net at x = 89.                                              |
        |y_abs                |double  |Feet from the middle of the ice.                                                     |
        |last_x_attack        |double  |Previous play's x in the same frame.                                                 |
        |last_y_side          |double  |Previous play's y, positive on the side the shot came from.                          |
        |seconds_since_last   |double  |Seconds since the previous play.                                                     |
        |puck_speed           |double  |Feet a second between the previous play and the shot.                                |
        |angle_change         |double  |Degrees between the previous play and the shot, seen from the net.                   |
        |y_off_wing           |double  |Shot y, positive when it came from the shooter's off wing (right side for a left shot).|

    Raises:
        ValueError: ``pbp`` or ``players`` lacks a column named above.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import nhl_shot_features
            pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
            print(nhl_shot_features(pbp).shape)

        With the shooters' positions and shooting sides::

            from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters
            features = nhl_shot_features(load_nhl_pbp_full([2026]), load_nhl_rosters([2026]))
    """
    _require(pbp, _REQUIRED, "nhl_shot_features")
    out = _features(pbp, players)
    return _as_pandas(out) if return_as_pandas else out


def _shooters(players: pl.DataFrame | None) -> pl.DataFrame:
    """One row per player: whether they play defence and shoot right, null where ``players`` doesn't say."""
    if players is None:
        return pl.DataFrame(schema={"_pid": pl.Int64, "shooter_is_defence": pl.Float64, "_right": pl.Float64})
    _require(players, ("player_id", "position_code", "shoots_catches"), "nhl_shot_features(players=)")

    # An all-missing roster field can be inferred as Null. A blank on a
    # later row should not erase an earlier, observed value for that player.
    def label(name: str) -> pl.Expr:
        return pl.col(name).cast(pl.String).str.strip_chars().str.to_uppercase().replace("", None)

    position, side = label("position_code"), label("shoots_catches")
    return (
        players.group_by(_pid=pl.col("player_id").cast(pl.Int64))
        .agg(position.drop_nulls().last(), side.drop_nulls().last())
        .select(
            "_pid",
            shooter_is_defence=position.is_in(["D", "LD", "RD"]).cast(pl.Float64),
            _right=pl.when(side.is_in(["L", "R"])).then((side == "R").cast(pl.Float64)),
        )
    )


def _features(pbp: pl.DataFrame, players: pl.DataFrame | None) -> pl.DataFrame:
    """:func:`nhl_shot_features` once its columns are checked."""
    grp = ["game_id", "period"]
    own = pl.when(pl.col("event_team_abbr") == pl.col("home_abbr")).then(1.0).otherwise(-1.0)
    plays = pbp.filter(
        (pl.col("period_type") != "SHOOTOUT").fill_null(True) & pl.col("event_type").is_in(_PLAYS) & ~_penalty_shot()
    ).with_columns(
        _x=pl.col("x_fixed").cast(pl.Float64) * own,
        _y=pl.col("y_fixed").cast(pl.Float64) * own,
        _own=own,
        _t=pl.col("game_seconds").cast(pl.Float64),
        _last=pl.col("event_type").shift(1).over(grp),
        _last_team=pl.col("event_team_abbr").shift(1).over(grp),
        _lx=pl.col("x_fixed").cast(pl.Float64).shift(1).over(grp),
        _ly=pl.col("y_fixed").cast(pl.Float64).shift(1).over(grp),
        _lt=pl.col("game_seconds").cast(pl.Float64).shift(1).over(grp),
    )
    x, y, lx, ly = pl.col("_x"), pl.col("_y"), pl.col("_lx") * pl.col("_own"), pl.col("_ly") * pl.col("_own")
    dt, last = pl.col("_t") - pl.col("_lt"), pl.col("_last")
    home = pl.col("_own") == 1.0
    kind = pl.col("secondary_type").str.to_lowercase()
    moved = ((x - lx) ** 2 + (y - ly) ** 2).sqrt()

    def degrees(across: pl.Expr, along: pl.Expr) -> pl.Expr:
        return pl.arctan2(across, _GOAL_LINE_X - along) * 180.0 / math.pi

    turn = (degrees(y, x) - degrees(ly, lx)).abs()

    def flag(e: pl.Expr) -> pl.Expr:
        return e.fill_null(False).cast(pl.Float64)

    shooters = _shooters(players)
    return (
        plays.filter(pl.col("event_type").is_in(_UNBLOCKED))
        .with_columns(_pid=pl.col("event_player_1_id").cast(pl.Int64, strict=False))
        .join(shooters, on="_pid", how="left", maintain_order="left")
        .select(
            "game_id",
            "event_id",
            season_end=pl.col("season").cast(pl.Utf8).str.slice(-4).cast(pl.Int64),
            distance=((x - _GOAL_LINE_X) ** 2 + y**2).sqrt(),
            angle=degrees(y, x).abs(),
            x_attack=x,
            y_abs=y.abs(),
            is_empty_net=flag(pl.col("empty_net").cast(pl.Boolean)),
            skaters_for=pl.when(home).then(pl.col("home_skaters")).otherwise(pl.col("away_skaters")).cast(pl.Float64),
            skaters_against=pl.when(home)
            .then(pl.col("away_skaters"))
            .otherwise(pl.col("home_skaters"))
            .cast(pl.Float64),
            **{f"type_{t}": flag(kind.str.starts_with(t)) for t in _SHOT_TYPES},
            seconds_since_last=dt,
            distance_from_last=moved,
            last_x_attack=lx,
            last_y_side=pl.when(y >= 0).then(ly).otherwise(-ly),
            last_same_team=(pl.col("_last_team") == pl.col("event_team_abbr")).cast(pl.Float64),
            puck_speed=moved / pl.max_horizontal(dt, pl.lit(0.5)),
            angle_change=pl.when(turn > 180).then(360.0 - turn).otherwise(turn),
            own_rebound=flag((pl.col("_last_team") == pl.col("event_team_abbr")) & last.is_in(_UNBLOCKED) & (dt <= 3)),
            off_rush=flag((lx < _BLUE_LINE_X) & (dt <= 4) & (x > _BLUE_LINE_X)),
            **{f"last_{p.lower()}": flag(last == p) for p in _PLAYS},
            shooter_is_defence=pl.col("shooter_is_defence"),
            shooter_shoots_right=pl.col("_right"),
            y_off_wing=pl.when(pl.col("_right") == 1).then(y).when(pl.col("_right") == 0).then(-y),
        )
    )


def shot_feature_matrix(features: pl.DataFrame) -> tuple[np.ndarray, list[str]]:
    """The ``float32`` matrix and column names the models read; an unknown input stays NaN."""
    names = [*SHOT_FEATURES, "season_end"]
    return features.select(pl.col(names).cast(pl.Float32)).to_numpy(), names


def load_shot_quality_models(model_dir: str | Path | None = None) -> dict:
    """Load the shot-quality boosters and the penalty-shot constant.

    Args:
        model_dir: a directory holding the model files; ``None`` reads the ``nhl_xg_models`` release through the same
            checked cache as ``ensure_xg_models``, against this model's own manifest, ``xg_v2_meta.json``.

    Returns:
        dict: ``("goal" | "outcome" | "on_goal", "early" | "recent")`` to its ``xgboost.Booster``, and ``"ps"`` to the
        chance a penalty shot scores.

    Raises:
        NoDataError: the release does not carry these models.
        AssetFetchError: the models could not be fetched and none are cached, or a file is not the one the manifest
            names (another process may be refreshing the cache).

    Example:
        Quick start::

            from sportsdataverse.nhl import load_shot_quality_models
            models = load_shot_quality_models("tests/fixtures/nhl_player_impact/xg_v2_models")
    """
    import xgboost as xgb

    d = _ensure_release_models(model_dir, _MANIFEST, _BOOSTERS)
    manifest = _read_manifest((d / _MANIFEST).read_bytes(), _MANIFEST, _BOOSTERS)
    out: dict = {"ps": manifest["xg_model_ps"]}
    for part in _PARTS:
        for era in ("early", "recent"):
            booster = xgb.Booster({"nthread": _xgb_threads()})
            name = f"xg_v2_{part}_{era}.json"
            raw = (d / name).read_bytes()
            if hashlib.sha256(raw).hexdigest() != manifest["files"][name]:
                raise AssetFetchError(f"{d / name} is not the file {_MANIFEST} names; load the models again")
            booster.load_model(bytearray(raw))
            out[(part, era)] = booster
    return out


def nhl_shot_quality(
    pbp: pl.DataFrame,
    players: pl.DataFrame | None = None,
    *,
    model_dir: str | Path | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Score every unblocked shot with a location: the chance it scores, and the chance of each thing if it does not.

    ``xg`` plus the five outcome chances add to 1 on every scored shot. A shot the feed gives no location stays null in
    every column: 52 of the 75 such shots in 2009-10 were goals, so a missing location tells the models the result, not
    the chance. None has been missing since 2020. Hand the frame to
    ``nhl_shot_value(..., xg_scored=True)`` for flurry, score and venue, and created expected goals.

    Args:
        pbp: a ``load_nhl_pbp_full``-shaped frame.
        players: shooters' positions and shooting sides (see ``nhl_shot_features``), such as ``load_nhl_rosters``.
        model_dir: local models; ``None`` reads the release (see ``load_shot_quality_models``).
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: ``pbp`` in its own row order with these columns added, replacing any ``xg`` it carried. They
        are null on rows that are not unblocked shots and on shots without a location. A penalty shot gets the
        constant chance that one scores, no ``x_on_goal``, and the rest in ``x_stopped``, because play stops after it.
        Shootout attempts stay null.

        |col_name      |type   |description                                                                        |
        |:-------------|:------|:----------------------------------------------------------------------------------|
        |xg            |double |Chance the shot scores.                                                            |
        |x_rebound     |double |Chance of a rebound shot by the same team within three seconds.                    |
        |x_frozen      |double |Chance the goalie covers it.                                                       |
        |x_stopped     |double |Chance of another whistle within three seconds.                                    |
        |x_in_zone     |double |Chance play goes on in the attacking zone.                                         |
        |x_out_of_zone |double |Chance play goes on outside it.                                                    |
        |x_on_goal     |double |Chance the shot is on goal.                                                        |

    Raises:
        ValueError: a column the features need is missing.
        NoDataError: the release does not carry these models.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_rosters, nhl_shot_quality
            shots = nhl_shot_quality(load_nhl_pbp_full([2026]), load_nhl_rosters([2026]))

        Pipeline next step (one line)::

            shots.group_by("event_team_abbr").agg(pl.col("xg", "x_rebound").sum())
    """
    import xgboost as xgb

    feats = nhl_shot_features(pbp, players)
    assert isinstance(feats, pl.DataFrame)
    feats = feats.filter(pl.col("distance").is_not_null())  # no location, no score: see the docstring
    schema = {
        "game_id": pbp.schema["game_id"],
        "event_id": pbp.schema["event_id"],
        **dict.fromkeys(_SCORES, pl.Float64),
    }
    parts = [pl.DataFrame(schema=schema)]
    models: dict = load_shot_quality_models(model_dir) if pbp.height else {"ps": None}
    for era, rows in (
        ("early", feats.filter(pl.col("season_end") < RECENT_FROM)),
        ("recent", feats.filter(pl.col("season_end") >= RECENT_FROM)),
    ):
        if rows.height == 0:
            continue
        x, names = shot_feature_matrix(rows)
        dm = xgb.DMatrix(x, feature_names=names)
        goal = models[("goal", era)].predict(dm).astype(float)
        rest = models[("outcome", era)].predict(dm).astype(float)
        rest *= ((1.0 - goal) / rest.sum(axis=1))[:, None]
        scores = {"xg": goal, **{f"x_{o}": rest[:, i] for i, o in enumerate(SHOT_OUTCOMES)}}
        scores["x_on_goal"] = models[("on_goal", era)].predict(dm).astype(float)
        parts.append(rows.select("game_id", "event_id").with_columns(**{k: pl.Series(v) for k, v in scores.items()}))
    base = pbp.drop([c for c in _SCORES if c in pbp.columns])
    out = base.join(pl.concat(parts), on=["game_id", "event_id"], how="left", maintain_order="left", validate="m:1")
    # the whistle follows a penalty shot whatever happens, so all but the goal is "stopped"
    lone = _penalty_shot() & (pl.col("period_type") != "SHOOTOUT").fill_null(True)
    ps = models["ps"]
    fixed = {"xg": ps, **{f"x_{o}": 0.0 for o in SHOT_OUTCOMES}, "x_stopped": None if ps is None else 1.0 - ps}
    out = out.with_columns(
        [pl.when(lone).then(pl.lit(v, dtype=pl.Float64)).otherwise(pl.col(c)).alias(c) for c, v in fixed.items()]
    )
    return _as_pandas(out) if return_as_pandas else out
