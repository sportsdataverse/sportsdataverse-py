"""Stolen-base success + run value (T6.3, model (5)).

Owns :func:`sb_attempts_from_statsapi` (every SB/CS attempt, from StatsAPI game
feeds), :func:`sb_attempts_from_pitches` (the few that Savant's pitch text
narrates) -- both feed the catcher-throwing model in
:mod:`sportsdataverse.mlb.mlb_catcher_defense` --
:func:`sb_success_surface` (the fitted P(success) grid),
:func:`mlb_stolen_base_value` (the public entry point), and
:func:`predict_sb_success` (the as-of-date predictive path -- the surface is
built from history strictly before the cutoff date via
:func:`sportsdataverse.mlb.mlb_run_values.as_of_split`, then used to score
upcoming attempts, so no same-day/future outcome leaks into the model).

**Real-capture finding (documented deviation from a literal ``events``-column
read):** a real 2024-06 capture confirms Baseball Savant's per-pitch
``mlb_statcast_search`` ``events`` column carries **zero**
``stolen_base_*``/``caught_stealing_*`` values across 116k pitches (a genuine
month of MLB should have several hundred attempts). Those attempts are
narrated only as a trailing clause in the terminal pitch's free-text ``des``
field (e.g. *"Jake Meyers strikes out swinging. Jeremy Peña to 3rd. Jeremy
Peña steals (8) 2nd base."*), attached to whichever batter's plate
appearance the pitch belongs to -- not tagged as their own ``events`` value.
:func:`sb_attempts_from_pitches` therefore detects attempts via a ``des``
regex and reads the runner off the pre-play occupancy column implied by the
attempted base (``on_1b`` for a 2B attempt, etc.), producing an explicit
``outcome`` column (``"success"`` \\| ``"caught"``) rather than trying to
match a Statcast ``events`` value that does not exist in this feed shape.
Because the narrating row's ``delta_run_exp`` bundles the *primary* batter
outcome together with the steal, it cannot isolate the steal's own run
value -- so :func:`mlb_stolen_base_value` uses the documented
:data:`sportsdataverse.mlb.mlb_run_values.RUN_VALUES` ``"sb"``/``"cs"``
fallback constants rather than
:func:`sportsdataverse.mlb.mlb_run_values.event_run_value` on these bundled
rows.

**That text narrates only about 1 attempt in 10** (300 to 400 a full season,
against 2,800 to 3,400 in the StatsAPI feeds), so it cannot rank catchers or runners over
a season. Use :func:`sb_attempts_from_statsapi` where the game feeds are at hand.

See Also:
    * `baseballr`_ -- R sibling package for MLB sabermetrics.
    * Baseball Savant basestealing run-value leaderboard -- concurrent-validity
      oracle
      (:func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_basestealing_run_value`).

    .. _baseballr: https://baseballr.sportsdataverse.org
"""

from __future__ import annotations

import warnings
from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse.mlb.mlb_run_values import RUN_VALUES, as_of_split

if TYPE_CHECKING:
    import pandas as pd

#: Opening Day 2023: larger bases and a limit on pickoff attempts (rule-catalog ids ``mlb-2023-larger-bases`` and
#: ``mlb-2023-pitch-clock``).
_STEAL_RULES_FROM = "2023-03-30"

_ATTEMPTS_SCHEMA = {
    "game_date": pl.Date,
    "runner_id": pl.Utf8,
    "catcher_id": pl.Utf8,
    "base": pl.Utf8,
    "outcome": pl.Utf8,
}

_STATSAPI_ATTEMPTS_SCHEMA = {
    **_ATTEMPTS_SCHEMA,
    "game_pk": pl.Int64,
    "at_bat_number": pl.Int64,
    "pitch_number": pl.Int64,
    "pitcher_id": pl.Utf8,
    "catcher_throw": pl.Boolean,
}

_SURFACE_SCHEMA = {"speed_b": pl.Int64, "pop_b": pl.Int64, "base": pl.Utf8, "p_success": pl.Float64, "n": pl.Int64}

_VALUE_SCHEMA = {
    "runner_id": pl.Utf8,
    "attempts": pl.Int64,
    "p_success_mean": pl.Float64,
    "sb_run_value": pl.Float64,
    "sb_runs_above_expected": pl.Float64,
}

_PREDICT_SCHEMA = {"runner_id": pl.Utf8, "base": pl.Utf8, "p_success": pl.Float64}

_REQUIRED_ATTEMPT_COLS = {"des", "fielder_2", "on_1b", "on_2b", "on_3b"}

#: `des` phrasing observed in a real 2024-06 capture: "steals (N) 2nd base",
#: "caught stealing 2nd, catcher ...", base name is 2nd/3rd/home.
_SB_PATTERN = r"(?i)steals?\s*(?:\(\d+\)\s*)?(2nd|3rd|home)\b"
_CS_PATTERN = r"(?i)caught stealing\s*(2nd|3rd|home)\b"
_BASE_LABELS = {"2nd": "2B", "3rd": "3B", "home": "HOME"}
_BASE_TO_PRE_COL = {"2B": "on_1b", "3B": "on_2b", "HOME": "on_3b"}

#: StatsAPI runner ``eventType`` -> (base, outcome). Pickoffs, pickoff-caught-stealings and
#: defensive indifference are not attempts on the catcher.
_STATSAPI_ATTEMPTS = {
    f"{event}_{base.lower()}": (base, outcome)
    for event, outcome in (("stolen_base", "success"), ("caught_stealing", "caught"))
    for base in ("2B", "3B", "HOME")
}


def sb_attempts_from_pitches(pitches: pl.DataFrame) -> pl.DataFrame:
    """Extract stolen-base / caught-stealing attempts from pitch-level Statcast rows.

    Detects attempts via a ``des`` regex (see module docstring for why --
    the ``events`` column does not carry these in the flat per-pitch search)
    and reads the attempting runner off the pre-play occupancy column
    implied by the attempted base (2B attempt -> ``on_1b``, 3B -> ``on_2b``,
    home -> ``on_3b``).

    Args:
        pitches: A :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search`
            frame with ``des``, ``fielder_2``, ``on_1b``/``on_2b``/``on_3b``,
            and (if present) ``game_date``.

    Returns:
        pl.DataFrame: one row per attempt.

        | Column | Type | Description |
        |---|---|---|
        | game_date | Date | Game date (if present in the input) |
        | runner_id | Utf8 | Attempting runner's MLBAM id |
        | catcher_id | Utf8 | Catcher MLBAM id (Savant ``fielder_2``) |
        | base | Utf8 | ``2B`` \\| ``3B`` \\| ``HOME`` |
        | outcome | Utf8 | ``success`` \\| ``caught`` |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_pitches
            sb_attempts = sb_attempts_from_pitches(pitches)
    """
    if pitches.height == 0 or not _REQUIRED_ATTEMPT_COLS.issubset(set(pitches.columns)):
        return pl.DataFrame(schema=_ATTEMPTS_SCHEMA)

    description = pl.col("des").cast(pl.String)
    is_sb = description.str.contains(_SB_PATTERN).fill_null(False)
    is_cs = description.str.contains(_CS_PATTERN).fill_null(False)
    att = pitches.filter(is_sb | is_cs).with_columns(
        pl.col("fielder_2").cast(pl.Int64, strict=False).cast(pl.Utf8).alias("catcher_id"),
        pl.when(is_cs).then(pl.lit("caught")).otherwise(pl.lit("success")).alias("outcome"),
        pl.coalesce(
            description.str.extract(_CS_PATTERN, 1),
            description.str.extract(_SB_PATTERN, 1),
        )
        .str.to_lowercase()
        .alias("base_raw"),
    )
    att = att.with_columns(
        pl.col("base_raw").replace_strict(_BASE_LABELS, default=None, return_dtype=pl.Utf8).alias("base"),
        pl.when(pl.col("base_raw") == "2nd")
        .then(pl.col("on_1b"))
        .when(pl.col("base_raw") == "3rd")
        .then(pl.col("on_2b"))
        .when(pl.col("base_raw") == "home")
        .then(pl.col("on_3b"))
        .otherwise(None)
        .alias("runner_raw"),
    )
    att = att.with_columns(pl.col("runner_raw").cast(pl.Int64, strict=False).cast(pl.Utf8).alias("runner_id"))

    cols = ["runner_id", "catcher_id", "base", "outcome"]
    if "game_date" in att.columns:
        cols = ["game_date", *cols]
    out = att.filter(pl.col("runner_id").is_not_null() & pl.col("base").is_not_null()).select(cols)
    if "game_date" not in out.columns:
        out = out.with_columns(pl.lit(None, dtype=pl.Date).alias("game_date")).select(list(_ATTEMPTS_SCHEMA.keys()))
    return out


def _steal_pitch(events: list[Mapping[str, Any]], at: int | None) -> int | None:
    """Number of the pitch a steal happened on, or ``None`` if it went on no pitch.

    A steal that ended the plate appearance points at its pitch. Any other has an ``action``
    entry of its own, listed after the pitch; one listed after a pickoff throw, or before the
    plate appearance's first pitch, went on no pitch.
    """
    while at is not None and 0 <= at < len(events):
        if events[at].get("type") != "action":
            return events[at].get("pitchNumber") if events[at].get("type") == "pitch" else None
        at -= 1
    return None


def _statsapi_attempt_rows(feeds: Iterable[tuple[int, Mapping[str, Any]]]) -> list[dict[str, Any]]:
    """One record per steal attempt in the feeds, before the pitches are joined."""
    rows: list[dict[str, Any]] = []
    for game_pk, feed in feeds:
        plays = (feed.get("liveData") or feed).get("plays") or feed
        for play in plays.get("allPlays") or []:
            events = play.get("playEvents") or []
            for runner in play.get("runners") or []:
                details = runner["details"]
                attempt = _STATSAPI_ATTEMPTS.get(details.get("eventType") or "")
                # every runner who moved on the play carries the steal's eventType; only the one
                # who tried to steal also carries it as the reason for moving
                if attempt is None or details.get("movementReason") != f"r_{details['eventType']}":
                    continue
                credited = {c["position"]["abbreviation"] for c in runner.get("credits") or []}
                rows.append(
                    {
                        "game_pk": int(game_pk),
                        "at_bat_number": play["about"]["atBatIndex"] + 1,
                        "pitch_number": _steal_pitch(events, details.get("playIndex")),
                        "runner_id": str(details["runner"]["id"]),
                        "last_pitcher_id": str(play["matchup"]["pitcher"]["id"]),
                        "base": attempt[0],
                        "outcome": attempt[1],
                        "catcher_credited": "C" in credited,
                    }
                )
    return rows


def sb_attempts_from_statsapi(feeds: Iterable[tuple[int, Mapping[str, Any]]], pitches: pl.DataFrame) -> pl.DataFrame:
    """Extract every stolen-base / caught-stealing attempt from StatsAPI game feeds.

    StatsAPI records each attempt as a runner event but does not name the catcher, so
    the catcher, the pitcher, the date and the bases come from the Savant pitch the attempt
    happened on. An attempt that went on no pitch (a pickoff throw) has a null
    ``pitch_number``; that one, or one whose pitch is not in ``pitches``, takes the catcher
    of the plate appearance's last pitch and is not marked ``catcher_throw``.

    ``catcher_throw`` marks the attempts a catcher is judged on, as Savant's throwing
    leaderboard counts them: the lead runner's steal of second or third on a pitch, with
    nobody on third, that either succeeded or was caught with the catcher credited. The
    trailing runner of a double steal is not marked, nor is a steal behind a runner on
    third, where the catcher often holds the ball. Over 2016-2022 the marked attempts match
    that board's ``sb_attempts`` per catcher at r 0.995 to 0.999.

    Args:
        feeds: ``(game_pk, feed)`` pairs, such as ``{game_pk: feed}.items()``. A feed is a
            StatsAPI live feed (``liveData.plays.allPlays``) or play-by-play payload
            (``allPlays``). Games with no row in ``pitches`` are skipped.
        pitches: A :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search` frame
            with ``game_pk``, ``at_bat_number``, ``pitch_number``, ``fielder_2``, ``pitcher``,
            ``on_3b`` and ``game_date``. Filter it to the game types wanted: the attempts follow it.

    Returns:
        pl.DataFrame: one row per attempt, in feed order.

        | Column | Type | Description |
        |---|---|---|
        | game_date | Date | Game date |
        | runner_id | Utf8 | Attempting runner's MLBAM id |
        | catcher_id | Utf8 | Catcher MLBAM id (Savant ``fielder_2``); null if no pitch names one |
        | base | Utf8 | ``2B`` \\| ``3B`` \\| ``HOME`` |
        | outcome | Utf8 | ``success`` \\| ``caught`` |
        | game_pk | Int64 | MLB game id |
        | at_bat_number | Int64 | Plate appearance number in the game, from 1 |
        | pitch_number | Int64 | Pitch of the plate appearance the attempt happened on; null when it went on none |
        | pitcher_id | Utf8 | Pitcher MLBAM id |
        | catcher_throw | Boolean | Whether the attempt counts toward the catcher's throwing value |

    Example:
        Throwing value for one game::

            from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
            from sportsdataverse.mlb import mlb_pbp_live, mlb_statcast_search
            from sportsdataverse.mlb.mlb_stolen_base import sb_attempts_from_statsapi
            feeds = {746856: mlb_pbp_live(746856)}
            pitches = mlb_statcast_search(start_dt="2024-07-06", end_dt="2024-07-06")
            attempts = sb_attempts_from_statsapi(feeds.items(), pitches)
            throwing = mlb_catcher_throwing(attempts.filter("catcher_throw"))
    """
    rows = _statsapi_attempt_rows(feeds)
    if not rows or pitches.height == 0:
        return pl.DataFrame(schema=_STATSAPI_ATTEMPTS_SCHEMA)

    ids = ["game_pk", "at_bat_number", "pitch_number"]
    thrown = pitches.select(
        pl.col(ids).cast(pl.Int64),
        pl.col("game_date").cast(pl.Utf8).str.slice(0, 10).str.to_date(),  # text in the stored files
        pl.col("fielder_2").cast(pl.Int64).cast(pl.Utf8).alias("catcher_id"),
        pl.col("pitcher").cast(pl.Int64).cast(pl.Utf8).alias("pitcher_id"),
        pl.col("on_3b").is_not_null().alias("runner_on_third"),
    ).unique(ids, keep="first", maintain_order=True)
    last = (
        thrown.sort("pitch_number")
        .group_by("game_pk", "at_bat_number")
        .agg(pl.col("catcher_id").last().alias("last_catcher_id"))
    )
    dates = thrown.group_by("game_pk").agg(pl.col("game_date").first())
    att = pl.DataFrame(rows, schema_overrides=dict.fromkeys(ids, pl.Int64))
    for key in ids:
        assert att.schema[key] == thrown.schema[key], f"{key} dtype mismatch before the pitch join"
    caught_by_catcher = (pl.col("outcome") == "success") | pl.col("catcher_credited")
    return (
        att.join(dates, on="game_pk", how="inner", maintain_order="left")
        .join(thrown.drop("game_date"), on=ids, how="left", maintain_order="left")
        .join(last, on=["game_pk", "at_bat_number"], how="left", maintain_order="left")
        .with_columns(
            pl.coalesce("catcher_id", "last_catcher_id").alias("catcher_id"),
            pl.coalesce("pitcher_id", "last_pitcher_id").alias("pitcher_id"),
        )
        .with_columns(
            ((pl.col("base") == "3B") | ((pl.col("base") == "2B") & ~(pl.col("base") == "3B").any().over(ids))).alias(
                "leads"
            )
        )
        .with_columns(
            (
                pl.col("leads")
                & caught_by_catcher
                & ~pl.col("runner_on_third").fill_null(True)  # unknown is not empty
                & pl.col("pitch_number").is_not_null()
                & pl.col("catcher_id").is_not_null()
            ).alias("catcher_throw")
        )
        .select(list(_STATSAPI_ATTEMPTS_SCHEMA))
    )


def _bucket_attempts(
    sb_attempts: pl.DataFrame,
    sprint_speed: pl.DataFrame,
    poptime: pl.DataFrame,
    speed_bin: float,
    pop_bin: float,
    pop_col: str,
) -> pl.DataFrame:
    """Attach runner speed and catcher pop time once for both the success rates and run values."""
    att = sb_attempts.with_columns(
        pl.col("runner_id").cast(pl.Utf8),
        pl.col("catcher_id").cast(pl.Utf8),
        (pl.col("outcome") == "success").cast(pl.Int64).alias("is_success"),
    )
    spd = sprint_speed.with_columns(pl.col("runner_id").cast(pl.Utf8))
    pop = poptime.with_columns(pl.col("catcher_id").cast(pl.Utf8))
    assert att.schema["runner_id"] == spd.schema["runner_id"], "runner_id dtype mismatch before sprint-speed join"
    assert att.schema["catcher_id"] == pop.schema["catcher_id"], "catcher_id dtype mismatch before pop-time join"

    joined = att.join(spd.select("runner_id", "sprint_speed"), on="runner_id", how="left").join(
        pop.select("catcher_id", pop_col), on="catcher_id", how="left"
    )
    return joined.with_columns(
        (pl.col("sprint_speed") / speed_bin).floor().cast(pl.Int64, strict=False).alias("speed_b"),
        (pl.col(pop_col) / pop_bin).floor().cast(pl.Int64, strict=False).alias("pop_b"),
    )


def _success_rates(joined: pl.DataFrame, alpha: float) -> pl.DataFrame:
    """Estimate the success probability for each speed, pop time and target base."""
    return (
        joined.group_by(["speed_b", "pop_b", "base"])
        .agg(pl.col("is_success").sum().alias("k"), pl.len().alias("n"))
        .with_columns(((pl.col("k") + alpha) / (pl.col("n") + 2 * alpha)).alias("p_success"))
        .select("speed_b", "pop_b", "base", "p_success", "n")
        .sort("speed_b", "pop_b", "base")
    )


def sb_success_surface(
    sb_attempts: pl.DataFrame,
    sprint_speed: pl.DataFrame,
    poptime: pl.DataFrame,
    *,
    speed_bin: float = 0.5,
    pop_bin: float = 0.05,
    pop_col: str = "pop_2b_sba",
    alpha: float = 2.0,
) -> pl.DataFrame:
    """Empirical P(stolen-base success) surface over ``(sprint speed, pop time, base)``.

    Rate per bin is Laplace-smoothed: ``(successes + alpha) / (n + 2 * alpha)``.

    Args:
        sb_attempts: One row per attempt (``runner_id``, ``catcher_id``,
            ``base``, ``outcome``).
        sprint_speed: A
            :func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_sprint_speed`
            frame with ``runner_id`` (Utf8) and ``sprint_speed``.
        poptime: A :func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_poptime`
            frame with ``catcher_id`` (Utf8) and the pop-time column named
            by ``pop_col``.
        speed_bin: Bin width (ft/sec) for sprint speed. Defaults to ``0.5``.
        pop_bin: Bin width (seconds) for pop time. Defaults to ``0.05``.
        pop_col: Name of the pop-time column in ``poptime``. Defaults to
            ``"pop_2b_sba"``.
        alpha: Laplace smoothing strength. Defaults to ``2.0``.

    Returns:
        pl.DataFrame: one row per observed ``(speed_b, pop_b, base)``.

        | Column | Type | Description |
        |---|---|---|
        | speed_b | Int64 | Sprint-speed bin index |
        | pop_b | Int64 | Pop-time bin index |
        | base | Utf8 | Attempted base |
        | p_success | Float64 | Laplace-smoothed empirical success probability |
        | n | Int64 | Attempts observed in this bin |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_stolen_base import sb_success_surface
            surface = sb_success_surface(sb_attempts, sprint_speed, poptime)
    """
    if sb_attempts.height == 0:
        return pl.DataFrame(schema=_SURFACE_SCHEMA)
    joined = _bucket_attempts(sb_attempts, sprint_speed, poptime, speed_bin, pop_bin, pop_col)
    return _success_rates(joined, alpha)


def mlb_stolen_base_value(
    sb_attempts: pl.DataFrame,
    sprint_speed: pl.DataFrame,
    poptime: pl.DataFrame,
    *,
    speed_bin: float = 0.5,
    pop_bin: float = 0.05,
    pop_col: str = "pop_2b_sba",
    alpha: float = 2.0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-runner stolen-base run value, from what each attempt came to.

    A stolen base is worth ``RUN_VALUES["sb"]`` and a caught stealing ``RUN_VALUES["cs"]`` (the
    documented fallback constants; see the module docstring for why not
    :func:`sportsdataverse.mlb.mlb_run_values.event_run_value`). ``sb_run_value`` is their sum,
    the value to set beside Savant: over the full 2024 season it correlates 0.91 with
    ``runs_stolen_on_running_act`` of the basestealing run-value leaderboard (384 runners).
    ``sb_runs_above_expected`` takes off what an average runner of that speed would have earned on
    the same attempts against that catcher's pop time, from the surface of
    :func:`sb_success_surface`.

    A season value needs every attempt, so pass :func:`sb_attempts_from_statsapi` output:
    :func:`sb_attempts_from_pitches` finds only about 1 in 10. Pickoffs are not attempts here.

    Args:
        sb_attempts: One row per attempt (see :func:`sb_attempts_from_statsapi`).
            MiLB feeds run through the same function -- there is no Savant
            basestealing leaderboard oracle for MiLB.
        sprint_speed: Sprint-speed leaderboard frame (``runner_id``, ``sprint_speed``).
        poptime: Pop-time leaderboard frame (``catcher_id``, ``pop_col``).
        speed_bin: Sprint-speed bin width. Defaults to ``0.5``.
        pop_bin: Pop-time bin width. Defaults to ``0.05``.
        pop_col: Pop-time column name in ``poptime``. Defaults to ``"pop_2b_sba"``.
        alpha: Laplace smoothing strength for the surface. Defaults to ``2.0``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per runner.

        | Column | Type | Description |
        |---|---|---|
        | runner_id | Utf8 | Runner MLBAM id |
        | attempts | Int64 | Stolen-base attempts |
        | p_success_mean | Float64 | Mean modeled success probability across attempts |
        | sb_run_value | Float64 | Runs from the bases stolen and the outs made trying |
        | sb_runs_above_expected | Float64 | ``sb_run_value`` less the modeled value of the same attempts |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_stolen_base import mlb_stolen_base_value
            sb_value = mlb_stolen_base_value(sb_attempts, sprint_speed, poptime)

    See Also:
        * `baseballr`_ -- R sibling package for MLB sabermetrics.
        * Baseball Savant basestealing run-value leaderboard -- concurrent-validity oracle.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if sb_attempts.height == 0:
        out = pl.DataFrame(schema=_VALUE_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    joined = _bucket_attempts(sb_attempts, sprint_speed, poptime, speed_bin, pop_bin, pop_col)
    surface = _success_rates(joined, alpha)
    # nulls_equal: a runner or catcher missing from a board has a cell of his own in the surface
    joined = joined.join(
        surface.select("speed_b", "pop_b", "base", "p_success"),
        on=["speed_b", "pop_b", "base"],
        how="left",
        nulls_equal=True,
    )

    rv_sb, rv_cs = RUN_VALUES["sb"], RUN_VALUES["cs"]
    joined = joined.with_columns(
        pl.when(pl.col("outcome") == "success").then(rv_sb).otherwise(rv_cs).alias("play_value"),
        (pl.col("p_success") * rv_sb + (1 - pl.col("p_success")) * rv_cs).alias("expected_value"),
    )
    out = (
        joined.group_by("runner_id")
        .agg(
            pl.len().cast(pl.Int64).alias("attempts"),
            pl.col("p_success").mean().alias("p_success_mean"),
            pl.col("play_value").sum().alias("sb_run_value"),
            (pl.col("play_value") - pl.col("expected_value")).sum().alias("sb_runs_above_expected"),
        )
        .sort(["sb_run_value", "runner_id"], descending=[True, False])  # ties: a stable order run to run
        .select(list(_VALUE_SCHEMA))
    )
    return out.to_pandas() if return_as_pandas else out


def predict_sb_success(
    upcoming: pl.DataFrame,
    history: pl.DataFrame,
    cutoff_date: Any,
    *,
    speed_bin: float = 0.5,
    pop_bin: float = 0.05,
    pop_col: str = "pop_2b_sba",
    alpha: float = 2.0,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """As-of-date predictive P(success): the surface is fit on history strictly before ``cutoff_date``.

    The leakage boundary: :func:`sportsdataverse.mlb.mlb_run_values.as_of_split`
    drops every ``history`` row with ``game_date >= cutoff_date`` before the
    success-rate grid is built, so ``upcoming`` attempts are scored only
    against what was knowable at that date.

    The bases grew and pickoff attempts were limited on Opening Day 2023, and the success rate jumped: a
    surface fit on 2022 gave the 4,068 attempts of 2023 a 74.1% chance and 83.4% succeeded. Scoring a date
    from then on with older history warns; drop the rows before 2023-03-30 once 2023 has enough of its own.

    Args:
        upcoming: Attempts to score, each carrying ``runner_id``,
            ``base``, ``sprint_speed``, and the ``pop_col`` pop-time column.
        history: Prior attempts with ``game_date``, ``outcome``,
            ``sprint_speed``, and ``pop_col`` -- used to fit the surface via
            :func:`as_of_split`.
        cutoff_date: Exclusive upper bound on ``history["game_date"]``.
        speed_bin: Sprint-speed bin width. Defaults to ``0.5``.
        pop_bin: Pop-time bin width. Defaults to ``0.05``.
        pop_col: Pop-time column name. Defaults to ``"pop_2b_sba"``.
        alpha: Laplace smoothing strength. Defaults to ``2.0``.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per scored attempt.

        | Column | Type | Description |
        |---|---|---|
        | runner_id | Utf8 | Runner MLBAM id |
        | base | Utf8 | Attempted base |
        | p_success | Float64 | Modeled success probability, as-of ``cutoff_date`` |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_stolen_base import predict_sb_success
            preds = predict_sb_success(upcoming, history, cutoff_date=dt.date(2024, 6, 15))
    """
    hist = as_of_split(history, cutoff_date)
    if hist.height == 0 or upcoming.height == 0:
        out = pl.DataFrame(schema=_PREDICT_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    dates = hist["game_date"].cast(pl.Utf8).str.slice(0, 10)
    if str(cutoff_date)[:10] > _STEAL_RULES_FROM and (n_old := int((dates < _STEAL_RULES_FROM).sum())):
        warnings.warn(
            f"predict_sb_success: {n_old} of {hist.height} history attempts are from before the 2023 stolen-base "
            f"rules ({_STEAL_RULES_FROM}), so p_success runs low: drop them",
            UserWarning,
            stacklevel=2,
        )
    hist2 = hist.with_columns(
        (pl.col("outcome") == "success").cast(pl.Int64).alias("is_success"),
        (pl.col("sprint_speed") / speed_bin).floor().cast(pl.Int64, strict=False).alias("speed_b"),
        (pl.col(pop_col) / pop_bin).floor().cast(pl.Int64, strict=False).alias("pop_b"),
    )
    surface = (
        hist2.group_by(["speed_b", "pop_b", "base"])
        .agg(pl.col("is_success").sum().alias("k"), pl.len().alias("n"))
        .with_columns(((pl.col("k") + alpha) / (pl.col("n") + 2 * alpha)).alias("p_success"))
    )

    up = upcoming.with_columns(
        pl.col("runner_id").cast(pl.Utf8),
        (pl.col("sprint_speed") / speed_bin).floor().cast(pl.Int64, strict=False).alias("speed_b"),
        (pl.col(pop_col) / pop_bin).floor().cast(pl.Int64, strict=False).alias("pop_b"),
    )
    out = (
        up.join(surface.select("speed_b", "pop_b", "base", "p_success"), on=["speed_b", "pop_b", "base"], how="left")
        .with_columns(pl.col("p_success").fill_null(0.5))
        .select("runner_id", "base", "p_success")
    )
    return out.to_pandas() if return_as_pandas else out
