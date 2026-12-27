"""One MLS match as a report, from the league's own feed.

:func:`mls_match_report` reads the match, its key events and its text commentary, and :func:`mls_match_report_tables`
turns those three into the tables a report is drawn from. The feed locates shots only: it has no passes, so there is no
pass network, pressing or possession-value table here.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import polars as pl

from sportsdataverse.errors import AssetFetchError
from sportsdataverse.soccer._frames import as_tables
from sportsdataverse.soccer.mls.mls_api import mls_match, mls_match_commentary, mls_match_events
from sportsdataverse.soccer.mls.mls_api_parsers import _COMMENTARY_SCHEMA, _EVENT_SCHEMA, _SHOT_SCHEMA

if TYPE_CHECKING:  # pragma: no cover
    from collections.abc import Mapping

    import pandas as pd

__all__ = ["mls_match_report", "mls_match_report_tables"]

ON_TARGET: tuple[str, ...] = ("SavedShot", "SuccessfulShot")

_TEAM_SCHEMA: dict[str, Any] = {
    "side": pl.String,
    "team_id": pl.String,
    "team_name": pl.String,
    "team_three_letter_code": pl.String,
    "latest_line_up": pl.String,
}
_PLAYER_SCHEMA: dict[str, Any] = {
    "side": pl.String,
    "team_id": pl.String,
    "team_name": pl.String,
    "person_id": pl.String,
    "first_name": pl.String,
    "last_name": pl.String,
    "shirt_number": pl.Int64,
    "playing_position": pl.String,
    "starting": pl.String,
}
_MATCH_COLUMNS: dict[str, tuple[str, Any]] = {
    "match_id": ("match_id", pl.String),
    "kickoff_time": ("kickoff_time", pl.String),
    "competition_name": ("competition_name", pl.String),
    "season": ("season", pl.Int64),
    "match_day": ("match_day", pl.Int64),
    "match_status": ("match_status", pl.String),
    "home_goals": ("home_team_goals", pl.Int64),
    "away_goals": ("away_team_goals", pl.Int64),
}
_VENUE_COLUMNS: dict[str, tuple[str, Any]] = {
    "stadium_name": ("stadium_name", pl.String),
    "city": ("city", pl.String),
    "attendance": ("number_of_spectators", pl.Int64),
    "temperature": ("temperature", pl.Int64),
}
_CLOCK = ("event_id", "game_section", "minute", "stoppage_minute", "event_time")
_MOMENT_COLUMNS = (*_CLOCK, "side", "team_id", "team_name", "kind", "player_id", "player_name")


def _table(tables: Mapping[str, pl.DataFrame], name: str, schema: dict[str, Any]) -> pl.DataFrame:
    """One parsed table with ``schema``'s columns, whatever the match lacked."""
    frame = tables.get(name, pl.DataFrame())
    if not frame.height:
        return pl.DataFrame(schema=schema)
    return frame.select((pl.col(c) if c in frame.columns else pl.lit(None)).cast(t).alias(c) for c, t in schema.items())


def _one(tables: Mapping[str, pl.DataFrame], name: str, columns: dict[str, tuple[str, Any]]) -> pl.DataFrame:
    """The one row of a table under our names; a null row when the feed has none."""
    frame = _table(tables, name, dict(columns.values())).head(1)
    frame = frame if frame.height else pl.DataFrame({c: [None] for c in frame.columns}, schema=frame.schema)
    return frame.select(pl.col(source).alias(ours) for ours, (source, _) in columns.items())


def _other(side: str) -> pl.Expr:
    return pl.when(pl.col(side) == "home").then(pl.lit("away")).when(pl.col(side) == "away").then(pl.lit("home"))


def _shot_counts() -> list[pl.Expr]:
    """What a team and a player both add up from their shots."""
    return [
        pl.len().alias("shots"),
        pl.col("shot_result").is_in(ON_TARGET).sum().alias("shots_on_target"),
        pl.col("inside_box").sum().alias("shots_inside_box"),
        pl.col("xg").sum().alias("xg"),
        pl.col("xg").filter(pl.col("is_penalty") == False).sum().alias("non_penalty_xg"),
    ]


def _event_counts(key: str) -> list[pl.Expr]:
    kind, card = pl.col("event_type"), pl.col("card_color").str.to_lowercase()
    counted = {"fouls": kind == "fouls", "offsides": kind == "offsides"}
    if key == "side":
        counted["corners"] = kind == "corner_kicks"
    counted["yellow_cards"] = (kind == "cards") & (card == "yellow")
    counted["red_cards"] = (kind == "cards") & card.str.contains("red")
    return [when.sum().alias(name) for name, when in counted.items()]


def _filled(frame: pl.DataFrame, keys: list[str], has_xg: bool) -> pl.DataFrame:
    """Nothing counted is zero; without a single xG in the match, xG is unknown rather than zero."""
    xg = [c for c in frame.columns if "xg" in c]
    counts = [c for c in frame.columns if c not in keys and c not in xg]
    return frame.with_columns(
        *(pl.col(c).fill_null(0).cast(pl.Int64) for c in counts),
        *((pl.col(c).fill_null(0.0) if has_xg else pl.lit(None, dtype=pl.Float64).alias(c)) for c in xg),
    )


def _teams(teams: pl.DataFrame, shots: pl.DataFrame, events: pl.DataFrame, has_xg: bool) -> pl.DataFrame:
    own = events.filter(pl.col("event_type") == "own_goals").select(_other("side").alias("side"))
    goals = pl.concat([shots.filter(pl.col("is_goal") == True).select("side"), own]).group_by("side")
    out = (
        teams.join(goals.agg(pl.len().alias("goals")), on="side", how="left")
        .join(shots.group_by("side").agg(_shot_counts()), on="side", how="left")
        .join(events.group_by("side").agg(_event_counts("side")), on="side", how="left")
    )
    return _filled(out, teams.columns, has_xg)


def _players(squads: pl.DataFrame, shots: pl.DataFrame, events: pl.DataFrame, has_xg: bool) -> pl.DataFrame:
    squad = squads.select(
        "side",
        "team_id",
        "team_name",
        pl.col("person_id").alias("player_id"),
        pl.concat_str("first_name", "last_name", separator=" ", ignore_nulls=True).alias("player_name"),
        "shirt_number",
        "playing_position",
        (pl.col("starting").str.to_lowercase() == "true").alias("started"),
    )
    changes = events.filter(pl.col("event_type") == "substitutions")
    off = pl.concat(
        [
            changes.select(pl.col("other_player_id").alias("player_id"), "minute"),
            events.filter(
                (pl.col("event_type") == "cards") & pl.col("card_color").str.to_lowercase().str.contains("red"),
            ).select("player_id", "minute"),
        ],
    )
    on = changes.group_by("player_id").agg(pl.col("minute").min().alias("minute_on"))
    squad = squad.join(on, on="player_id", how="left").join(
        off.group_by("player_id").agg(pl.col("minute").min().alias("minute_off")), on="player_id", how="left"
    )
    goal = pl.col("is_goal") == True
    shooter = shots.group_by("player_id").agg(goal.sum().alias("goals"), *_shot_counts())
    maker = shots.group_by(pl.col("assist_player_id").alias("player_id")).agg(
        goal.sum().alias("assists"), pl.len().alias("chances_created"), pl.col("xg").sum().alias("xg_assisted")
    )
    fouled = (
        events.filter(pl.col("event_type") == "fouls")
        .group_by(pl.col("other_player_id").alias("player_id"))
        .agg(pl.len().alias("fouls_won"))
    )
    out = squad
    for part in (shooter, maker, events.group_by("player_id").agg(_event_counts("player_id")), fouled):
        out = out.join(part, on="player_id", how="left")
    return _filled(out, squad.columns, has_xg)


def _xg_timeline(shots: pl.DataFrame, events: pl.DataFrame, names: pl.DataFrame, has_xg: bool) -> pl.DataFrame:
    """Shots and own goals in time order with both teams' running xG and goals."""
    shot_rows = shots.select(*_CLOCK, "side", "player_name", pl.lit("shot").alias("kind"), "is_goal", "xg")
    own_rows = events.filter(pl.col("event_type") == "own_goals").select(
        *_CLOCK,
        _other("side").alias("side"),
        "player_name",
        pl.lit("own_goal").alias("kind"),
        pl.lit(True).alias("is_goal"),
        pl.lit(None, dtype=pl.Float64).alias("xg"),
    )
    rows = pl.concat([shot_rows, own_rows]).sort("event_time", maintain_order=True)
    running = [
        pl.when(pl.col("side") == side).then(value).otherwise(0).fill_null(0).cum_sum().alias(f"{side}_{name}")
        for name, value in (("xg", pl.col("xg")), ("goals", (pl.col("is_goal") == True).cast(pl.Int64)))
        for side in ("home", "away")
    ]
    rows = rows.join(names, on="side", how="left", maintain_order="left").with_columns(running)
    if not has_xg:
        rows = rows.with_columns(pl.lit(None, dtype=pl.Float64).alias(c) for c in ("home_xg", "away_xg"))
    return rows.select(
        *_CLOCK, "side", "team_name", "player_name", "kind", "is_goal", "xg", "home_xg", "away_xg", "home_goals",
        "away_goals",
    )  # fmt: skip


def _key_moments(events: pl.DataFrame, commentary: pl.DataFrame, names: pl.DataFrame) -> pl.DataFrame:
    """Goals, missed penalties, cards, substitutions and goals taken back, each with the commentary's sentence."""
    kind, scored = pl.col("event_type"), pl.col("sub_type") == "goals"
    moments = events.with_columns(
        pl.when((kind == "shot_at_goals") & scored)
        .then(pl.lit("goal"))
        .when((kind == "penalties") & scored)
        .then(pl.lit("penalty_goal"))
        .when(kind == "penalties")
        .then(pl.lit("missed_penalty"))
        .when(kind == "own_goals")
        .then(pl.lit("own_goal"))
        .when((kind == "cards") & pl.col("card_color").str.to_lowercase().str.contains("red"))
        .then(pl.lit("red_card"))
        .when(kind == "cards")
        .then(pl.lit("yellow_card"))
        .when(kind == "substitutions")
        .then(pl.lit("substitution"))
        .alias("kind"),
    ).filter(pl.col("kind").is_not_null())
    text = commentary.select("event_id", "commentary").unique("event_id", keep="first", maintain_order=True)
    moments = moments.join(text, on="event_id", how="left").select(
        *_MOMENT_COLUMNS, "other_player_id", "other_player_name", "result", "commentary"
    )
    people = events.select("player_id", "player_name").drop_nulls().unique("player_id")
    taken_back = (
        commentary.filter(pl.col("event_type") == "GoalDisallowed")
        .drop("team_name")
        .join(names, on="team_id", how="left")
        .join(people, on="player_id", how="left")
        .with_columns(
            pl.lit("disallowed_goal").alias("kind"),
            pl.lit(None, dtype=pl.String).alias("other_player_name"),
            pl.lit(None, dtype=pl.String).alias("result"),
        )
        .select(moments.columns)
    )
    return pl.concat([moments, taken_back]).sort("event_time", maintain_order=True)


def mls_match_report_tables(
    match: Mapping[str, pl.DataFrame],
    events: Mapping[str, pl.DataFrame],
    commentary: Mapping[str, pl.DataFrame] | None = None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """Build a match report from the match, its key events and its commentary, already read.

    The same tables as :func:`mls_match_report`, without a request: for matches you have saved, or for reading the
    three routes yourself.

    Args:
        match: the polars tables of ``mls_match`` (or ``parse_mls_match``).
        events: the polars tables of ``mls_match_events`` (or ``parse_mls_match_events``).
        commentary: the polars tables of ``mls_match_commentary``; without them ``"key_moments"`` has no sentences
            and no disallowed goals.
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        A dict of six frames: ``match``, ``teams``, ``players``, ``shots``, ``xg_timeline`` and ``key_moments``. See
        :func:`mls_match_report` for what each holds.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_match, mls_match_events, mls_match_report_tables

            match_id = "MLS-MAT-0009HM"
            report = mls_match_report_tables(mls_match(match_id), mls_match_events(match_id))
            print(report["teams"].select("team_name", "goals", "shots", "xg"))
    """
    every_shot = _table(events, "shots", _SHOT_SCHEMA)
    in_shootout = pl.col("is_shootout") == True
    kicks, shots = every_shot.filter(in_shootout), every_shot.filter(~in_shootout.fill_null(False))
    happened = _table(events, "events", _EVENT_SCHEMA).filter(pl.col("game_section").ne_missing("penalty"))
    said = _table(commentary or {}, "commentary", _COMMENTARY_SCHEMA)
    teams = _table(match, "teams", _TEAM_SCHEMA)
    names = teams.select("side", "team_id", "team_name")
    has_xg = shots["xg"].is_not_null().any()
    referee = _table(match, "referees", {"role": pl.String, "first_name": pl.String, "last_name": pl.String}).filter(
        pl.col("role") == "referee"
    )
    header = _one(match, "match_information", _MATCH_COLUMNS).with_columns(
        *(
            pl.lit(
                kicks.filter((pl.col("side") == side) & (pl.col("is_goal") == True)).height if kicks.height else None,
                dtype=pl.Int64,
            ).alias(f"{side}_shootout_goals")
            for side in ("home", "away")
        ),
        *(
            pl.lit(next(iter(teams.filter(pl.col("side") == side)[column]), None), dtype=pl.String).alias(
                f"{side}_{column}"
            )
            for side in ("home", "away")
            for column in ("team_id", "team_name")
        ),
        referee=pl.lit(
            next(
                (" ".join(filter(None, name)) for name in referee.select("first_name", "last_name").iter_rows()), None
            ),
            dtype=pl.String,
        ),
    )
    tables = {
        "match": pl.concat([header, _one(match, "environment", _VENUE_COLUMNS)], how="horizontal"),
        "teams": _teams(teams, shots, happened, has_xg),
        "players": _players(_table(match, "players", _PLAYER_SCHEMA), shots, happened, has_xg),
        "shots": shots.drop("is_shootout"),
        "xg_timeline": _xg_timeline(shots, happened, names.select("side", "team_name"), has_xg),
        "key_moments": _key_moments(happened, said, names),
    }
    return as_tables(tables, return_as_pandas=return_as_pandas)


def mls_match_report(
    match_id: str,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame]:
    """One MLS match as a report: score, team and player totals, shot map, running xG and key moments.

    Three requests: the match, its key events and its text commentary.

    Args:
        match_id: the league's match id, such as ``"MLS-MAT-0009HM"`` (``mls_season_matches`` lists them).
        return_as_pandas: return pandas DataFrames instead of polars.

    Returns:
        A dict of six frames. A penalty shootout is counted in ``match`` only.

        * ``"match"`` -- one row: teams, score, shootout score (null without one), kickoff, stadium, attendance,
          referee. The goals are the feed's own.
        * ``"teams"`` -- one row per team: goals, own goals by the other side included, shots, shots on target
          (saved or scored), shots inside the box, xG with and without penalties, corners, fouls, offsides, cards.
        * ``"players"`` -- one row per player in the squad: when they came on or went off, goals, shots, xG, assists,
          chances created and the xG of those shots, fouls made and won, offsides, cards.
        * ``"shots"`` -- one row per shot with location, xG, shooter and assist, every shot turned to one goal.
        * ``"xg_timeline"`` -- one row per shot or own goal with both teams' running xG and goals after it. An own
          goal's ``side`` is the team it counted for, and it has no xG.
        * ``"key_moments"`` -- goals, missed penalties, disallowed goals, cards and substitutions with the
          commentary's sentence. ``player_name`` came on for ``other_player_name``. An own goal's ``side`` is here
          the scorer's own team.

        xG is null throughout when the feed gives none: it has only been seen for the MLS regular season.

    Raises:
        sportsdataverse.errors.NoESPNDataError: no such match, or one not played yet.
        sportsdataverse.errors.AssetFetchError: a request failed, or the match or its events came back empty.

    Example:
        Quick start::

            from sportsdataverse.soccer.mls import mls_match_report

            report = mls_match_report("MLS-MAT-0009HM")
            print(report["teams"].select("team_name", "goals", "shots", "shots_on_target", "xg"))

        The match in sentences::

            for row in report["key_moments"].iter_rows(named=True):
                print(row["minute"], row["commentary"])

        Pipeline next step (one line)::

            report["players"].sort("xg", descending=True).select("player_name", "shots", "goals", "xg").head()

    Notes:
        * Terms: the `MLS terms of service`_ allow personal, noncommercial use and forbid scraping or harvesting to
          build a database. Call this for the matches you look at; do not loop it over seasons, republish its rows as
          a dataset or use it in a commercial product.
        * A red card is any card whose color holds "red". The captured matches show yellow cards only.

    See Also:
        * `American Soccer Analysis`_ -- season-level MLS xG and goals added (``asa_*``).

    .. _MLS terms of service: https://www.mlssoccer.com/legal/terms-of-service
    .. _American Soccer Analysis: https://www.americansocceranalysis.com/
    """
    match = cast("dict[str, pl.DataFrame]", mls_match(match_id))
    events = cast("dict[str, pl.DataFrame]", mls_match_events(match_id))
    for route, rows in (("match", match["match_information"]), ("key events", events["events"])):
        if rows.is_empty():  # every match that started has a kickoff event
            raise AssetFetchError(f"The MLS {route} answer for {match_id} held no rows, so the match is unknown.")
    return mls_match_report_tables(
        match,
        events,
        cast("dict[str, pl.DataFrame]", mls_match_commentary(match_id)),
        return_as_pandas=return_as_pandas,
    )
