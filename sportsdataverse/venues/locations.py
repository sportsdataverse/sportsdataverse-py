"""Where each team plays each game: site, distance, elevation and clock against home, and rest and travel.

:func:`team_game_locations` puts a league's ESPN schedule on the venue table
(:func:`~sportsdataverse.venues.load_espn_venues`) and returns one row per team and game. It works for
any league whose schedule names ESPN venue ids; :mod:`sportsdataverse.nba.nba_rest_travel` keeps its own
site table and features, because its fitted constants depend on them.

**Where a game was played.** The schedule's ``venue_id``. A game that is not at a neutral site and has no
``venue_id`` is put at the home team's venue (``venue_source`` says ``"home_venue"``); a neutral game with
none stays unplaced. ESPN does not flag every early holiday-tournament game as neutral, so a filled site is
less certain than one the schedule names. A venue missing from the venue table keeps its id, and everything measured from it is
null: a distance is never guessed.

**A team's home** for a season (``home_venue_source`` says which rule applied):

* ``"override"``: the one ``home_venues`` names;
* ``"schedule"``: the venue where it hosted the most non-neutral games (the later one on a tie), when the
  schedule names a venue for at least half of them. ESPN's early seasons name few (1% of the games of the
  women's college 2005 season), and one tournament game must not become a team's home;
* ``"listed"``: the venue ESPN lists for the team. ESPN lists the team's building of today, also in an old
  season, so a team that has moved since is measured from the new one;
* ``"schedule"`` again, when nothing is listed.

Everything here is known before the game starts, except that the home venue is read off the whole season's
schedule passed in.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING, Final

import polars as pl

from sportsdataverse.venues.geo import _haversine_km, _utc_offset_hours
from sportsdataverse.venues.venues_loaders import load_espn_venues

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["team_game_locations"]

#: Schedule rows with one of these statuses were not played, so they set nobody's rest or travel.
NOT_PLAYED: Final = ("STATUS_CANCELED", "STATUS_FORFEIT", "STATUS_POSTPONED")

#: Share of a team's hosted games the schedule must place before its most-used venue is the team's home.
MIN_PLACED: Final = 0.5

#: Output columns of :func:`team_game_locations`.
LOCATIONS_SCHEMA: Final[dict[str, pl.DataType]] = {
    "game_id": pl.Int64(),
    "season": pl.Int64(),
    "season_type": pl.Int64(),
    "game_date": pl.Date(),
    "start_utc": pl.Datetime("us", "UTC"),
    "team_id": pl.Int64(),
    "opponent_id": pl.Int64(),
    "is_home": pl.Boolean(),
    "neutral_site": pl.Boolean(),
    "venue_id": pl.Int64(),
    "venue_source": pl.String(),
    "home_venue_id": pl.Int64(),
    "home_venue_source": pl.String(),
    "dist_from_home_km": pl.Float64(),
    "elev_diff_m": pl.Float64(),
    "tz_shift_from_home": pl.Float64(),
    "prev_game_id": pl.Int64(),
    "rest_days": pl.Int64(),
    "b2b": pl.Boolean(),
    "travel_km": pl.Float64(),
    "tz_shift": pl.Float64(),
}
_REQUIRED: Final = ("game_id", "season", "game_date", "home_id", "away_id", "neutral_site", "venue_id")
_SITE: Final = ("latitude", "longitude", "elevation_m", "tz")


def _schedule(games: pl.DataFrame) -> pl.DataFrame:
    """The played or upcoming games, one row each, typed; optional columns padded with null.

    Raises:
        ValueError: If a required column is missing, or a game id repeats.
    """
    missing = [c for c in _REQUIRED if c not in games.columns]
    if missing:
        raise ValueError(f"games lacks {missing}; pass an ESPN schedule that names each game's venue_id")
    if "status_type_name" in games.columns:
        games = games.filter(~pl.col("status_type_name").is_in(NOT_PLAYED).fill_null(False))
    ids = ("game_id", "season", "season_type", "home_id", "away_id", "venue_id", "home_venue_id", "away_venue_id")
    start = pl.lit(None, pl.String) if "date" not in games.columns else pl.col("date")
    out = games.select(
        *((pl.col(c) if c in games.columns else pl.lit(None)).cast(pl.Int64).alias(c) for c in ids),
        pl.col("game_date").cast(pl.Date)
        if games.schema["game_date"] != pl.String
        else pl.col("game_date").str.to_date(),
        start.str.to_datetime("%Y-%m-%dT%H:%MZ", time_unit="us").dt.replace_time_zone("UTC").alias("start_utc"),
        pl.col("neutral_site").cast(pl.Boolean).fill_null(False),
    )
    if out["game_id"].n_unique() != out.height:
        raise ValueError("games repeats a game_id; pass each game once")
    return out


def _sides(games: pl.DataFrame) -> pl.DataFrame:
    """One row per team and game; ``listed_venue_id`` is the venue ESPN lists for the team."""
    return pl.concat(
        [
            games.select(
                "game_id",
                "season",
                "season_type",
                "game_date",
                "start_utc",
                "neutral_site",
                "venue_id",
                pl.col(f"{side}_id").alias("team_id"),
                pl.col(f"{other}_id").alias("opponent_id"),
                pl.lit(side == "home").alias("is_home"),
                pl.col(f"{side}_venue_id").alias("listed_venue_id"),
            )
            for side, other in (("home", "away"), ("away", "home"))
        ]
    )


def _modal_venue(rows: pl.DataFrame, venue: str) -> pl.DataFrame:
    """Per team and season, the ``venue`` it has most often (then the latest, then the lowest id)."""
    key = ["team_id", "season"]
    return (
        rows.filter(pl.col(venue).is_not_null())
        .group_by(*key, venue)
        .agg(pl.len().alias("n"), pl.col("game_date").max().alias("last"))
        .sort("n", "last", venue, descending=[True, True, False])
        .unique(key, keep="first", maintain_order=True)
        .select(*key, venue)
    )


def _home_venues(sides: pl.DataFrame, override: pl.DataFrame | None) -> pl.DataFrame:
    """``team_id``, ``season``, ``home_venue_id``, ``home_venue_source`` for every team in ``sides``."""
    key = ["team_id", "season"]
    hosted = sides.filter(pl.col("is_home") & ~pl.col("neutral_site"))
    named = pl.DataFrame(schema={"team_id": pl.Int64, "season": pl.Int64, "override": pl.Int64})
    if override is not None:
        named = override.select(
            pl.col("team_id").cast(pl.Int64),
            pl.col("season").cast(pl.Int64),
            pl.col("venue_id").cast(pl.Int64).alias("override"),
        )
    out = (
        sides.select(key)
        .unique()
        .join(_modal_venue(hosted, "venue_id"), on=key, how="left", validate="1:1")
        .join(_modal_venue(sides, "listed_venue_id"), on=key, how="left", validate="1:1")
        .join(
            hosted.group_by(key).agg(pl.col("venue_id").is_not_null().mean().alias("placed")),
            on=key,
            how="left",
            validate="1:1",
        )
        .join(named, on=key, how="left", validate="1:1")
        .with_columns(pl.when(pl.col("placed") >= MIN_PLACED).then("venue_id").alias("schedule"))
    )
    return out.select(
        *key,
        pl.coalesce("override", "schedule", "listed_venue_id", "venue_id").alias("home_venue_id"),
        pl.coalesce(
            *(
                pl.when(pl.col(c).is_not_null()).then(pl.lit(label))
                for c, label in (
                    ("override", "override"),
                    ("schedule", "schedule"),
                    ("listed_venue_id", "listed"),
                    ("venue_id", "schedule"),
                )
            )
        ).alias("home_venue_source"),
    )


def _tz_shift(rows: pl.DataFrame, to: str, frm: str) -> pl.Series:
    """Hours the clock moves from ``frm`` to ``to`` (east is positive), both on the row's ``game_date``."""

    def shift(day: dt.date, a: str | None, b: str | None) -> float | None:
        return None if a is None or b is None else _utc_offset_hours(a, day) - _utc_offset_hours(b, day)

    return pl.Series([shift(d, a, b) for d, a, b in rows.select("game_date", to, frm).iter_rows()], dtype=pl.Float64)


def _placed(sides: pl.DataFrame, site: pl.DataFrame, home_venues: pl.DataFrame | None) -> pl.DataFrame:
    """``sides`` in playing order with the game's venue, the team's home (``h_*``) and both venues' geography."""
    sides = sides.join(_home_venues(sides, home_venues), on=["team_id", "season"], how="left", validate="m:1")
    host = sides.filter(pl.col("is_home")).select("game_id", pl.col("home_venue_id").alias("host_venue_id"))
    at_host = pl.col("venue_id").is_null() & ~pl.col("neutral_site") & pl.col("host_venue_id").is_not_null()
    return (
        sides.join(host, on="game_id", how="left", validate="m:1")
        .with_columns(
            pl.when(at_host).then("host_venue_id").otherwise("venue_id").alias("venue_id"),
            pl.when(at_host)
            .then(pl.lit("home_venue"))
            .when(pl.col("venue_id").is_not_null())
            .then(pl.lit("schedule"))
            .alias("venue_source"),
        )
        .join(site, on="venue_id", how="left", validate="m:1")
        .join(site.rename({c: f"h_{c}" for c in _SITE}), left_on="home_venue_id", right_on="venue_id", how="left")
        .sort("season", "team_id", "game_date", "start_utc", "game_id")
    )


def _rest_and_travel(rows: pl.DataFrame, rest_cap: int | None) -> pl.DataFrame:
    """``rows`` with the previous game, rest, and distance and clock against home and the last stop."""
    over = ["season", "team_id"]
    opener = pl.col("prev_game_id").is_null()
    rows = rows.with_columns(
        pl.col("game_id").shift(1).over(over).alias("prev_game_id"),
        pl.col("game_date").shift(1).over(over).alias("prev_date"),
        *(pl.col(c).shift(1).over(over).alias(f"p_{c}") for c in ("latitude", "longitude", "tz")),
    ).with_columns(
        # only an opener starts from home: an unplaced previous game leaves the trip unknown
        *(pl.when(opener).then(f"h_{c}").otherwise(f"p_{c}").alias(f"p_{c}") for c in ("latitude", "longitude", "tz")),
    )
    # a second game on one day (a doubleheader) has no days off, not minus one
    rest = ((pl.col("game_date") - pl.col("prev_date")).dt.total_days() - 1).clip(lower_bound=0)
    return rows.with_columns(
        (rest if rest_cap is None else rest.clip(upper_bound=rest_cap).fill_null(rest_cap)).alias("rest_days"),
        (rest == 0).fill_null(False).alias("b2b"),
        _haversine_km(*(pl.col(c) for c in ("h_latitude", "h_longitude", "latitude", "longitude"))).alias(
            "dist_from_home_km"
        ),
        (pl.col("elevation_m") - pl.col("h_elevation_m")).alias("elev_diff_m"),
        _haversine_km(*(pl.col(c) for c in ("p_latitude", "p_longitude", "latitude", "longitude"))).alias("travel_km"),
        _tz_shift(rows, "tz", "h_tz").alias("tz_shift_from_home"),
        _tz_shift(rows, "tz", "p_tz").alias("tz_shift"),
    )


def team_game_locations(
    games: pl.DataFrame,
    venues: pl.DataFrame | None = None,
    *,
    home_venues: pl.DataFrame | None = None,
    rest_cap: int | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Site, distance and elevation against home, rest and travel, for each team in each game.

    Rest and travel run over a team's games of a season in date order, every season type passed in: a
    postseason game rests on the last regular-season one. Filter ``games`` first to leave the preseason
    or an exhibition out. Canceled, postponed and forfeited games (``status_type_name``) are dropped.

    Args:
        games: An ESPN schedule, one row per game, with ``game_id``, ``season``, ``game_date``, ``home_id``,
            ``away_id``, ``neutral_site`` and ``venue_id`` (as ``load_nba_schedule``, ``load_wnba_schedule``,
            ``load_mbb_schedule`` and ``load_wbb_schedule`` return). ``season_type``, ``date`` (the UTC start),
            ``home_venue_id``, ``away_venue_id`` and ``status_type_name`` are used when present. Pass whole
            seasons: a missing game changes the next one's rest and travel.
        venues: The venue table; ``None`` loads :func:`~sportsdataverse.venues.load_espn_venues`.
        home_venues: Home venues to use instead of the ones worked out here: ``team_id``, ``season``,
            ``venue_id``, one row per team and season.
        rest_cap: Cap ``rest_days`` here, and give a season opener the cap. ``None`` leaves the days as they
            are, and an opener null.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: Two rows per game, sorted by season, team and date.

        | col_name | type | description |
        |---|---|---|
        | game_id | Int64 | ESPN game id |
        | season | Int64 | Season, as the schedule numbers it |
        | season_type | Int64 | ESPN season type (2 regular season, 3 postseason) |
        | game_date | Date | Game date, as the schedule gives it |
        | start_utc | Datetime | Scheduled start in UTC; null when the schedule has no ``date`` |
        | team_id | Int64 | ESPN team id |
        | opponent_id | Int64 | ESPN team id of the opponent |
        | is_home | Boolean | Whether the team is listed as the home team |
        | neutral_site | Boolean | Whether ESPN calls the site neutral |
        | venue_id | Int64 | ESPN venue id where the game is played; null when no venue id is known |
        | venue_source | String | ``schedule``, or ``home_venue`` when the schedule named no venue |
        | home_venue_id | Int64 | ESPN venue id of the team's home that season |
        | home_venue_source | String | ``override``, ``schedule`` or ``listed`` (see the module docs) |
        | dist_from_home_km | Float64 | Great-circle distance from the team's home venue |
        | elev_diff_m | Float64 | Elevation of the game's venue minus the home venue's, in meters |
        | tz_shift_from_home | Float64 | Hours the clock moves from home to the game (east is positive) |
        | prev_game_id | Int64 | The team's previous game that season; null for its opener |
        | rest_days | Int64 | Days off since the previous game (0 on a back-to-back) |
        | b2b | Boolean | Whether the previous game was the day before (or the same day) |
        | travel_km | Float64 | Great-circle distance from the previous game's venue (an opener: from home) |
        | tz_shift | Float64 | Hours the clock moves from the previous game's venue (an opener: from home) |

    Raises:
        ValueError: If ``games`` lacks a required column or repeats a game.

    Example:
        Quick start::

            import polars as pl

            from sportsdataverse.nba import load_nba_schedule
            from sportsdataverse.venues import team_game_locations

            sites = team_game_locations(load_nba_schedule([2025]))
            print(sites.shape)

        Teams a long way above home on short rest::

            sites.filter((pl.col("elev_diff_m") > 1000) & pl.col("b2b"))
    """
    table = load_espn_venues() if venues is None else venues
    site = table.select(pl.col("venue_id").cast(pl.Int64), *_SITE)
    rows = _rest_and_travel(_placed(_sides(_schedule(games)), site, home_venues), rest_cap)
    out = rows.select(pl.col(c).cast(t) for c, t in LOCATIONS_SCHEMA.items())
    return out.to_pandas(use_pyarrow_extension_array=True) if return_as_pandas else out
