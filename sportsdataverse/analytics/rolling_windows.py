"""Rolling event-count windows: a player's or team's form over its last N events.

One league-agnostic core, :func:`rolling_windows`, over a long *events* frame
(one row per entity x unit x metric x event), and the adapters that build it:
:func:`football_events` from released ``espn_{cfb,nfl}_pbp`` plays,
:func:`shot_events` from released ``{nba,wnba}_stats_shots`` and
:func:`college_shot_events` from released ``espn_{mens,womens}_college_basketball_shots``.

Windows count EVENTS (dropbacks, targets, carries, plays, field-goal attempts),
not games, so a backup's last 100 dropbacks compare fairly with a starter's.
Windows cross season boundaries; a row is labeled with the season its data
runs through.

Example:
    Quick start::

        import polars as pl
        from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
        from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events

        pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
        sched = load_cfb_schedule(2024)
        # ESPN's start_date is a UTC instant; CFB kickoffs run late-night UTC that
        # is still the prior evening on the US East Coast, so convert before taking
        # the date -- otherwise a handful of games land on the wrong calendar day.
        game_dates = sched.select(
            pl.col("game_id").cast(pl.Int64),
            game_date=pl.col("start_date")
            .str.to_datetime(time_zone="UTC")
            .dt.convert_time_zone("America/New_York")
            .dt.date(),
        )
        ev = football_events(pbp, game_dates)
        ev.filter(pl.col("window_unit") == "dropback").head()
"""

from __future__ import annotations

import polars as pl

from sportsdataverse._common.shot_rim import stats_season_type as _stats_season_type
from sportsdataverse._temporal import as_date

__all__ = [
    "COLLEGE_SHOT_COLUMNS",
    "COUNTED_SEASON_TYPES",
    "EVENT_SCHEMA",
    "FOOTBALL_PBP_COLUMNS",
    "OUTPUT_SCHEMA",
    "SHOT_COLUMNS",
    "WINDOWS",
    "college_shot_events",
    "football_events",
    "rolling_windows",
    "shot_events",
]

#: window sizes per unit; a producer may pass its own to :func:`rolling_windows`
WINDOWS: dict[str, tuple[int, ...]] = {
    "dropback": (50, 100, 300),
    "target": (30, 60),
    "carry": (50, 100),
    "play": (150, 300),
    "fga": (50, 200),
    "fg3a": (50, 200),
}

EVENT_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64,
    "entity_type": pl.Utf8,
    "entity_id": pl.Utf8,
    "entity_name": pl.Utf8,
    "team_id": pl.Utf8,
    "window_unit": pl.Utf8,
    "metric": pl.Utf8,
    "game_id": pl.Utf8,
    "event_date": pl.Date,
    "seq": pl.Int64,
    "value": pl.Float64,
}

#: the released pbp columns :func:`football_events` reads (project to these)
FOOTBALL_PBP_COLUMNS: tuple[str, ...] = (
    "season",
    "seasonType",
    "game_id",
    "game_play_number",
    "down",
    "EPA",
    "EPA_success",
    "EPA_scrimmage",
    "pass",
    "rush",
    "target",
    "passer_player_id",
    "passer_player_name",
    "receiver_player_id",
    "receiver_player_name",
    "rusher_player_id",
    "rusher_player_name",
    "pos_team_id",
    "pos_team",
)

#: (unit, entity type, flag column or None for every play, id column, name column)
_FOOTBALL_UNITS = (
    ("dropback", "player", "pass", "passer_player_id", "passer_player_name"),
    ("target", "player", "target", "receiver_player_id", "receiver_player_name"),
    ("carry", "player", "rush", "rusher_player_id", "rusher_player_name"),
    ("play", "team", None, "pos_team_id", "pos_team"),
)
#: ESPN season types that count: regular season (2) and postseason (3)
COUNTED_SEASON_TYPES = (2, 3)
#: stats.nba season types that count: regular season (2) and playoffs (4); play-in (5) and the Cup final (6) do not
_STATS_SEASON_TYPES = ("2", "4")
_ID_DTYPES = (pl.Int64, pl.Int32, pl.UInt32, pl.UInt64, pl.Utf8)


def _as_id(df: pl.DataFrame, col: str) -> pl.Expr:
    """An id column as text; a float id is refused (it would stringify as ``"123.0"``)."""
    if df.schema[col] not in _ID_DTYPES:
        raise TypeError(f"{col} is {df.schema[col]}; ids must be integer or string, never float")
    return pl.col(col).cast(pl.Utf8)


def _require_dates(df: pl.DataFrame) -> None:
    missing = df.filter(pl.col("game_date").is_null())["game_id"].unique()
    if missing.len():
        raise ValueError(f"{missing.len()} game(s) have no game_date: {missing.head(5).to_list()}")


def _require_unique_game_ids(game_dates: pl.DataFrame) -> None:
    dup = game_dates.filter(pl.col("game_id").is_duplicated())["game_id"].unique()
    if dup.len():
        raise ValueError(f"{dup.len()} game_id(s) appear more than once in game_dates: {dup.head(5).to_list()}")


def football_events(pbp: pl.DataFrame, game_dates: pl.DataFrame) -> pl.DataFrame:
    """Dropback / target / carry / team-play events from released ``espn_{cfb,nfl}_pbp`` plays.

    Population: plays from scrimmage on a numbered down (``EPA_scrimmage`` not null,
    ``down`` 1-4) in the regular season or postseason -- the population sdv-db's
    player routes aggregate. ``pass`` includes sacks (a sack is a dropback); CFB has no
    scramble flag, so a scramble is a carry.

    Args:
        pbp: released pbp plays, any number of seasons (project to ``FOOTBALL_PBP_COLUMNS``).
        game_dates: ``game_id`` (int) and ``game_date`` (date) for every game in ``pbp``.

    Returns:
        pl.DataFrame: one row per event x metric (``epa``, ``success_rate``), ``EVENT_SCHEMA``.

    Raises:
        TypeError: an id column is float.
        ValueError: a play's game has no ``game_date``, or ``game_dates`` has a
            duplicate ``game_id``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
            from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events

            pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
            sched = load_cfb_schedule(2024)
            game_dates = sched.select(
                pl.col("game_id").cast(pl.Int64),
                game_date=pl.col("start_date")
                .str.to_datetime(time_zone="UTC")
                .dt.convert_time_zone("America/New_York")
                .dt.date(),
            )
            ev = football_events(pbp, game_dates)
            ev.filter(pl.col("window_unit") == "dropback").head()

        Pipeline next step (one line)::

            ev.group_by("entity_id", "season").agg(pl.col("value").mean())

        See Also:
            * `nflfastR`_ -- source EPA/success convention this population mirrors.
            * `cfbfastR`_ -- CFB pbp this adapter reads.

        .. _nflfastR: https://www.nflfastr.com
        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    _require_unique_game_ids(game_dates)
    if pbp.height == 0:
        return pl.DataFrame(schema=EVENT_SCHEMA)
    dates = game_dates.select(pl.col("game_id").cast(pl.Int64), as_date(pl.col("game_date")))
    keep = pl.col("EPA_scrimmage").is_not_null() & pl.col("down").is_between(1, 4) & pl.col("EPA").is_not_null()
    if "seasonType" in pbp.columns:
        keep = keep & pl.col("seasonType").cast(pl.Int64, strict=False).is_in(COUNTED_SEASON_TYPES)
    plays = pbp.filter(keep).with_columns(pl.col("game_id").cast(pl.Int64))
    assert plays.schema["game_id"] == dates.schema["game_id"]
    plays = plays.join(dates, on="game_id", how="left")
    _require_dates(plays)
    index = [
        "season",
        "entity_type",
        "entity_id",
        "entity_name",
        "team_id",
        "window_unit",
        "game_id",
        "event_date",
        "seq",
    ]
    frames = []
    for unit, etype, flag, id_col, name_col in _FOOTBALL_UNITS:
        sel = plays if flag is None else plays.filter(pl.col(flag) == True)  # noqa: E712
        sel = sel.filter(pl.col(id_col).is_not_null())
        if etype == "player":
            # ESPN's play text sometimes can't be attributed to an individual; the
            # parser records that as name "TEAM" with a synthetic negative id -- not
            # a real player, so it doesn't belong in a player's event window.
            sel = sel.filter(pl.col(name_col) != "TEAM")
        frames.append(
            sel.select(
                pl.col("season").cast(pl.Int64),
                pl.lit(etype).alias("entity_type"),
                _as_id(sel, id_col).alias("entity_id"),
                pl.col(name_col).cast(pl.Utf8).alias("entity_name"),
                _as_id(sel, "pos_team_id").alias("team_id"),
                pl.lit(unit).alias("window_unit"),
                pl.col("game_id").cast(pl.Utf8),
                pl.col("game_date").alias("event_date"),
                pl.col("game_play_number").cast(pl.Int64).alias("seq"),
                pl.col("EPA").cast(pl.Float64).alias("epa"),
                pl.col("EPA_success").cast(pl.Float64).alias("success_rate"),
            ).unpivot(on=["epa", "success_rate"], index=index, variable_name="metric", value_name="value")
        )
    return pl.concat(frames).select(list(EVENT_SCHEMA)).cast(EVENT_SCHEMA)


#: the released ``{nba,wnba}_stats_shots`` columns :func:`shot_events` reads (project to these)
SHOT_COLUMNS: tuple[str, ...] = (
    "game_id",
    "season",
    "season_type_id",
    "period",
    "clock",
    "team_id",
    "person_id",
    "player_name",
    "shot_result",
    "shot_value",
)


def _clock_seconds(clock: pl.Expr) -> pl.Expr:
    """``"PT11M28.00S"`` -> 688.0, the time LEFT in the period."""
    return clock.str.extract(r"PT(\d+)M", 1).cast(pl.Float64) * 60 + clock.str.extract(r"M([\d.]+)S", 1).cast(
        pl.Float64
    )


def shot_events(shots: pl.DataFrame, game_dates: pl.DataFrame) -> pl.DataFrame:
    """Field-goal-attempt events from released ``{nba,wnba}_stats_shots``.

    Population: regular-season (``season_type_id`` ``"2"``) and playoff (``"4"``) shots,
    the population :func:`sportsdataverse.analytics.metric_curves.shot_attempts` keeps; play-in
    and NBA Cup final games do not count. Every attempt is an ``fga`` event (metric
    ``fg_pct``); a three-point attempt is also an ``fg3a`` event (metric ``fg3_pct``).
    ``value`` is 1.0 for a make, 0.0 for a miss. ``seq`` orders a game's shots by
    period, then game clock running down, then the provider's row order.

    Args:
        shots: released shots, any number of seasons (project to ``SHOT_COLUMNS``; the WNBA files lack
            ``season_type_id``, which is then read from ``game_id``). ``season`` is the asset's key: the ENDING year for the NBA, the calendar
            year for the WNBA.
        game_dates: ``game_id`` (text, ``"0022400007"``) and ``game_date`` (date) for
            every game in ``shots``.

    Returns:
        pl.DataFrame: one row per attempt x unit, ``EVENT_SCHEMA``. ``entity_id`` is the
        stats.nba / stats.wnba ``person_id``, not an ESPN id; ``entity_name`` is the
        provider's name, which is the family name only (``"Curry"``).

    Raises:
        TypeError: ``person_id`` or ``team_id`` is float.
        ValueError: a shot's game has no ``game_date``, or ``game_dates`` has a
            duplicate ``game_id``.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.nba import load_nba_stats_schedules, load_nba_stats_shots
            from sportsdataverse.analytics.rolling_windows import SHOT_COLUMNS, rolling_windows, shot_events

            shots = load_nba_stats_shots([2024, 2025]).select(SHOT_COLUMNS)
            sched = load_nba_stats_schedules([2024, 2025])
            game_dates = sched.select("game_id", pl.col("game_date").str.slice(0, 10).str.to_date())
            ev = shot_events(shots, game_dates.unique("game_id"))
            rw = rolling_windows(ev, 2025)

        Pipeline next step (one line)::

            rw.filter((pl.col("window_unit") == "fg3a") & pl.col("qualified")).sort("delta_prev_rank")

        See Also:
            * `hoopR`_ -- the stats.nba shot chart loaders this reads.

        .. _hoopR: https://hoopR.sportsdataverse.org
    """
    _require_unique_game_ids(game_dates)
    if shots.height == 0:
        return pl.DataFrame(schema=EVENT_SCHEMA)
    dates = game_dates.select(pl.col("game_id").cast(pl.Utf8), as_date(pl.col("game_date")))
    # the row index is the provider's action order: take it BEFORE the join, which may reorder
    s = (
        shots.filter(_stats_season_type(shots.columns).is_in(_STATS_SEASON_TYPES))
        .with_row_index("_ri")
        .with_columns(pl.col("game_id").cast(pl.Utf8))
    )
    assert s.schema["game_id"] == dates.schema["game_id"]
    s = s.join(dates, on="game_id", how="left")
    _require_dates(s)
    s = (
        s.with_columns(_clock=_clock_seconds(pl.col("clock")))
        .sort(["game_id", "period", "_clock", "_ri"], descending=[False, False, True, False], nulls_last=True)
        .with_columns(seq=pl.int_range(pl.len()).over("game_id").cast(pl.Int64))
    )
    cols = [
        pl.col("season").cast(pl.Int64),
        pl.lit("player").alias("entity_type"),
        _as_id(s, "person_id").alias("entity_id"),
        pl.col("player_name").cast(pl.Utf8).alias("entity_name"),
        _as_id(s, "team_id").alias("team_id"),
    ]
    tail = [
        pl.col("game_id"),
        pl.col("game_date").alias("event_date"),
        pl.col("seq"),
        (pl.col("shot_result") == "Made").cast(pl.Float64).alias("value"),
    ]
    fga = s.select(*cols, pl.lit("fga").alias("window_unit"), pl.lit("fg_pct").alias("metric"), *tail)
    fg3a = s.filter(pl.col("shot_value") == 3).select(
        *cols, pl.lit("fg3a").alias("window_unit"), pl.lit("fg3_pct").alias("metric"), *tail
    )
    return pl.concat([fga, fg3a]).select(list(EVENT_SCHEMA)).cast(EVENT_SCHEMA)


#: the ``load_{mbb,wbb}_shots`` columns :func:`college_shot_events` reads (project to these)
COLLEGE_SHOT_COLUMNS: tuple[str, ...] = (
    "game_id",
    "season",
    "period_number",
    "clock_display_value",
    "team_id",
    "athlete_id_1",
    "athlete_name_1",
    "type_id",
    "type_text",
    "scoring_play",
    "score_value",
)
#: ESPN's college field-goal play types; ``Shot`` and ``Not Available`` are its untyped shots
_COLLEGE_FIELD_GOAL = r"(?i)jump ?shot|lay ?up|dunk|tip ?shot|three point|^shot$|^not available$"
#: one play as ESPN logs it: a second row with all of these equal is a repeat
_COLLEGE_PLAY_KEY = [
    "game_id",
    "period_number",
    "clock_display_value",
    "team_id",
    "athlete_id_1",
    "type_id",
    "scoring_play",
    "score_value",
]
#: Repeats are dropped only in a game where at least this share of its field goals are repeats. ESPN logged
#: whole games twice (mostly 2014-15). Elsewhere two equal rows are usually two real tip attempts in the same
#: second. Measured against the box score's field-goal attempts per team-game, mean absolute error: men 2015
#: 1.446 raw, 0.132 with this rule; women 2015 1.904 and 0.101; men 2024 unchanged. Dropping every repeat in
#: every game is worse than this rule in ordinary seasons.
_REPEAT_GAME_SHARE = 0.05


def _college_field_goals(shots: pl.DataFrame) -> pl.DataFrame:
    """The field-goal attempts of ``load_{mbb,wbb}_shots`` rows, in play order, without the double-logged games."""
    kind = pl.col("type_text").fill_null("")
    # an untyped one-point row is a free throw
    free_throw = (kind.str.to_lowercase() == "not available") & (pl.col("score_value").fill_null(0) == 1)
    return (
        shots.with_row_index("_ri")
        .filter(kind.str.contains(_COLLEGE_FIELD_GOAL) & (free_throw == False))
        .with_columns(_repeat=pl.col("_ri").rank("ordinal").over(_COLLEGE_PLAY_KEY) > 1)
        .filter((pl.col("_repeat") == False) | (pl.col("_repeat").mean().over("game_id") < _REPEAT_GAME_SHARE))
        .sort("_ri")
    )


def college_shot_events(shots: pl.DataFrame, schedule: pl.DataFrame) -> pl.DataFrame:
    """Field-goal-attempt events from released ESPN men's / women's college shots.

    The college twin of :func:`shot_events`: every attempt is an ``fga`` event (metric ``fg_pct``) and a
    three-point attempt is also an ``fg3a`` event (metric ``fg3_pct``); ``value`` is 1.0 for a make, 0.0
    for a miss. ESPN is the source because its athlete ids follow a player across seasons and schools;
    the stats.ncaa.org ids change every season.

    Counted: regular-season and postseason games (ESPN season types 2 and 3), shooters with an id who
    play for a Division I team that season
    (:func:`sportsdataverse.mbb.mbb_college_season.college_teams`). A three is a play worth 3 points or typed
    as one, since ESPN left the value 0 on misses before 2014. Games ESPN logged twice, mostly in 2014-15, are
    counted once. ``seq`` is the release's row order, which is the play order.

    Args:
        shots: ``load_{mbb,wbb}_shots`` rows, any number of seasons (project to ``COLLEGE_SHOT_COLUMNS``).
        schedule: ``load_{mbb,wbb}_schedule`` rows covering every game in ``shots``.

    Returns:
        pl.DataFrame: one row per attempt x unit, ``EVENT_SCHEMA``. ``season`` is the END year,
        ``entity_id`` the ESPN athlete id and ``entity_name`` ESPN's name, which it leaves null on
        about a quarter of women's shots from 2004 to 2013.

    Raises:
        TypeError: ``athlete_id_1`` or ``team_id`` is float.
        ValueError: a shot's game is not in ``schedule``, or ``schedule`` repeats a ``game_id``.

    Example:
        Quick start::

            from sportsdataverse.mbb import load_mbb_schedule, load_mbb_shots
            from sportsdataverse.analytics.rolling_windows import college_shot_events, rolling_windows

            ev = college_shot_events(load_mbb_shots([2025, 2026]), load_mbb_schedule([2025, 2026]))
            rw = rolling_windows(ev, 2026)

        Pipeline next step (one line)::

            rw.filter((pl.col("window_unit") == "fg3a") & pl.col("qualified")).sort("delta_prev_rank")

        See Also:
            * :func:`shot_events` -- the NBA and WNBA adapter.
            * `hoopR`_ -- men's college data in R.
            * `wehoop`_ -- women's college data in R.

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    from sportsdataverse.mbb.mbb_college_season import _division_one_ids

    _require_unique_game_ids(schedule)
    if shots.height == 0:
        return pl.DataFrame(schema=EVENT_SCHEMA)
    ids = [_as_id(shots, c).cast(pl.Int64) for c in ("athlete_id_1", "team_id")]
    s = _college_field_goals(shots.with_columns(pl.col("game_id", "season").cast(pl.Int64), *ids))
    games = schedule.select(
        pl.col("game_id").cast(pl.Int64), as_date(pl.col("game_date")), pl.col("season_type").cast(pl.Int64)
    )
    assert s.schema["game_id"] == games.schema["game_id"]
    s = s.join(games, on="game_id", how="left", validate="m:1")
    _require_dates(s)
    s = (
        s.filter(pl.col("season_type").is_in(COUNTED_SEASON_TYPES) & pl.col("athlete_id_1").is_not_null())
        .join(_division_one_ids(schedule), on=["season", "team_id"], how="semi")
        .sort("game_id", "_ri")
        .with_columns(seq=pl.int_range(pl.len()).over("game_id").cast(pl.Int64))
    )
    three = (pl.col("score_value").fill_null(0) == 3) | pl.col("type_text").str.contains("(?i)three")
    cols = [
        pl.col("season"),
        pl.lit("player").alias("entity_type"),
        pl.col("athlete_id_1").cast(pl.Utf8).alias("entity_id"),
        pl.col("athlete_name_1").alias("entity_name"),
        pl.col("team_id").cast(pl.Utf8),
    ]
    tail = [
        pl.col("game_id").cast(pl.Utf8),
        pl.col("game_date").alias("event_date"),
        pl.col("seq"),
        pl.col("scoring_play").cast(pl.Float64).alias("value"),
    ]
    fga = s.select(*cols, pl.lit("fga").alias("window_unit"), pl.lit("fg_pct").alias("metric"), *tail)
    fg3a = s.filter(three).select(*cols, pl.lit("fg3a").alias("window_unit"), pl.lit("fg3_pct").alias("metric"), *tail)
    return pl.concat([fga, fg3a]).select(list(EVENT_SCHEMA)).cast(EVENT_SCHEMA)


OUTPUT_SCHEMA: dict[str, pl.DataType] = {
    "season": pl.Int64,
    "entity_type": pl.Utf8,
    "entity_id": pl.Utf8,
    "entity_name": pl.Utf8,
    "team_id": pl.Utf8,
    "metric": pl.Utf8,
    "window_unit": pl.Utf8,
    "window_n": pl.Int64,
    "cur": pl.Float64,
    "prev": pl.Float64,
    "season_start": pl.Float64,
    "career_baseline": pl.Float64,
    "delta_prev": pl.Float64,
    "delta_season": pl.Float64,
    "delta_career": pl.Float64,
    "delta_prev_rank": pl.Int64,
    "n": pl.Int64,
    "qualified": pl.Boolean,
    "last_event_date": pl.Date,
    "as_of_date": pl.Date,
}
_KEY = ["entity_type", "entity_id", "window_unit", "metric"]
_RANK_GROUP = ["entity_type", "window_unit", "window_n", "metric"]


def _window(ev: pl.DataFrame, size: int) -> pl.DataFrame:
    """One window size over events already indexed from the end (``_r``) and season start (``_r0``)."""
    r, r0, v = pl.col("_r"), pl.col("_r0"), pl.col("value")
    in_cur = r < size
    in_prev = (r >= size) & (r < 2 * size)
    in_start = (r0 >= 0) & (r0 < size)
    before = r >= size
    return (
        ev.group_by(_KEY)
        .agg(
            entity_name=pl.col("entity_name").filter(r == 0).first(),
            team_id=pl.col("team_id").filter(r == 0).first(),
            last_event_date=pl.col("event_date").filter(r == 0).first(),
            cur=v.filter(in_cur).mean(),
            n=in_cur.sum(),
            prev=pl.when(in_prev.sum() == size).then(v.filter(in_prev).mean()),
            season_start=pl.when(in_start.sum() == size).then(v.filter(in_start).mean()),
            career_baseline=pl.when(before.sum() >= size).then(v.filter(before).mean()),
        )
        .with_columns(window_n=pl.lit(size, dtype=pl.Int64))
    )


def _index_active_history(ev: pl.DataFrame, season: int) -> pl.DataFrame:
    """Index each active group from its latest event and from the prior season boundary."""
    # ponytail: whole history in memory. Measured on real CFB data: ~1.5 GB peak
    # RSS for 4 seasons / 2.2M events, scaling roughly linearly with event count,
    # so a full 2004-2026 CFB history (~23 seasons) is roughly 5-7 GB. Pre-filter
    # to the season's active entities first if a runner OOMs.
    return (
        ev.sort([*_KEY, "event_date", "game_id", "seq"], maintain_order=True)
        .with_columns(
            _i=pl.int_range(pl.len()).over(_KEY),
            _n=pl.len().over(_KEY),
            _prior=(pl.col("season") < season).sum().over(_KEY),
            _in=(pl.col("season") == season).any().over(_KEY),
        )
        .filter(pl.col("_in"))
        .with_columns(
            _r=pl.col("_n") - 1 - pl.col("_i"),  # 0 = the latest event
            _r0=pl.col("_prior") - 1 - pl.col("_i"),  # 0 = the last event before the season
        )
    )


def rolling_windows(
    events: pl.DataFrame, season: int, windows: dict[str, tuple[int, ...]] | None = None
) -> pl.DataFrame:
    """Rolling-window form for every entity with an event in ``season``.

    Args:
        events: an ``EVENT_SCHEMA`` frame covering every season up to ``season``
            (the career history the baselines read).
        season: the season the rows describe; later seasons in ``events`` are ignored.
        windows: ``{window_unit: (sizes...)}``; defaults to :data:`WINDOWS`.

    Returns:
        pl.DataFrame: one row per (entity, unit, metric, window size), ``OUTPUT_SCHEMA``.
        Null / NaN event values are dropped before any window is computed. Columns:

        * ``cur``: the mean of the entity's last ``window_n`` events through ``season``.
        * ``prev``: the mean of the ``window_n`` events immediately before ``cur``'s
          window; null unless a full window of earlier history exists.
        * ``season_start``: the mean of the ``window_n`` events immediately before
          season ``season`` started -- i.e. the entity's form entering the season,
          not counting any event actually played in ``season``.
        * ``career_baseline``: the mean of every event before ``cur``'s window,
          including earlier events within ``season`` itself; null unless at least
          one full window of history precedes it.
        * ``qualified``: ``True`` iff ``n == window_n`` -- the window is fully
          populated (not padded by a short career). Consumers building a "hottest"
          list should filter on this first.
        * ``team_id`` / ``entity_name``: taken from the entity's single latest event
          through ``season``, so a player who changed teams mid-season is labeled
          with their current team.
        * ``delta_prev_rank``: 1 = biggest riser, ties share the lowest rank; null
          unless ``qualified`` and ``prev`` exists.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
            from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events, rolling_windows

            pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
            sched = load_cfb_schedule(2024)
            game_dates = sched.select(
                pl.col("game_id").cast(pl.Int64),
                game_date=pl.col("start_date")
                .str.to_datetime(time_zone="UTC")
                .dt.convert_time_zone("America/New_York")
                .dt.date(),
            )
            ev = football_events(pbp, game_dates)
            rw = rolling_windows(ev, 2024)
            rw.filter(pl.col("window_unit") == "dropback").head()

        Pipeline next step (one line)::

            rw.filter(pl.col("qualified") & (pl.col("delta_prev_rank") == 1)).select(
                "entity_name", "window_unit", "window_n"
            )
    """
    windows = WINDOWS if windows is None else windows
    ev = events.filter((pl.col("season") <= season) & pl.col("value").is_not_null() & pl.col("value").is_not_nan())
    current = ev.filter(pl.col("season") == season)
    if current.height == 0:
        return pl.DataFrame(schema=OUTPUT_SCHEMA)
    as_of = current["event_date"].max()
    by_unit = _index_active_history(ev, season).partition_by("window_unit", as_dict=True)
    parts = [_window(by_unit[(unit,)], size) for unit, sizes in windows.items() for size in sizes if (unit,) in by_unit]
    if not parts:
        return pl.DataFrame(schema=OUTPUT_SCHEMA)
    # ranking (and rank-eligibility) reads a fully-qualified window with a full
    # prior window to diff against; `qualified` alone (see OUTPUT_SCHEMA) is a
    # weaker, output-facing condition that doesn't require `prev`.
    ranked = (pl.col("n") == pl.col("window_n")) & pl.col("prev").is_not_null()
    out = (
        pl.concat(parts)
        .with_columns(
            season=pl.lit(season, dtype=pl.Int64),
            # round before ranking: two entities whose deltas are "really" equal can
            # still differ at ~1e-16 from IEEE 754 subtraction (e.g. 0.6 - 0.4 vs.
            # 0.5 - 0.3), which would otherwise split a tie into adjacent ranks.
            delta_prev=(pl.col("cur") - pl.col("prev")).round(12),
            delta_season=(pl.col("cur") - pl.col("season_start")).round(12),
            delta_career=(pl.col("cur") - pl.col("career_baseline")).round(12),
            qualified=pl.col("n") == pl.col("window_n"),
            as_of_date=pl.lit(as_of, dtype=pl.Date),
        )
        .with_columns(
            delta_prev_rank=pl.when(ranked).then(
                pl.when(ranked).then(pl.col("delta_prev")).rank(method="min", descending=True).over(_RANK_GROUP)
            )
        )
    )
    return (
        out.select(list(OUTPUT_SCHEMA))
        .cast(OUTPUT_SCHEMA)
        .sort(["window_unit", "window_n", "metric", "entity_type", "entity_id"])
    )
