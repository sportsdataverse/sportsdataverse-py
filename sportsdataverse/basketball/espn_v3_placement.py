"""In-tick placement of ESPN NBA / WNBA play-by-play from the stats.nba.com v3 event order.

ESPN's ``plays`` array is clock-ordered, but inside one clock tick it follows ESPN's typing order
(``sequenceNumber``), which puts and-one baskets after their free throw and putback rebounds after their
basket. stats.nba.com's v3 play-by-play places the same events by ``actionId``, the order
:func:`sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload` publishes (with its named repairs
``sub_before_last_ft``, ``putback_reb_before_make``, ``reb_after_its_miss``, ``replay_at_typed_position``,
``period_row_at_typed_position``, ``ft_in_typed_order``, ``ft_in_trip_order`` and ``own_sub_after_own_events``).
:func:`place_espn_by_v3` takes each ESPN row's in-tick position from the v3 action it aligns to:

* **Game.** An ESPN game maps to its v3 game through the schedule crosswalk (``espn_game_id`` to
  ``nba_game_id`` / ``wnba_game_id``).
* **Alignment.** An ESPN row aligns to a v3 action of the same event class (free throw, rebound, made
  field goal, missed field goal, turnover, violation, foul, jump ball, substitution, timeout, period
  marker, replay, ejection) in the same period, at most 1.5 s apart on the clock, whose ``actionNumber``
  is within 3 of the row's ``sequence_number``. A free throw's class carries its place in the trip
  (ESPN ``Free Throw - 1 of 2`` and v3 ``Free Throw 1 of 2`` are both ``ft:1:2``), with flagrant trips
  (``ft:flagrant:1:2``) and technicals (``ft:technical``) apart, so free throw 1 of 2 never takes 2 of 2's
  action. The smallest number offset wins, then the earlier ESPN row, and every v3 action aligns at most
  one ESPN row of a game (in 2013-2017 the two sides number some same-tick pairs in opposite orders, so the
  number alone mis-pairs a putback's rebound with its layup). v3 actions of a type outside these classes
  are never aligned: the blank-typed steal / block halves (below) and, from 2025-26, the ``Heave`` actions
  (1,199 in NBA 2025-26), whose ESPN missed shot stays unaligned and keeps the key of the aligned row
  before it.
* **Players.** A second pass drops the candidates on shots, free throws, rebounds, fouls and violations
  whose v3 ``person_id`` is not the person the ESPN ``athlete_id_1`` matched most often in the first pass,
  and the substitution candidates whose v3 ``person_id`` (the player going out) is not the person ESPN's
  player going out (``athlete_id_2``) maps to, then aligns again: two same-class actions a second apart (a
  miss, then a tip-in miss) can otherwise trade v3 actions, and a run of substitutions the two sides number
  with a constant shift would trade players. Either check applies only when both sides are known: an
  unmapped athlete or a null ``person_id`` keeps the candidate. An athlete tied between two persons is left
  unmapped, and a person is mapped to one athlete only: of the athletes whose own best match he is, the one
  matched to him most often, and none on a tie. It changes only the order inside a placed game, never which
  games are placed (the gate reads the first pass).
* **Steals and blocks.** v3 files a steal or a block as a second, blank-typed action that shares the
  turnover's / missed shot's ``actionNumber``. The halves get no event class, so an ESPN turnover or missed
  shot aligns to the typed action itself and takes that action's position in the v3 order. That equals
  reading the group's lowest ``actionId``: in the NBA 2013, 2015 and 2026 and WNBA 2016, 2020 and 2025 releases
  (125,758 such groups) the typed action is always the group's lowest ``actionId``. ESPN files the steal or block
  inside its turnover / shot row, so no ESPN row needs the blank half.
* **Placement.** Inside each tick (a run of equal ``(period_number, clock_display_value)`` in array
  order) the rows sort by the aligned action's position in the v3 event order. An unaligned row keeps
  the key of the aligned row before it in the tick (rows before the tick's first aligned row stay at
  its front). A coach's challenge request that v3 files after its own ruling, or after the free throws
  that follow it in ESPN's list, goes just before them when ESPN lists it before them. A tick with no aligned row gets the
  named repairs R1 / R2 instead. No row leaves its tick,
  and none is added or dropped.
* **Gate.** A game is placed only when at least 95% of its rows align in the first pass, and only from the
  2013 season (2012-13 NBA; the frame's ``season``, else the season the v3 game id encodes): before it ESPN's
  numbers do not correspond to v3's (10-28% of rows align in NBA 2008 and 2012 and WNBA 2012, against 99.5%
  from 2013). Every other game falls back to the named repairs R1 / R2
  (:func:`sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`).
"""

from __future__ import annotations

import warnings
from collections import OrderedDict
from collections.abc import Callable, Iterable

import polars as pl

from sportsdataverse.errors import V3PlacementWarning
from sportsdataverse.basketball.espn_order_repairs import (
    _GAME,
    ORDER_COLUMNS,
    SOURCE_SCORES_KEPT,
    SOURCE_V3,
    _array_order,
    _col,
    _detect,
    _flags,
    _game_filter,
    _reorder,
    _rescore,
    _sort_keys,
    _source_order,
)

__all__ = ["place_espn_by_v3"]

#: First ESPN ``season`` (the END year: 2013 is NBA 2012-13) whose ``sequence_number`` corresponds to v3.
FIRST_V3_SEASON = 2013
#: Share of a game's ESPN rows that must align before the game is placed.
MIN_ALIGNED_SHARE = 0.95
#: Largest ``|actionNumber - sequence_number|`` an alignment accepts.
MAX_NUMBER_OFFSET = 3
#: Largest clock gap (seconds) an alignment accepts: ESPN 2013-2017 clocks run up to 1 s off v3's.
MAX_CLOCK_GAP = 1.5

#: ESPN's type for a coach's challenge request, and those for its ruling. ``"Coach's Challenge (replaycenter)"`` is
#: neither: v3 can file it ahead of the foul the challenge is about (NBA 401585658).
_CHALLENGE_REQUEST = r"(?i)^challenge$"
_CHALLENGE_RULING = r"(?i)coach'?s challenge \((supported|overturned|stands)"
#: Sorts after every ``__v3_rank``.
_NO_RANK = 2**62

#: The v3 provenance columns :func:`place_espn_by_v3` appends after the order columns.
V3_COLUMNS: dict[str, pl.DataType] = {"v3_game_id": pl.String(), "v3_action_number": pl.Int64()}
#: Every column :func:`place_espn_by_v3` appends, in order, with their dtypes.
PLACEMENT_COLUMNS: dict[str, pl.DataType] = {**ORDER_COLUMNS, **V3_COLUMNS}

#: v3 ``actionType`` to event class. The blank-typed halves v3 splits off a steal or a block (they share the
#: turnover's / missed shot's ``actionNumber``) get no class, so no ESPN row aligns to them.
_V3_CLASS = {
    "Free Throw": "ft",
    "Rebound": "reb",
    "Made Shot": "fgm",
    "Missed Shot": "miss",
    "Turnover": "tov",
    "Violation": "violation",
    "Foul": "foul",
    "Jump Ball": "jump_ball",
    "Substitution": "sub",
    "Timeout": "timeout",
    "period": "period",
    "Instant Replay": "replay",
    "Ejection": "ejection",
}
#: Event classes whose ESPN ``athlete_id_1`` and v3 ``person_id`` name the same player, so :func:`_align` checks them
#: against the game's player map. Not a substitution (checked on ``athlete_id_2`` instead, see :data:`_SUB_CLASS`) or a
#: jump ball (each side names a different player), nor a turnover: in some seasons (WNBA 2016) ESPN lists the
#: stealer first on a turnover with a steal.
_PLAYER_CLASSES = ("ft", "fgm", "miss", "reb", "foul", "violation")
#: The substitution class. ESPN ``"X enters the game for Y"`` carries X (going in) in ``athlete_id_1`` and Y (going
#: out) in ``athlete_id_2``; v3 ``"SUB: X FOR Y"`` carries Y in ``person_id``. So :func:`_align` checks a substitution's
#: ``athlete_id_2`` against the game's player map.
_SUB_CLASS = "sub"
#: v3 release columns the placement reads.
_V3_READ = (
    "game_id",
    "action_number",
    "action_id",
    "period",
    "clock",
    "seconds_remaining",
    "action_type",
    "event_type",
    "sub_type",
    "person_id",
    "description",
)
#: v3 release columns read when present: the posted score the score-confirmed ``_event_order`` repairs need, and
#: ``team_id`` (0 on a team row), which ``reb_after_its_miss`` needs to tell a player's rebound from a team's and
#: ``own_sub_after_own_events`` to match teammates, and ``player_name``, which ``own_sub_after_own_events`` needs to
#: see a player come back on or the entering player act in the same tick.
_V3_OPTIONAL = ("score_home", "score_away", "team_id", "player_name")
_V3_LOADERS = {
    "nba": ("sportsdataverse.nba.nba_loaders", "load_nba_stats_pbp", "load_nba_schedule_crosswalk", 1),
    "wnba": ("sportsdataverse.wnba.wnba_loaders", "load_wnba_stats_pbp", "load_wnba_schedule_crosswalk", 0),
}


def _ft_class(text: pl.Expr) -> pl.Expr:
    """A free throw's event class from its ESPN ``type_text`` or v3 ``sub_type``: ``ft:technical`` for a
    technical, ``ft:flagrant:<n>:<m>`` for free throw n of m of a flagrant trip, ``ft:<n>:<m>`` for any other
    (a clear-path trip included: WNBA 2016 ESPN does not label one), ``ft`` when the text names no n of m.

    ESPN writes ``Free Throw - 1 of 2`` (``Free Throw 1 of 2`` in WNBA 2016), ``Free Throw - Flagrant 1 of 2``,
    ``Free Throw - Technical``, ``Free_Throw_Clear_Path_1_of_2`` (WNBA 2013-2018); v3 ``Free Throw 1 of 2``, ``Free Throw Flagrant 1 of 2``, ``Free Throw Technical``
    (in NBA 2013, 2015 and 2026 and WNBA 2016, 2020 and 2025).
    """
    text = text.fill_null("")
    n_of_m = pl.concat_str(
        text.str.extract(r"(\d+)[ _]of[ _]\d+", 1), text.str.extract(r"\d+[ _]of[ _](\d+)", 1), separator=":"
    )
    trip = pl.when(text.str.contains(r"(?i)flagrant")).then(pl.lit("ft:flagrant:")).otherwise(pl.lit("ft:"))
    return (
        pl.when(text.str.contains(r"(?i)technical"))
        .then(pl.lit("ft:technical"))
        .when(n_of_m.is_null())
        .then(pl.lit("ft"))
        .otherwise(pl.concat_str(trip, n_of_m))
    )


def _base_class(cls: pl.Expr) -> pl.Expr:
    """The event class without a free throw's trip detail (``ft:1:2`` -> ``ft``)."""
    return cls.str.split(":").list.first()


def _espn_class(df: pl.DataFrame) -> pl.Expr:
    """Each ESPN row's event class (first match wins), on the vocabulary of :data:`_V3_CLASS` (a free throw's
    from :func:`_ft_class`)."""
    tt = _col(df, "type_text", pl.String()).fill_null("")
    out = pl.when(tt.str.contains(r"(?i)free[ _]?throw")).then(_ft_class(tt))
    out = out.when(tt.str.contains(r"(?i)rebound")).then(pl.lit("reb"))
    out = out.when(_col(df, "scoring_play", pl.Boolean()) == True).then(pl.lit("fgm"))
    out = out.when(_col(df, "shooting_play", pl.Boolean()) == True).then(pl.lit("miss"))
    for cls, pattern in (
        ("tov", r"(?i)turnover|traveling"),
        ("violation", r"(?i)violation|kicked ball|goaltending|delay of game|^lane$"),
        ("foul", r"(?i)foul|charge|block|take|technical|flagrant"),
        ("jump_ball", r"(?i)jump ?ball"),
        ("sub", r"(?i)substitution"),
        # a coach's challenge request ("Challenge") is the timeout v3 files it as ("Timeout: Coach Challenge");
        # its ruling ("Coach's Challenge (Overturned)") is v3's Instant Replay
        ("timeout", rf"(?i)time ?out|{_CHALLENGE_REQUEST}"),
        ("period", r"(?i)(end|start) (of )?(period|game|quarter)"),
        ("replay", r"(?i)replay|challenge|review"),
        ("ejection", r"(?i)^ejection"),
    ):
        out = out.when(tt.str.contains(pattern)).then(pl.lit(cls))
    return out.otherwise(pl.lit("other"))


def _clock_seconds(clock: pl.Expr) -> pl.Expr:
    """Seconds left in the period from an ESPN clock display ("11:40", "0:54.0", "6.3")."""
    minutes = clock.str.extract(r"^(\d+):", 1).cast(pl.Float64)
    seconds = clock.str.extract(r"([\d.]+)$", 1).cast(pl.Float64, strict=False)
    return pl.when(clock.str.contains(":")).then(minutes * 60 + seconds).otherwise(seconds)


def _int_ids(s: pl.Series, what: str) -> pl.Series:
    """An ESPN game id column as Int64: integers widen, numeric strings parse; a float id raises (lossy origin)."""
    if s.dtype.is_integer():
        return s.cast(pl.Int64)
    if s.dtype == pl.String:
        try:
            return s.cast(pl.Int64, strict=True)
        except pl.exceptions.InvalidOperationError as e:
            raise ValueError(f"{what} holds a value that is not an integer game id") from e
    raise ValueError(f"{what} is {s.dtype}; pass integer or numeric-string ESPN game ids")


def _v3_ids(s: pl.Series, what: str) -> pl.Series:
    """A stats.nba.com game id column, which must be the zero-padded String the releases ship ("0021400004").

    An integer id has lost its leading zeros and a float one its exactness, so neither is cast: both raise. A
    String id that is not ten characters (an unpadded ``"21401107"``) raises too, since the season and league
    are read from its fixed positions.
    """
    if s.dtype != pl.String:
        raise ValueError(f"{what} is {s.dtype}; pass the zero-padded String stats.nba.com game ids")
    if (s.drop_nulls().str.len_chars() != 10).any():
        raise ValueError(f"{what} holds an id that is not the ten-character zero-padded stats.nba.com game id")
    return s


def _v3_id_season(v3gid: pl.Expr) -> pl.Expr:
    """The ESPN ``season`` (END year) a stats.nba.com game id encodes.

    The id is ``LL T YY NNNNN``: league (``00`` NBA, ``10`` WNBA), season type, the season's start year, the
    game. ``"0021401107"`` is NBA 2014-15 (2015); ``"1022500041"`` is WNBA 2025 and ``"1041200203"`` WNBA 2012.
    """
    yy = v3gid.str.slice(3, 2).cast(pl.Int64, strict=False)
    start = pl.when(yy < 50).then(yy + 2000).otherwise(yy + 1900)
    return start + pl.when(v3gid.str.starts_with("10")).then(0).otherwise(1)


def _game_map(df: pl.DataFrame, crosswalk: pl.DataFrame | None) -> pl.DataFrame:
    """``(__game, __v3gid)`` for each ESPN game in ``df`` with exactly one v3 game in ``crosswalk``."""
    empty = pl.DataFrame(schema={_GAME: df.schema[_GAME], "__v3gid": pl.String()})
    if crosswalk is None or crosswalk.height == 0:
        return empty
    v3_col = [c for c in ("nba_game_id", "wnba_game_id") if c in crosswalk.columns]
    if "espn_game_id" not in crosswalk.columns or len(v3_col) != 1:
        raise ValueError("crosswalk needs espn_game_id and one of nba_game_id / wnba_game_id")
    xw = pl.DataFrame(
        {
            "__espn": _int_ids(crosswalk["espn_game_id"], "crosswalk espn_game_id"),
            "__v3gid": _v3_ids(crosswalk[v3_col[0]], f"crosswalk {v3_col[0]}"),
        }
    ).drop_nulls()
    # an ESPN game the crosswalk maps to two v3 games is ambiguous: leave it unplaced
    xw = xw.unique().filter(pl.len().over("__espn") == 1)
    games = df.select(_GAME, _int_ids(df["game_id"], "espn_pbp game_id").alias("__espn")).unique(maintain_order=True)
    return games.join(xw, on="__espn", how="inner").select(_GAME, "__v3gid")


def _v3_ranked(v3_pbp: pl.DataFrame) -> pl.DataFrame:
    """One row per v3 action with its game, number, period, clock, class and position in the v3 event order.

    The order is recomputed with the package's rule (:func:`~sportsdataverse.nba.nba_enhanced_pbp._event_order`)
    rather than read from the release's ``order_index``, which predates the named repairs in releases built
    before them.
    """
    from sportsdataverse.nba.nba_enhanced_pbp import _event_order

    missing = [c for c in _V3_READ if c not in v3_pbp.columns]
    if missing:
        raise ValueError(f"v3_pbp needs the columns {missing}")
    # The posted score, team_id and player_name are optional: without the score the four score-reading repairs,
    # without team_id reb_after_its_miss and own_sub_after_own_events, and without player_name
    # own_sub_after_own_events leave the order as action_id lists it.
    read = [*_V3_READ, *(c for c in _V3_OPTIONAL if c in v3_pbp.columns)]
    v3 = v3_pbp.select(read).with_columns(
        _v3_ids(v3_pbp["game_id"], "v3_pbp game_id").alias("__v3gid"),
        # One id dtype at the boundary (the release ships Int64): a String "0" or a float NaN team_id would
        # otherwise read as a player's id, and reb_after_its_miss would move a team rebound.
        *(pl.col(c).cast(pl.Int64, strict=False) for c in ("person_id", "team_id") if c in read),
    )
    ranked = [
        _event_order(g.sort("action_id", "action_number", nulls_last=True).with_row_index("payload_position"))
        for g in v3.partition_by("__v3gid", maintain_order=True)
    ]
    schema = {"__v3gid": pl.String(), "__an": pl.Int64(), "__per": pl.Int64(), "__secs": pl.Float64()}
    if not ranked:
        return pl.DataFrame(schema={**schema, "__cls": pl.String(), "__pid": pl.Int64(), "__rank": pl.Int64()})
    return pl.concat(ranked).select(
        "__v3gid",
        pl.col("action_number").cast(pl.Int64).alias("__an"),
        pl.col("period").cast(pl.Int64).alias("__per"),
        pl.col("seconds_remaining").cast(pl.Float64).alias("__secs"),
        pl.when(pl.col("action_type") == "Free Throw")
        .then(_ft_class(pl.col("sub_type")))
        .otherwise(pl.col("action_type").replace_strict(_V3_CLASS, default=None, return_dtype=pl.String))
        .alias("__cls"),
        pl.col("person_id").cast(pl.Int64).alias("__pid"),
        pl.col("order_index").cast(pl.Int64).alias("__rank"),
    )


def _candidates(espn: pl.DataFrame, v3: pl.DataFrame) -> pl.DataFrame:
    """Every (ESPN row, v3 action) pair of one class and period, numbered within :data:`MAX_NUMBER_OFFSET`
    and at most :data:`MAX_CLOCK_GAP` apart, with the ESPN athletes and the v3 person of each side."""
    pairs = []
    for off in range(-MAX_NUMBER_OFFSET, MAX_NUMBER_OFFSET + 1):
        cand = espn.with_columns((pl.col("__seq") + off).alias("__an"), pl.lit(abs(off)).alias("__off"))
        pairs.append(
            cand.join(v3, on=["__v3gid", "__an"], how="inner", suffix="_v3")
            .filter(
                (pl.col("__per") == pl.col("__per_v3"))
                & (pl.col("__cls") == pl.col("__cls_v3"))
                & ((pl.col("__secs") - pl.col("__secs_v3")).abs() <= MAX_CLOCK_GAP)
            )
            .select(_GAME, "__pos", "__v3gid", "__an", "__off", "__rank", "__cls", "__ath", "__ath2", "__pid")
        )
    return pl.concat(pairs)


def _one_to_one(candidates: pl.DataFrame) -> pl.DataFrame:
    """Greedy one-to-one matching inside each ESPN game: smallest number offset first, then the earlier ESPN
    row, then the earlier v3 action; a row or an action already taken in that game is skipped (two ESPN games
    the crosswalk maps to one v3 game each match it on their own)."""
    ranked = candidates.sort(_GAME, "__off", "__pos", "__rank")
    rows: set[tuple[object, int]] = set()
    actions: set[tuple[object, str, int]] = set()
    keep = []
    for game, pos, v3gid, rank in ranked.select(_GAME, "__pos", "__v3gid", "__rank").iter_rows():
        free = (game, pos) not in rows and (game, v3gid, rank) not in actions
        if free:
            rows.add((game, pos))
            actions.add((game, v3gid, rank))
        keep.append(free)
    return ranked.filter(pl.Series(keep, dtype=pl.Boolean))


def _player_map(matched: pl.DataFrame) -> pl.DataFrame:
    """Per game, the v3 person each ESPN athlete is matched to most often on :data:`_PLAYER_CLASSES` rows.

    The map is one-to-one both ways. An athlete keeps his person only when that count beats every other
    person's. Of the athletes whose own best match is the same person, only the one matched to him most often
    keeps him, when that count beats every other such athlete's (none keeps him on a tie). Where the two feeds
    credit one rebound to different players, an athlete with that single row would otherwise map to the player
    v3 credits, who is already his own athlete's person (Leandro Barbosa to Alex Len, NBA 400899895), and the
    substitution filter would then drop Barbosa's correct substitution pairs.

    An athlete whose best match is another person is not compared, however often he is matched to this one.
    Comparing those counts too would drop only entries the season-wide id map confirms or cannot judge, and
    change no pair (measured over every v3 season, see sportsdataverse-py #1497).
    """
    counts = (
        matched.filter(
            _base_class(pl.col("__cls")).is_in(list(_PLAYER_CLASSES))
            & pl.col("__ath").is_not_null()
            & pl.col("__pid").is_not_null()
        )
        .group_by(_GAME, "__ath", "__pid")
        .len()
        .sort(_GAME, "__ath", "len", "__pid", descending=[False, False, True, False])
    )
    top = counts.group_by(_GAME, "__ath", maintain_order=True).agg(
        pl.col("__pid").first().alias("__map"),
        pl.col("len").first().alias("__n1"),
        pl.col("len").slice(1, 1).first().alias("__n2"),
    )
    top = top.filter(pl.col("__n2").is_null() | (pl.col("__n1") > pl.col("__n2")))
    # a person claimed by two athletes (each his own best match) keeps the one matched to him most often (neither,
    # on a tie)
    claims = top.sort(_GAME, "__map", "__n1", "__ath", descending=[False, False, True, False])
    owner = claims.group_by(_GAME, "__map", maintain_order=True).agg(
        pl.col("__ath").first(),
        pl.col("__n1").first().alias("__c1"),
        pl.col("__n1").slice(1, 1).first().alias("__c2"),
    )
    return owner.filter(pl.col("__c2").is_null() | (pl.col("__c1") > pl.col("__c2"))).select(_GAME, "__ath", "__map")


def _align(df: pl.DataFrame, v3: pl.DataFrame) -> pl.DataFrame:
    """Add ``__v3_rank`` (the aligned action's v3 order position) and ``v3_action_number`` to each aligned row,
    and ``__aligned1`` (whether the row aligned in the first pass, which the 95% gate reads).

    Candidates share the class and period, sit at most :data:`MAX_CLOCK_GAP` apart and number within
    :data:`MAX_NUMBER_OFFSET`; the assignment is one-to-one, taking the smallest offset first, then the
    earlier ESPN row. A second pass drops the candidates on :data:`_PLAYER_CLASSES` rows whose v3 person is not
    the one the ESPN athlete (``athlete_id_1``) is matched to most often in the first pass, and the substitution
    candidates whose v3 person (the player going out) is not the one ESPN's player going out (``athlete_id_2``)
    maps to, then matches again: where v3 renumbers its actions, two same-class actions a second apart can
    otherwise trade places, and where the two sides number a run of substitutions with a constant shift, the
    zero-offset pairs would take the wrong players.
    """
    espn = df.filter(pl.col("__v3gid").is_not_null()).select(
        _GAME,
        "__pos",
        "__v3gid",
        pl.col("period_number").cast(pl.Int64).alias("__per"),
        _clock_seconds(pl.col("clock_display_value")).alias("__secs"),
        _col(df, "sequence_number", pl.Int64()).cast(pl.Int64, strict=False).alias("__seq"),
        _espn_class(df).alias("__cls"),
        _col(df, "athlete_id_1", pl.Int64()).cast(pl.Int64, strict=False).alias("__ath"),
        _col(df, "athlete_id_2", pl.Int64()).cast(pl.Int64, strict=False).alias("__ath2"),
    )
    candidates = _candidates(espn, v3)
    first = _one_to_one(candidates)
    player_map = _player_map(first)
    # ESPN's athlete_id_2 on a substitution is the player going out: on ESPN's own rows, athlete_id_2's name is
    # never the player "enters the game", and against v3 nearly every first-pass substitution pair agrees, in every
    # v3 season (two NBA games below 90%). Measured over every v3 season, see sportsdataverse-py #1497.
    out_map = player_map.rename({"__ath": "__ath2", "__map": "__map2"})
    consistent = (
        candidates.join(player_map, on=[_GAME, "__ath"], how="left")
        .join(out_map, on=[_GAME, "__ath2"], how="left")
        .filter(
            (
                (_base_class(pl.col("__cls")).is_in(list(_PLAYER_CLASSES)) == False)
                | pl.col("__map").is_null()
                | pl.col("__pid").is_null()
                | (pl.col("__map") == pl.col("__pid"))
            )
            & (
                (pl.col("__cls") != _SUB_CLASS)
                | pl.col("__map2").is_null()
                | pl.col("__pid").is_null()
                | (pl.col("__map2") == pl.col("__pid"))
            )
        )
        .drop("__map", "__map2")
    )
    matched = _one_to_one(consistent).select(
        _GAME, "__pos", pl.col("__rank").alias("__v3_rank"), pl.col("__an").alias("v3_action_number")
    )
    first_rows = first.select(_GAME, "__pos", pl.lit(True).alias("__aligned1"))
    df = df.join(matched, on=[_GAME, "__pos"], how="left", maintain_order="left")
    df = df.join(first_rows, on=[_GAME, "__pos"], how="left", maintain_order="left")
    return df.with_columns(pl.col("__aligned1").fill_null(False))


def _requests_first(df: pl.DataFrame) -> pl.DataFrame:
    """Move a coach's challenge request v3 files too late to just before the row that has to follow it.

    v3 can file the request (``Timeout: Coach Challenge``) after its own ruling, or after the free throws shot once
    it is settled (NBA 401160736, 401242802). A request comes before both. So where ESPN lists its ruling (the next
    one in the tick) or free throws after the request, and v3 ranks one of them before it, the request takes the
    lowest such ``__v3_rank``; :func:`_placement_keys` breaks the tie in ESPN's order. Any other request keeps v3's
    place. No other row's rank changes: a ruling v3 files after those free throws stays after them, and an unaligned
    row right after the request still follows it.
    """
    tt = _col(df, "type_text", pl.String()).fill_null("")
    rank = pl.col("__v3_rank").fill_null(_NO_RANK)
    ruling = pl.when(tt.str.contains(_CHALLENGE_RULING)).then(rank).otherwise(None)
    free_throw = (
        pl.when(tt.str.contains(r"(?i)free[ _]?throw") & (tt.str.contains("(?i)technical") == False))
        .then(rank)
        .otherwise(_NO_RANK)
    )
    df = df.with_columns(ruling.alias("__ruling"), free_throw.alias("__ft"))
    tick = {"partition_by": [_GAME, "__tick"], "order_by": "__pos"}
    after = pl.min_horizontal(
        pl.col("__ruling").backward_fill().over(**tick), pl.col("__ft").cum_min(reverse=True).over(**tick)
    )
    late = tt.str.contains(_CHALLENGE_REQUEST) & (after < pl.col("__v3_rank"))
    return df.with_columns(pl.when(late).then(after).otherwise("__v3_rank").alias("__v3_rank")).drop("__ruling", "__ft")


def _out_columns(columns: list[str]) -> list[str]:
    """The output column order: existing placement columns stay where they sit.

    With all three order columns present (an ``order_repairs=True`` frame) the two v3 columns go right after
    ``order_source``; with any order column missing the five are appended at the end.
    """
    if not set(ORDER_COLUMNS).issubset(columns):
        return [*(c for c in columns if c not in PLACEMENT_COLUMNS), *PLACEMENT_COLUMNS]
    if set(V3_COLUMNS).issubset(columns):
        return list(columns)
    out = [c for c in columns if c not in V3_COLUMNS]
    at = out.index("order_source") + 1
    return [*out[:at], *V3_COLUMNS, *out[at:]]


def _placement_keys(df: pl.DataFrame) -> pl.DataFrame:
    """Set ``__key`` of a placed game to its position in the placed order.

    Inside each tick the rows sort by the aligned v3 position; an unaligned row takes the key of the aligned
    row before it in the tick (null, so first, before the tick's first aligned row), ties keep array order. A
    tick with no aligned row takes the R1 / R2 order (``__key`` from :func:`_sort_keys`), and keeps its
    ``order_repair``; a repair in a tick with an aligned row is dropped, since the v3 order decides there.
    """
    key = pl.col("__v3_rank").forward_fill().over(_GAME, "__tick")
    aligned_tick = pl.col("__v3_rank").is_not_null().any().over(_GAME, "__tick")
    within = pl.when(aligned_tick).then(pl.col("__pos").cast(pl.Float64)).otherwise(pl.col("__key"))
    df = df.with_columns(key.alias("__k"), within.alias("__within"), aligned_tick.alias("__aligned_tick"))
    df = df.sort("__first", "__tick", "__k", "__within", nulls_last=False)
    position = pl.int_range(pl.len(), dtype=pl.Int64).over(_GAME).cast(pl.Float64)
    placed = pl.col("__placed") == True
    return df.with_columns(
        pl.when(placed).then(position).otherwise("__key").alias("__key"),
        pl.when(placed & (pl.col("__aligned_tick") == True)).then(None).otherwise("order_repair").alias("order_repair"),
    )


def _mapped_v3(v3_pbp: pl.DataFrame, df: pl.DataFrame) -> pl.DataFrame:
    """``v3_pbp`` cut to the v3 games ``df``'s ESPN games map to (a season of v3 rows, ordered per game, for a
    few games would otherwise rank every game in the release). The id dtype is checked first."""
    if "game_id" not in v3_pbp.columns:
        return v3_pbp
    ids = _v3_ids(v3_pbp["game_id"], "v3_pbp game_id")
    return v3_pbp.filter(ids.is_in(df["__v3gid"].drop_nulls().unique().implode()))


def place_espn_by_v3(
    espn_pbp: pl.DataFrame,
    v3_pbp: pl.DataFrame | None,
    crosswalk: pl.DataFrame | None,
    *,
    games: Iterable[int | str] | None = None,
) -> pl.DataFrame:
    """Place ESPN NBA / WNBA play-by-play rows inside each clock tick by the stats.nba.com v3 event order.

    Each ESPN game maps to its v3 game through ``crosswalk``, and each ESPN row aligns one-to-one to a v3
    action of the same event class in the same period, at most 1.5 s apart on the clock, whose
    ``action_number`` is within 3 of the row's ``sequence_number`` (smallest offset first, then the
    earlier ESPN row). A free throw's class carries its n of m (flagrant trips and technicals apart), so free
    throw 1 of 2 aligns only to v3's 1 of 2. A second pass then drops the candidates on shots, free throws, rebounds, fouls and
    violations whose v3 ``person_id`` is not the person the row's ``athlete_id_1`` matched most often in
    the first pass (a strict plurality within the game, so an athlete tied between two persons is left
    unmapped, and each person mapped to one athlete only: of the athletes whose own best match he is, the one
    matched to him most often, and none on a tie), and the
    substitution candidates whose v3 ``person_id`` (the player going out) is not the person the row's
    ``athlete_id_2`` (ESPN's player going out) maps to (each check only when both sides are known: an
    unmapped athlete or a null ``person_id`` keeps the candidate), and aligns again, so two same-class actions a
    second apart cannot trade v3 actions, and a run of substitutions the two sides number with a constant
    shift cannot trade players. Inside each tick (a run of equal
    ``(period_number, clock_display_value)`` in ESPN's array order) the rows sort by the aligned
    action's position in the v3 event order, which is recomputed from ``v3_pbp`` with the package's rule
    (``action_id``, plus the named v3 repairs ``sub_before_last_ft``, ``putback_reb_before_make``,
    ``reb_after_its_miss``, ``replay_at_typed_position``, ``period_row_at_typed_position``,
    ``ft_in_typed_order``, ``ft_in_trip_order`` (only where the live ball backs attempt order) and
    ``own_sub_after_own_events``; ``replay_at_typed_position`` through ``ft_in_trip_order`` need ``score_home``
    and ``score_away``, and ``reb_after_its_miss`` and ``own_sub_after_own_events`` need ``team_id``, the
    latter also ``player_name``, each read when ``v3_pbp`` carries it). A coach's challenge request that v3
    files after its ruling, or after free throws ESPN lists after it, goes before them when ESPN lists it before
    them. An
    unaligned row keeps the key of the aligned row before it in the tick, and a tick with no aligned row
    gets the named repairs R1 / R2. A game is placed only when at
    least 95% of its rows align in the first pass (so the second pass changes the order inside a placed
    game, never which games are placed) and its season is 2013 or later: the frame's ``season``, else the
    season its v3 game id encodes. Every other game gets the named repairs R1 / R2 of
    :func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order` instead.

    Rows are never added or dropped, ``game_play_number`` keeps the ESPN array position, no row leaves
    its tick, and every operation is grouped by ``game_id``. Each game is first put back in array order
    (``game_play_number``), so a second call returns the same frame. A placed or repaired game whose
    ``score_source`` is ``"rebuilt"``, or one whose rows come back in another order than the frame's (a
    placed frame returned to array order), gets its ``home_score`` / ``away_score`` summed again inside
    each tick from the score entering it (the tick's lowest score before a row's points, whatever order the
    rows came in); ``end_*_seconds_remaining`` and the ``lag_`` / ``lead_`` period
    columns keep their array-order sequence by position inside the tick. A game whose
    ESPN scores are kept or patched keeps its score columns (they can dip where a basket moves): the builders
    (``helper_<lg>_play_by_play(..., v3_placement=True)``) leave such a game in array order.

    Args:
        espn_pbp: ESPN NBA or WNBA play-by-play for one or more games (``helper_<lg>_play_by_play`` or
            ``load_<lg>_pbp`` output). Reads ``game_id``, ``game_play_number`` (else the rows are taken
            as array order), ``period_number``, ``clock_display_value``, ``sequence_number``,
            ``type_text``, ``scoring_play``, ``shooting_play``, ``athlete_id_1``, ``athlete_id_2`` and
            ``season`` (all three optional), the columns the
            R1 / R2 fallback reads, and for the re-score ``score_source``, ``team_id``, ``home_team_id``
            and ``away_team_id``.
        v3_pbp: The games' v3 play-by-play (``load_nba_stats_pbp`` / ``load_wnba_stats_pbp`` rows):
            ``game_id``, ``action_number``, ``action_id``, ``period``, ``clock``, ``seconds_remaining``,
            ``action_type``, ``event_type``, ``sub_type``, ``person_id`` and ``description``, plus
            ``score_home`` / ``score_away`` and ``team_id`` when present (the score-confirmed v3 repairs read
            the scores, ``reb_after_its_miss`` the team). None places nothing.
        crosswalk: Schedule crosswalk rows (``load_nba_schedule_crosswalk`` /
            ``load_wnba_schedule_crosswalk``) with ``espn_game_id`` and ``nba_game_id`` or
            ``wnba_game_id``. An ESPN game with no row, or with rows naming two v3 games, is not placed.
            Two ESPN games naming one v3 game each align to it on their own. None places nothing.
        games: Only place or repair these ``game_id`` values; the other games keep the array order
            (``order_source`` ``"espn_array"``). None (default) takes every game.

    Returns:
        pl.DataFrame: The same rows in the new order (games in first-appearance order), ``game_play_number``
        and every other input column with its input dtype (the returns table lists the dtypes of
        ``helper_<lg>_play_by_play`` output; this function casts none of them), and five columns appended: ``order_index``
        (Int64, 0-based position in the new order within the game),
        ``order_repair`` (String: the R1 / R2 repair that moved the row in a game that fell back, or in a
        placed game's tick with no aligned row, else null), ``order_source`` (String, per game: ``"v3_placement"`` for a placed game, else
        ``"espn_array+R1/R2"`` where a repair moved a row, else ``"espn_array"``), ``v3_game_id`` (String,
        the zero-padded v3 game id of a placed game, else null) and ``v3_action_number`` (Int64, the
        aligned v3 ``actionNumber`` of a row in a placed game, else null). Existing columns of those
        names are replaced in place when the frame has all five; a frame with the three order columns
        (``order_repairs=True`` output) keeps them where they sit and gets the two v3 columns right after
        ``order_source``. A zero-row ``espn_pbp`` comes back with the five columns added.

    Raises:
        ValueError: When a non-empty ``espn_pbp`` lacks ``game_id``, ``period_number`` or
            ``clock_display_value``; when ``v3_pbp`` lacks a column it reads; when ``crosswalk`` lacks
            ``espn_game_id`` or a v3 game id column; when an ESPN id column holds floats, or strings that are
            not integers; when a v3 game id column is not String or holds an id that is not ten characters;
            or when ``games`` holds an id ``game_id`` cannot take.

    Example:
        Quick start::

            from sportsdataverse.basketball.espn_v3_placement import place_espn_by_v3
            from sportsdataverse.nba import load_nba_pbp, load_nba_schedule_crosswalk, load_nba_stats_pbp
            pbp = load_nba_pbp(seasons=[2015])
            placed = place_espn_by_v3(pbp, load_nba_stats_pbp(2014), load_nba_schedule_crosswalk(2015))
            print(placed["order_source"].value_counts())

        WNBA (the WNBA loaders; a WNBA season's v3 release has the same year, an NBA one the start year)::

            from sportsdataverse.wnba import load_wnba_pbp, load_wnba_schedule_crosswalk, load_wnba_stats_pbp
            wpbp = load_wnba_pbp(seasons=[2025])
            wplaced = place_espn_by_v3(wpbp, load_wnba_stats_pbp(2025), load_wnba_schedule_crosswalk(2025))

        Place only the games whose running score is rebuilt (the builders' choice)::

            import polars as pl
            rebuilt = pbp.filter(pl.col("score_source") == "rebuilt")["game_id"].unique()
            placed = place_espn_by_v3(pbp, load_nba_stats_pbp(2014), load_nba_schedule_crosswalk(2015), games=rebuilt)

        Pipeline next step (the rows placement moved)::

            placed.filter(pl.col("order_index") + 1 != pl.col("game_play_number"))

        See Also:
            * `hoopR`_ -- NBA play-by-play in R
            * `wehoop`_ -- WNBA play-by-play in R

        .. _hoopR: https://hoopR.sportsdataverse.org
        .. _wehoop: https://wehoop.sportsdataverse.org
    """
    base = espn_pbp.drop([c for c in PLACEMENT_COLUMNS if c in espn_pbp.columns])
    out = _out_columns(espn_pbp.columns)
    if games is not None and "game_id" not in base.columns:
        raise ValueError("place_espn_by_v3(games=...) needs a game_id column")
    allowed = _game_filter(base, games, "place_espn_by_v3")
    if base.height == 0:
        return base.with_columns([pl.lit(None, dtype=t).alias(c) for c, t in PLACEMENT_COLUMNS.items()]).select(out)
    missing = [c for c in ("game_id", "period_number", "clock_display_value") if c not in base.columns]
    if missing:
        raise ValueError(f"place_espn_by_v3 needs the columns {missing}")
    df = _detect(_flags(_array_order(base, _source_order(espn_pbp))))
    df = df.join(_game_map(df, crosswalk), on=_GAME, how="left", maintain_order="left")
    v3 = _v3_ranked(_mapped_v3(v3_pbp, df)) if v3_pbp is not None and crosswalk is not None else None
    if v3 is None or v3.height == 0:
        df = df.with_columns(
            pl.lit(None, dtype=pl.Int64).alias("__v3_rank"),
            pl.lit(None, dtype=pl.Int64).alias("v3_action_number"),
            pl.lit(False).alias("__aligned1"),
        )
    else:
        df = _requests_first(_align(df, v3))
    # the frame's season, else the one the v3 game id encodes (a frame without ``season`` keeps the rule)
    frame_season = pl.col("season").cast(pl.Int64, strict=False) if "season" in df.columns else pl.lit(None, pl.Int64)
    season = pl.coalesce(frame_season, _v3_id_season(pl.col("__v3gid"))).first().over(_GAME) >= FIRST_V3_SEASON
    aligned = pl.col("__aligned1").mean().over(_GAME) >= MIN_ALIGNED_SHARE
    df = df.with_columns((allowed & season.fill_null(False) & aligned).alias("__placed"))
    df = _sort_keys(df, allowed)
    df = _reorder(_placement_keys(df))
    placed = pl.col("__placed") == True
    df = _rescore(
        df.with_columns(pl.when(placed).then(pl.lit(SOURCE_V3)).otherwise("order_source").alias("order_source"))
    )
    df = df.with_columns(
        pl.when(placed).then("__v3gid").otherwise(None).alias("v3_game_id"),
        pl.when(placed).then("v3_action_number").otherwise(None).alias("v3_action_number"),
    )
    return df.select(pl.col(c).cast(PLACEMENT_COLUMNS[c]) if c in PLACEMENT_COLUMNS else pl.col(c) for c in out)


class _FoundCache:
    """Per-process cache of a ``(league, season)`` release read that keeps only a read that found rows (the
    last two), so a release missing now is read again on the next call rather than for the process's life."""

    def __init__(self, read: Callable[[str, int], pl.DataFrame], maxsize: int = 2) -> None:
        self._read, self._maxsize = read, maxsize
        self._found: OrderedDict[tuple[str, int], pl.DataFrame] = OrderedDict()
        self.__doc__ = read.__doc__

    def __call__(self, league: str, season: int) -> pl.DataFrame:
        key = (league, season)
        if key in self._found:
            self._found.move_to_end(key)
            return self._found[key]
        out = self._read(league, season)
        if out.height:
            self._found[key] = out
            while len(self._found) > self._maxsize:
                self._found.popitem(last=False)
        return out

    def cache_clear(self) -> None:
        """Forget every cached read."""
        self._found.clear()


def _read_v3_season(league: str, season: int) -> pl.DataFrame:
    """The columns :func:`place_espn_by_v3` reads from one ESPN ``season``'s v3 release.

    A missing release is a zero-row frame (the loader warns, and :data:`_v3_season` reads it again next time);
    a failed fetch raises ``AssetFetchError``.
    """
    import importlib

    module, pbp_loader, _, start_offset = _V3_LOADERS[league]
    v3 = getattr(importlib.import_module(module), pbp_loader)(season - start_offset)
    return v3.select([c for c in (*_V3_READ, *_V3_OPTIONAL) if c in v3.columns])


def _read_crosswalk_season(league: str, season: int) -> pl.DataFrame:
    """One ESPN ``season``'s schedule crosswalk (missing = zero rows, read again next time; failed fetch raises)."""
    import importlib

    module, _, xw_loader, _ = _V3_LOADERS[league]
    return getattr(importlib.import_module(module), xw_loader)(season)


#: The v3 release and the crosswalk of the last two seasons read that found rows.
_v3_season = _FoundCache(_read_v3_season)
_crosswalk_season = _FoundCache(_read_crosswalk_season)


def _public_stacklevel() -> int:
    """The ``stacklevel`` that points a warning raised by this module's caller at the first frame outside the
    package (the user's call to ``helper_<lg>_play_by_play`` / ``espn_<lg>_pbp``), however deep the builder is."""
    import sys
    from types import FrameType

    frame: FrameType | None = sys._getframe(1)  # the function that calls warnings.warn: stacklevel 1
    level = 1
    while frame is not None and str(frame.f_globals.get("__name__", "")).startswith("sportsdataverse"):
        frame = frame.f_back
        level += 1
    return level


def _v3_inputs(league: str, season: int, game_id: int) -> tuple[pl.DataFrame | None, pl.DataFrame | None]:
    """The v3 rows and the crosswalk row for one built ESPN game, or ``(None, None)`` with a warning.

    A season before :data:`FIRST_V3_SEASON` reads nothing (the rule, not a gap: no warning). A missing
    crosswalk row or v3 game warns :class:`~sportsdataverse.errors.V3PlacementWarning` naming the season and
    the game; a failed fetch raises ``AssetFetchError``.
    """
    if season < FIRST_V3_SEASON:
        return None, None
    xw = _crosswalk_season(league, season)
    row = xw.filter(_int_ids(xw["espn_game_id"], "crosswalk espn_game_id") == game_id) if xw.height else xw
    v3_col = f"{league}_game_id"
    ids = row[v3_col].drop_nulls().unique() if row.height and v3_col in row.columns else pl.Series(dtype=pl.String)
    if ids.len() != 1:
        warnings.warn(
            f"v3 placement: {league} {season} ESPN game {game_id} has {ids.len()} {league} schedule crosswalk "
            "match(es), not 1; built without v3 placement (R1 / R2 only)",
            V3PlacementWarning,
            stacklevel=_public_stacklevel(),
        )
        return None, None
    v3 = _v3_season(league, season)
    v3 = v3.filter(_v3_ids(v3["game_id"], "v3 game_id") == _v3_ids(ids, v3_col)[0]) if v3.height else v3
    if v3.height == 0:
        warnings.warn(
            f"v3 placement: {league} {season} v3 game {ids[0]} (ESPN {game_id}) has no rows in the "
            f"{league}_stats_pbp release; built without v3 placement (R1 / R2 only)",
            V3PlacementWarning,
            stacklevel=_public_stacklevel(),
        )
        return None, None
    return v3, row


def _place_built_game(out: pl.DataFrame, league: str) -> pl.DataFrame:
    """``helper_<lg>_play_by_play(..., v3_placement=True)``'s last step on one built game (array order).

    A game whose score is rebuilt is placed (or falls back to R1 / R2). A game that keeps ESPN's posted
    scores stays in array order, since a posted score rides with its row and would dip where a basket
    moves; its ``order_source`` is ``"espn_array+scores_kept"`` when placement or a repair would move a row.
    """
    v3, row = _v3_inputs(league, int(out["season"][0]), int(out["game_id"][0]))
    if out["score_source"][0] == "rebuilt":
        return place_espn_by_v3(out, v3, row)
    kept = place_espn_by_v3(out, v3, row, games=[])
    # the row identity is the built row's position, which every built game has (game_play_number need not)
    built = out.with_row_index("__built_row")
    if not place_espn_by_v3(built, v3, row)["__built_row"].equals(built["__built_row"]):
        kept = kept.with_columns(pl.lit(SOURCE_SCORES_KEPT).alias("order_source"))
    return kept
