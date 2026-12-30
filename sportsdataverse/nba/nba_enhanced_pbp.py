"""Enhanced stats.nba.com v3 play-by-play."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from itertools import pairwise
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _as_pandas
from sportsdataverse.dl_utils import underscore
from sportsdataverse.nba import nba_pbp_constants as C
from sportsdataverse._basketball_untimed_overtime import restore_feed_clock, set_untimed_clock
from sportsdataverse.nba.nba_lineups import _fold_name, _parse_sub_in_name
from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors

# ---------------------------------------------------------------------------
# Network fetchers (injectable for offline tests)
# ---------------------------------------------------------------------------


def _fetch_pbp(game_id: str, league_id: str = "00") -> dict:
    """Fetch raw play-by-play v3 payload from stats.nba.com.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (``"00"`` = NBA, ``"20"`` = G-League).
            Note: ``nba_stats_playbyplayv3`` does not expose ``league_id``
            directly; the parameter is accepted for API symmetry.

    Returns:
        Raw ``dict`` from ``nba_stats_playbyplayv3``.
    """
    from sportsdataverse.nba.nba_stats import nba_stats_playbyplayv3

    payload = nba_stats_playbyplayv3(game_id=game_id, return_parsed=False)
    if not payload:
        return {}
    if not isinstance(payload, dict):
        raise TypeError("playbyplayv3 must return a JSON object")
    game = payload.get("game")
    if game:
        if not isinstance(game, dict):
            raise TypeError("playbyplayv3 game must be a JSON object")
        actions = game.get("actions")
        if actions and not isinstance(actions, list):
            raise TypeError("playbyplayv3 actions must be a JSON array")
    return payload


#: A free throw of a trip: ``subType`` "Free Throw 1 of 2", "Free Throw Flagrant 2 of 2", "Free Throw Clear
#: Path 1 of 2", and the rare "Free Throw Technical 1 of 2" (a single "Free Throw Technical" has no
#: "N of M" and is never a trip).
_FT_TRIP_RE = re.compile(r"Free Throw (?:[A-Za-z][A-Za-z ]*? )?(\d+) of (\d+)")


def _ft_trips(tick: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
    """One tick's free-throw trips: each shooter's "N of M" attempts (M >= 2) in ``action_number``
    order, split where the attempt number does not rise or the trip size changes."""
    by_shooter: defaultdict[Any, list[tuple[int, int, dict[str, Any]]]] = defaultdict(list)
    for r in tick:
        m = _FT_TRIP_RE.fullmatch(r["sub_type"] or "")
        if m and int(m[2]) >= 2 and r["action_number"] is not None:  # an untyped attempt has no place in a trip
            by_shooter[r["person_id"]].append((int(m[1]), int(m[2]), r))
    trips: list[list[dict[str, Any]]] = []
    for fts in by_shooter.values():
        fts.sort(key=lambda t: t[2]["action_number"])
        prev: tuple[int, int] | None = None
        for n, of, r in fts:
            if prev is None or of != prev[1] or n <= prev[0]:
                trips.append([])  # the attempt count starts again: a new trip
            trips[-1].append(r)
            prev = (n, of)
    return trips


def _sub_before_last_ft(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``sub_before_last_ft``: ``{payload_position: anchor action_id}`` for each moved sub.

    The scorer may type a substitution between the free throws of one trip (legal: a sub enters
    before the last free throw), so its ``action_number`` sits between the trip's first and last
    FT, while its ``action_id`` places it after the trip. ``gamerotation`` puts the new player on
    the floor for the last FT (0022100001, 1st 5:13). Inside one (period, clock) tick, such a sub
    moves to just before the trip's last FT; a sub the ``action_id`` order already puts there stays.
    A shooter's free throws in one tick split into trips where the attempt number starts again,
    and a sub two trips could claim goes before the earlier one. A payload without ``subType``
    has no trips to repair. The shooter's own sub never moves: he shoots the trip's last free throw
    before he leaves (0030500001, 1st 3:38, O'Neal); a sub with an unknown ``person_id`` is not his.
    """
    cols = ["payload_position", "period", "clock", "event_type", "sub_type", "action_number", "_order_id", "person_id"]
    if any(c not in df.columns for c in cols):
        return {}
    moves: dict[int, int] = {}
    for tick in _ticks(df, cols):
        for trip in _ft_trips(tick):
            first, last = trip[0], trip[-1]
            for r in tick:
                if (
                    r["event_type"] == "substitution"
                    and not (r["person_id"] and r["person_id"] == last["person_id"])  # two unknown ids are not one
                    and first["action_number"] < r["action_number"] < last["action_number"]
                    and r["_order_id"] > last["_order_id"]
                ):
                    pos = r["payload_position"]
                    moves[pos] = min(moves.get(pos, last["_order_id"]), last["_order_id"])
    return moves


#: Rows that put their player on the floor: a sub can never come before one of its outgoing player's.
_OWN_ACTIONS = ("made_shot", "missed_shot", "free_throw", "rebound", "turnover")


def _sub_family(row: dict) -> str:
    """Folded family name of the player a ``SUB: X FOR Y`` row brings on (``""`` when unparsed)."""
    return (_parse_sub_in_name(row["description"] or "") or "").split(". ")[-1]


def _own_sub_blocked(s: dict, tick: list[dict], anchor: int) -> bool:
    """Whether the own-sub move of sub row ``s`` to just after ``anchor`` must be skipped.

    Skipped when the outgoing player has no name, the incoming one cannot be read from the description,
    the outgoing player comes back on in the tick or is ejected there (his later rows are then the
    scorer's error, not play), or the incoming player (same team) already has a row between the sub and
    the anchor: moving the sub past it would put him on court late.
    """
    fam, incoming = _fold_name(s["player_name"]), _sub_family(s)
    if not (fam and incoming):
        return True
    for o in tick:
        if o is s:
            continue
        if o["event_type"] == "substitution" and o["team_id"] == s["team_id"] and _sub_family(o) == fam:
            return True
        if o["person_id"] == s["person_id"] and "ejection" in (o["description"] or "").lower():
            return True
        if (
            o["team_id"] == s["team_id"]
            and s["_order_id"] < o["_order_id"] <= anchor
            and _fold_name(o["player_name"]) == incoming
        ):
            return True
    return False


def _own_sub_after_own_events(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``own_sub_after_own_events``: ``{payload_position: anchor _order_id}`` for each moved sub.

    A ``SUB: X FOR Y`` row whose outgoing player Y still shoots, rebounds or turns the ball over later
    in the same (period, clock) tick sorts just after Y's last such row there, and after any row that
    shares that row's ``action_number`` (a steal logged with the turnover): a player cannot act after
    his own substitution. ``action_id`` puts the sub first in 0029600750 (4th 11:25, Abdur-Rahim's
    second free throw) and 0021000075 (4th 8:51, James's turnover). Reads ``df`` in its final order
    (``_order_id`` its rank); a sub row posts no score, so the move is score-neutral. The sub stays
    where it is when Y has no name to match, when Y also comes back on in the tick (another
    ``SUB: Y FOR ...`` for his team, matched on the folded family name, so ``"S. Abdur-Rahim"`` and an
    ASCII spelling of an accented name count), when Y is ejected in the tick (0012500008, 2nd 10:29:
    Hart's turnover after his ejection is a scorer's error), or when X already has a row between the
    sub and the anchor (there Kolek's jump ball), or the sub's own description names no incoming player. A tick with an unknown period or clock moves nothing.
    """
    cols = [
        "payload_position",
        "period",
        "clock",
        "event_type",
        "person_id",
        "team_id",
        "player_name",
        "description",
        "action_number",
        "_order_id",
    ]
    if any(c not in df.columns for c in cols):
        return {}
    moves: dict[int, int] = {}
    for tick in _ticks(df, cols):
        if tick[0]["period"] is None or tick[0]["clock"] is None:  # an unknown clock is not one tick
            continue
        for s in tick:
            if s["event_type"] != "substitution" or not s["person_id"]:
                continue
            later = [
                r
                for r in tick
                if r["event_type"] in _OWN_ACTIONS
                and r["person_id"] == s["person_id"]
                and r["_order_id"] > s["_order_id"]
            ]
            if not later:
                continue
            last = max(later, key=lambda r: r["_order_id"])
            anchor = last["_order_id"]
            if last["action_number"] is not None:  # rows sharing its action_number (a turnover's steal) stay before
                anchor = max(r["_order_id"] for r in tick if r["action_number"] == last["action_number"])
            if not _own_sub_blocked(s, tick, anchor):
                moves[s["payload_position"]] = anchor
    return moves


def _putback_reb_before_make(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``putback_reb_before_make``: ``{payload_position: anchor action_id}`` for each moved rebound.

    On a putback the scorer types the offensive rebound before the basket, but ``action_id`` can
    place the rebound after it (WNBA 1042000304, 2nd 3:45: McCoughtry's putback layup is
    ``actionId`` 147 / ``actionNumber`` 205, her rebound 148 / 204). A rebound moves to just before
    the shot when its nearest earlier shot by ``action_id`` (a field goal attempt, or a free throw
    that is not a technical) is the same player's made shot in the same (period, clock) tick, and
    its ``action_number`` is lower than that shot's. Where both orders agree it changes nothing. A
    2026-12-03 scan of every season in the hoopR / wehoop v3 raw stores found 4 such rows (WNBA 2020
    x3, NBA 2016 x1).
    """
    cols = ["payload_position", "period", "clock", "event_type", "action_number", "_order_id", "person_id"]
    if any(c not in df.columns for c in cols):
        return {}
    text = [pl.col(c).cast(pl.Utf8).fill_null("") for c in ("sub_type", "description") if c in df.columns]
    technical = pl.concat_str(text).str.contains("(?i)technical") if text else pl.lit(False)
    rows = (
        df.select(*cols, technical.alias("_technical"))
        .sort("_order_id", "action_number", "payload_position")
        .to_dicts()
    )
    moves: dict[int, int] = {}
    shot: dict[str, Any] | None = None
    for r in rows:
        if (
            r["event_type"] == "rebound"
            and shot is not None
            and shot["event_type"] == "made_shot"
            and None not in (r["person_id"], r["clock"], r["action_number"], shot["action_number"])
            and (shot["person_id"], shot["period"], shot["clock"]) == (r["person_id"], r["period"], r["clock"])
            and r["action_number"] < shot["action_number"]
        ):
            moves[r["payload_position"]] = shot["_order_id"]
        if r["event_type"] in ("made_shot", "missed_shot") or (r["event_type"] == "free_throw" and not r["_technical"]):
            shot = r
    return moves


def _reb_after_its_miss(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``reb_after_its_miss``: ``{payload_position: anchor action_id}`` for each moved rebound.

    ``action_id`` can list a rebound just before the miss it rebounds (0029800075, 4th 7:40: Gill's rebound is
    ``actionId`` 422 / ``actionNumber`` 434, his missed jumper 423 / 433), and the rebound then follows the last
    shot before it, Brown's made layup at 8:07, so it rebounds a make. A player's rebound moves to just after the
    missed shot (a field goal attempt) ``action_id`` lists next when both say it belongs there: the miss is in the
    same (period, clock) tick and typed before it (a lower ``action_number``), and the period's last shot before
    the rebound (a field goal attempt, or a free throw that is not a technical) is a make. A free throw counts as
    a make only when its description carries the shooter's ``(N PTS)`` tally and does not start ``MISS``: v3
    leaves ``shotResult`` blank on free throws, and 152 NBA and 20 WNBA release free throws read neither way (a
    bare ``Free Throw 2 of 2``), so such a last shot moves nothing. A player who rebounds and then misses the
    putback is typed rebound first and stays (0029800075, 4th 8:54: Weatherspoon's rebound, ``actionId`` 411 /
    ``actionNumber`` 422, before his second miss 412 / 423), as does a rebound whose last shot is a miss. A team
    rebound (``team_id`` 0, the team in ``person_id``) is left alone, and a frame without ``team_id`` moves
    nothing. A 2026-12-04 scan of every NBA and WNBA v3 release season found 5 such player rebounds (NBA 1997,
    1999, 2016 x2, 2018); 4 move, as the fifth (0021500061) is a putback's rebound ``putback_reb_before_make``
    places. 7 team rebounds show the same shape and stay.
    """
    cols = [
        "payload_position",
        "period",
        "clock",
        "seconds_remaining",
        "event_type",
        "action_number",
        "_order_id",
        "person_id",
        "team_id",
    ]
    if any(c not in df.columns for c in cols):
        return {}
    text = [pl.col(c).cast(pl.Utf8).fill_null("") for c in ("sub_type", "description") if c in df.columns]
    technical = pl.concat_str(text).str.contains("(?i)technical") if text else pl.lit(False)
    desc = pl.col("description").cast(pl.Utf8).fill_null("").str.strip_chars()
    made_ft = (desc.str.starts_with("MISS") == False) & desc.str.contains(r"\(\d+ PTS\)")  # unknown: not made
    rows = (
        df.select(
            *cols,
            technical.alias("_technical"),
            (made_ft if "description" in df.columns else pl.lit(False)).alias("_made_ft"),
        )
        .sort(
            ["period", "seconds_remaining", "_order_id", "action_number", "payload_position"],
            descending=[False, True, False, False, False],
            nulls_last=True,
        )
        .to_dicts()
    )
    moves: dict[int, int] = {}
    shot: dict[str, Any] | None = None  # the last shot listed before the row, any period
    for r, nxt in zip(rows, [*rows[1:], None], strict=True):
        if (
            r["event_type"] == "rebound"
            and r["person_id"]
            and r["team_id"]  # a team row carries team_id 0
            and nxt is not None
            and nxt["event_type"] == "missed_shot"
            and None not in (r["period"], r["clock"])  # an unknown tick never matches another
            and (nxt["period"], nxt["clock"]) == (r["period"], r["clock"])
            and None not in (r["action_number"], nxt["action_number"])
            and nxt["action_number"] < r["action_number"]
            and shot is not None
            and shot["period"] == r["period"]
            and (shot["event_type"] == "made_shot" or (shot["event_type"] == "free_throw" and shot["_made_ft"]))
        ):
            moves[r["payload_position"]] = nxt["_order_id"]
        if r["event_type"] in ("made_shot", "missed_shot") or (r["event_type"] == "free_throw" and not r["_technical"]):
            shot = r
    return moves


def _free_throw_runs(rows: pl.DataFrame) -> list[tuple[list[dict[str, Any]], int]]:
    """Find runs eligible for ordering before rejecting overlaps across trips."""
    runs: list[tuple[list[dict[str, Any]], int]] = []
    for tick in _ticks(rows, rows.columns):
        if tick[0]["period"] is None or tick[0]["clock"] is None:
            continue  # an unknown period or clock does not place the attempts in one tick
        # an unknown shooter (null or 0 person_id) never joins a trip: two such shooters would share one
        fts = [r for r in tick if r["event_type"] == "free_throw" and not r["_technical"] and r["person_id"]]
        trips = _ft_trips(fts)
        shooters = [trip[0]["person_id"] for trip in trips]
        for trip in trips:
            if shooters.count(trip[0]["person_id"]) > 1:
                continue  # the shooter's attempts split into fragments: N does not rise in typed order, so none moves
            ids = [r["_order_id"] for r in trip]
            if ids == sorted(ids) or sum(_posted_score(r) is not None for r in trip) > 1:
                continue  # listed in attempt order, or the posted scores can judge it (ft_in_typed_order)
            run = _typed_run(tick, trip)
            own = {r["payload_position"] for r in trip}
            if any(
                r["action_number"] is None
                or r["event_type"] == "made_shot"
                or (r["event_type"] == "free_throw" and r["payload_position"] not in own)
                for r in run
            ):
                continue
            runs.append((run, min(r["_order_id"] for r in run)))
    return runs


def _ft_in_trip_order(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``ft_in_trip_order``: ``{payload_position: run anchor action_id}`` per re-sorted row.

    A trip's free throws are shot in attempt order, but ``action_id`` can list them out of it where no posted
    score can say so (0011700007, 2nd 9:47: Exum's missed 2 of 2 is ``actionId`` 146 and his made 1 of 2, 40-23,
    is 147, so the rebound of the miss follows a make). ``ft_in_typed_order`` needs two posted scores to
    move a run, and a missed free throw posts none, so here the attempt number decides, under tight conditions:
    one known shooter's (``person_id`` not null or 0) non-technical "N of M" free throws (M >= 2) in one known
    (period, clock) tick (a null period or clock places nothing in one tick), one trip (the same M,
    N rising in ``action_number`` order, so the typed order agrees with N), listed by ``action_id`` out of that
    order, at most one of them posting a score. The trip then sorts as typed with the rows it spans, as
    ``ft_in_typed_order`` grows a run: the tick's rows typed from its first free throw to its last, plus those
    ``action_id`` lists between them, widened to a fixed point (the team rebound of a missed first attempt lands
    between the two). A run holding a made shot, a row with no ``action_number`` or another free throw is left
    alone, as is a technical free throw (most carry no N), and so is every attempt of a shooter whose tick
    attempts split into more than one trip (typed 2, 1, 3 splits into [2] and [1, 3]; moving [1, 3] alone would
    hide the disagreement). Two trips whose runs share a row (a rebound each spans) both stay as listed, since
    the shared row could follow only one of them. A run then moves only where the live ball backs attempt order
    over the listed one (``_trip_order_is_evidenced``), and every row of a moved run is flagged. Without that
    condition this repair moved 45 trips (141 rows in 28 NBA games); what follows each trip's last attempt
    supported attempt order in 9, ruled it out in 1 (0011700042, 1st 1:22) and fit both orders in the other 35.
    With it, the repair moves those 9 trips: 27 rows in 3 NBA games (0049600063, 0049700045, 0011700007) and
    none in the WNBA. A 2026-12-04 scan of every NBA and WNBA v3 release season (945,134 trips) found
    ``action_number`` out of N order in 226 (none of them moved). Where two posted scores could judge such a
    trip, they follow ``action_id`` order (66 of 72): those feeds post the score in listing order, so a made 1 of
    2 carries a score that already counts the 2 of 2, which is why a trip posting two scores is left to
    ``ft_in_typed_order``.
    """
    cols = ["payload_position", "period", "clock", "event_type", "sub_type", "action_number", "_order_id", "person_id"]
    if any(c not in df.columns for c in [*cols, "score_home", "score_away", "seconds_remaining", "description"]):
        return {}
    text = [pl.col(c).cast(pl.Utf8).fill_null("") for c in ("sub_type", "description")]
    rows = df.select(
        *cols,
        pl.col("score_home").cast(pl.Utf8),
        pl.col("score_away").cast(pl.Utf8),
        pl.concat_str(text).str.contains("(?i)technical").alias("_technical"),
        _ft_result(),
        "seconds_remaining",
    )
    runs = _free_throw_runs(rows)
    # Two trips whose runs share a row (a rebound each run spans) cannot both sort as typed: the row would take
    # whichever anchor came last. Neither moves; disjoint runs move as before.
    claimed = Counter(r["payload_position"] for run, _ in runs for r in run)
    listed = rows.sort(
        ["period", "seconds_remaining", "_order_id", "action_number", "payload_position"],
        descending=[False, True, False, False, False],
        nulls_last=True,
    ).to_dicts()
    moves: dict[int, int] = {}
    for run, anchor in runs:
        if all(claimed[r["payload_position"]] == 1 for r in run) and _trip_order_is_evidenced(listed, run):
            for r in run:
                moves[r["payload_position"]] = anchor
    return moves


def _ft_result() -> pl.Expr:
    """A free throw's known result from its ``description``: "MISS ..." is a miss, a "(N PTS)" tally without it a
    make, neither unknown (null)."""
    desc = pl.col("description").cast(pl.Utf8).fill_null("").str.strip_chars()
    return (
        pl.when(desc.str.starts_with("MISS"))
        .then(pl.lit("miss"))
        .when(desc.str.contains(r"\(\d+ PTS\)"))
        .then(pl.lit("made"))
        .alias("_result")
    )


def _trips_without_evidence(placed: pl.DataFrame, trip_moves: dict[int, int]) -> set[int]:
    """The anchors of the ``ft_in_trip_order`` runs whose attempt order no longer fits the live ball in ``placed``,
    the final order after every repair (``_attempt_order_fits``). Another repair can move a row next to a trip after
    the trip was judged as listed: ``reb_after_its_miss`` can move a rebound after a miss, and the echo pass can place
    a period row at its typed slot."""
    order = placed.select("payload_position", "period", "clock", "event_type", _ft_result()).to_dicts()
    runs: defaultdict[int, list[dict[str, Any]]] = defaultdict(list)
    for r in order:
        if r["payload_position"] in trip_moves:
            runs[trip_moves[r["payload_position"]]].append(r)
    return {
        anchor
        for anchor, run in runs.items()
        if not _attempt_order_fits(order, [r for r in run if r["event_type"] == "free_throw"])
    }


#: Rows that say nothing about whether the ball is live: skipped when reading what follows a free throw.
_NOT_BALL = frozenset({"substitution", "timeout", "foul", "replay", "violation", "other"})


def _next_ball_row(order: list[dict[str, Any]], i: int) -> tuple[dict[str, Any] | None, bool]:
    """The first row after ``order[i]`` in its period that is a ball event (not in ``_NOT_BALL``), and whether the
    read reached a ball row or the period's end (a period row, or the next period). ``(None, False)`` when the frame
    ends first: nothing then says whether the ball was live."""
    # Most reads finish on the next play. Avoid copying the rest of the game.
    for j in range(i + 1, len(order)):
        r = order[j]
        if r["period"] != order[i]["period"] or r["event_type"] == "period":
            return None, True
        if r["event_type"] not in _NOT_BALL:
            return r, True
    return None, False


def _last_attempt_fits(order: list[dict[str, Any]], fts: list[dict[str, Any]]) -> bool | None:
    """Whether the live ball agrees with the trip's last attempt in ``order``: a missed last attempt leaves a live
    ball, so its next ball row is a rebound; a made one does not. None when the frame ends before either is read."""
    at = {r["payload_position"]: i for i, r in enumerate(order)}
    last = max(fts, key=lambda r: at[r["payload_position"]])
    nxt, read = _next_ball_row(order, at[last["payload_position"]])
    if not read:
        return None  # a frame cut after the trip: no row says whether the ball was live
    missed = bool(last["_result"] == "miss")
    rebounded = nxt is not None and bool(nxt["event_type"] == "rebound")
    return missed == rebounded


def _attempt_order_fits(order: list[dict[str, Any]], fts: list[dict[str, Any]]) -> bool:
    """Whether ``order`` fits the live ball around the trip ``fts``: no made attempt is followed, inside its tick, by
    a ball row other than a free throw, and the last attempt fits (``_last_attempt_fits``)."""
    at = {r["payload_position"]: i for i, r in enumerate(order)}
    for ft in fts:
        if ft["_result"] != "made":
            continue
        nxt, _ = _next_ball_row(order, at[ft["payload_position"]])
        if (
            nxt is not None
            and (nxt["period"], nxt["clock"]) == (ft["period"], ft["clock"])
            and nxt["event_type"] != "free_throw"
        ):
            return False
    return _last_attempt_fits(order, fts) is True


def _trip_order_is_evidenced(listed: list[dict[str, Any]], run: list[dict[str, Any]]) -> bool:
    """Whether the live ball backs the order ``ft_in_trip_order`` would give a run over the listed one.

    ``listed`` is the game in listing order; the run sorts as typed at its first listed row. Every attempt's result
    must be known (a ``MISS`` or a ``(N PTS)`` tally): an unknown one is no evidence either way. Then two conditions
    (``_attempt_order_fits``):

    * no made free throw of the run is followed, inside its tick, by a ball row other than a free throw: a rebound
      or another live-ball row right after a make is impossible. No release trip turns on this condition (the 9
      trips the last attempt supports are the 9 that move); edits of real trips test it;
    * the trip's last attempt fits the live ball in attempt order and does not fit it as listed: a missed last
      attempt is followed by a rebound, a made one is not (0011700007, 2nd 9:47: listed, the made 1 of 2 comes last
      and the rebound follows it; in attempt order the missed 2 of 2 comes last and the rebound follows the miss;
      0011700042, 1st 1:22, fails it: in attempt order the made 2 of 2 comes last and the team rebound follows).
      Where both orders fit, or the frame ends after the trip with no row to read, the listed order stands.

    Both orders are read as listed, before the other repairs place their rows. ``_event_order`` then reads attempt
    order again in the final order, after every repair (``_trips_without_evidence``), and a trip that no longer
    fits there stays as listed; in the release that keeps all 9 trips (2026-12-05). A trip need not be complete:
    where the feed lacks its final attempt (a 1 of 3 and 2 of 3 only), the last attempt present is read.
    """
    fts = [r for r in run if r["event_type"] == "free_throw"]
    if any(ft["_result"] is None for ft in fts):
        return False  # an attempt of unknown result: the live ball cannot place it
    own = {r["payload_position"] for r in run}
    first = next(i for i, r in enumerate(listed) if r["payload_position"] in own)
    order = [
        *listed[:first],
        *sorted(run, key=lambda r: (r["action_number"], r["payload_position"])),
        *(r for r in listed[first:] if r["payload_position"] not in own),
    ]
    return _attempt_order_fits(order, fts) and _last_attempt_fits(listed, fts) is False


def _typed_run(tick: list[dict[str, Any]], fts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The rows of ``tick`` that free throws ``fts`` (in ``action_number`` order) span: those typed from the first to
    the last, plus those ``action_id`` lists between them, widened until no further row joins."""
    lo, hi = fts[0]["action_number"], fts[-1]["action_number"]
    run = fts
    while True:  # grow to a fixed point: every row listed inside the run sorts with it
        id_lo, id_hi = min(r["_order_id"] for r in run), max(r["_order_id"] for r in run)
        grown = [
            r
            for r in tick
            if (r["action_number"] is not None and lo <= r["action_number"] <= hi)
            or (r["_order_id"] is not None and id_lo <= r["_order_id"] <= id_hi)
        ]
        if len(grown) == len(run):
            return run
        run = grown


def _ticks(df: pl.DataFrame, cols: list[str]) -> list[list[dict[str, Any]]]:
    """The rows of ``cols`` grouped by (period, clock) tick, in frame order."""
    ticks: defaultdict[tuple[Any, Any], list[dict[str, Any]]] = defaultdict(list)
    for r in df.select(cols).to_dicts():
        ticks[(r["period"], r["clock"])].append(r)
    return list(ticks.values())


#: ``_tie`` values: a moved row sorts just before (``BEFORE``) or just after (``AFTER``) its anchor.
_BEFORE, _IN_PLACE, _AFTER = 0, 1, 2


def _posted_score(r: dict[str, Any]) -> tuple[int, int] | None:
    """A row's posted (home, away) score, or None when it posts none (blank, or the 0-0 of a scoreless row)."""
    try:  # "105", 105, 105.0 and "105.0" all read as 105; a non-integral or blank value posts none
        home, away = float(r["score_home"]), float(r["score_away"])
    except (TypeError, ValueError):
        return None
    if not (home.is_integer() and away.is_integer()):
        return None
    score = (int(home), int(away))
    return None if score == (0, 0) else score


def _running_score(
    plays: list[dict[str, Any]], entering: tuple[int, int] | None, order_id: int | None, *, inclusive: bool
) -> tuple[int, int] | None:
    """The last score posted in ``plays`` (action_id order) before ``order_id`` (through it if ``inclusive``;
    all of them for None), else ``entering``."""
    score = entering
    for p in plays:
        if order_id is None or p["_order_id"] < order_id or (inclusive and p["_order_id"] == order_id):
            score = _posted_score(p) or score
    return score


#: Rows that only echo the score: an Instant Replay review and a period's start or end. Each named
#: repair below places one kind at its typed slot when its posted score proves that slot.
_ECHO_REPAIRS = {"replay": "replay_at_typed_position", "period": "period_row_at_typed_position"}


def _echo_at_typed_position(df: pl.DataFrame, event_type: str) -> dict[int, tuple[int, int]]:
    """Named repairs ``replay_at_typed_position`` (``event_type="replay"``) and ``period_row_at_typed_position``
    (``"period"``): ``{payload_position: (anchor action_id, side)}`` per moved row.

    An Instant Replay row posts the score at the moment it was typed, so it belongs at its typed
    (``action_number``) position among the tick's shots, while its ``action_id`` can list it on the
    other side of them (0021700520, 4th 0:14: the replay is typed 642, before McCollum's two free
    throws 643-644, and carries the pre-trip score 109-105, but ``action_id`` 481 lists it after
    them, 479-480, where the score is 111-105). Inside one (period, clock) tick, a row of
    ``event_type`` that ``action_id`` lists on the wrong side of a shot (a field goal attempt or a
    free throw) typed before or after it gets a typed slot on the side that is out of order: just
    before the earliest-listed shot typed after it when such a shot is listed before it, else just
    after the latest-listed shot typed before it. Only shots anchor
    it, since a foul, timeout or substitution can be typed long after the fact (1022500040, 3rd
    9:31: a timeout typed 586 is listed before both free throws). The row moves only when its
    posted score confirms the typed slot: it equals the running score there and not where
    ``action_id`` puts it. A replay typed after the shots it precedes can be a later edit
    (0022500584, 4th 9:28: the Replay Center row typed 566, after the free throw 550, posts the
    pre-free-throw score 102-93), and there the score keeps it where ``action_id`` lists it. A
    period row is placed the same way (0012200067, end of the 2nd: the end-of-period row typed 335
    posts 63-67, the score before the technical free throw typed 339, but ``action_id`` 249 lists it
    after that free throw, 248). Not flagged when it stays. ``_event_order`` passes the frame with
    ``_order_id`` set to each row's rank in the order the other repairs give, so "listed" and the
    running scores follow that order (a free-throw run the ``action_id`` lists backwards is read as typed).
    """
    cols = ["payload_position", "period", "clock", "seconds_remaining", "event_type", "action_number", "_order_id"]
    if any(c not in df.columns for c in [*cols, "score_home", "score_away"]):
        return {}
    rows = (
        df.select(*cols, pl.col("score_home").cast(pl.Utf8), pl.col("score_away").cast(pl.Utf8))
        .sort(["period", "seconds_remaining", "_order_id"], descending=[False, True, False], nulls_last=True)
        .to_dicts()
    )
    ticks: dict[tuple[Any, Any], list[dict[str, Any]]] = {}
    for r in rows:
        ticks.setdefault((r["period"], r["clock"]), []).append(r)
    moves: dict[int, tuple[int, int]] = {}
    entering: tuple[int, int] | None = None  # the running score as a tick begins
    for tick in ticks.values():
        plays = [r for r in tick if r["event_type"] not in _ECHO_REPAIRS]  # action_id order
        shots = [r for r in plays if r["event_type"] in _SHOTS and r["action_number"] is not None]
        for r in tick:
            posted = _posted_score(r)
            if r["event_type"] != event_type or r["action_number"] is None or posted is None or not shots:
                continue
            before = [s["_order_id"] for s in shots if s["action_number"] < r["action_number"]]
            after = [s["_order_id"] for s in shots if s["action_number"] > r["action_number"]]
            if all(i < r["_order_id"] for i in before) and all(i > r["_order_id"] for i in after):
                continue  # action_id already lists it on the typed side of every shot
            # Anchor against the side that is out of order: an after-typed shot listed first puts the
            # row just before the earliest after-typed shot, otherwise just after the latest before-typed.
            late = any(i < r["_order_id"] for i in after)
            anchor, side = (min(after), _BEFORE) if late else (max(before), _AFTER)
            typed_slot = _running_score(plays, entering, anchor, inclusive=side == _AFTER)
            if posted == typed_slot != _running_score(plays, entering, r["_order_id"], inclusive=False):
                moves[r["payload_position"]] = (anchor, side)
        entering = _running_score(plays, entering, None, inclusive=True)
    return moves


#: A score-echo row is placed against the tick's shots: the rows that change the score or end an attempt.
_SHOTS = frozenset({"made_shot", "missed_shot", "free_throw"})


def _rising(rows: list[dict[str, Any]]) -> bool:
    """Whether the scores ``rows`` post (rows posting none skipped) never fall, home or away."""
    scores = [s for s in map(_posted_score, rows) if s is not None]
    return all(a[0] <= b[0] and a[1] <= b[1] for a, b in pairwise(scores))


def _ft_in_typed_order(df: pl.DataFrame) -> dict[int, int]:
    """Named repair ``ft_in_typed_order``: ``{payload_position: run anchor action_id}`` per re-sorted row.

    Free throws are shot in the order they are typed, but ``action_id`` can list a tick's free throws
    out of that order: a trip in reverse (0011700010, 3rd 0:01.1: Murray's 3 of 3, 2 of 3 and 1 of 3
    are ``actionId`` 358, 359, 360, then the Spurs' rebound of the missed first, 361; ``actionNumber``
    types them 487 1 of 3, 488 rebound, 489 2 of 3, 490 3 of 3), or one shooter's technical after
    another's trip (0022400718, 4th 0:56: the technicals typed 712-713 are listed 516-517, after the
    pair typed 714-715 and listed 514-515), so the posted score runs backwards. When the ``action_id``
    values of a tick's free throws do not rise with their ``action_number``, the run they span (the
    tick's rows typed from the first free throw to the last, plus those ``action_id`` lists between
    them, such as the rebound of a missed attempt or the technical foul itself, widened until every
    row ``action_id`` lists inside the run belongs to it) sorts in
    ``action_number`` order at the earliest ``action_id`` among them, provided the posted scores
    confirm it: they never fall in typed order and do fall in ``action_id`` order. A run holding a
    made shot, or a row with no ``action_number``, is left alone (an and-one free throw typed before
    its basket is not evidence of when it was shot, and an untyped row has no typed slot). Without
    that evidence (misses, or 1996-98 payloads whose posted scores run backwards in typed order too)
    nothing moves. Only the free throws' order is score-confirmed: the rows that post no score (a
    foul, a substitution, a timeout, an ejection) take their typed slot among them because the run
    moves as a whole. Every row of a moved run is flagged.
    """
    cols = ["payload_position", "period", "clock", "event_type", "action_number", "_order_id"]
    if any(c not in df.columns for c in [*cols, "score_home", "score_away"]):
        return {}
    rows = df.select(*cols, pl.col("score_home").cast(pl.Utf8), pl.col("score_away").cast(pl.Utf8))
    moves: dict[int, int] = {}
    for tick in _ticks(rows, rows.columns):
        fts = sorted(
            (r for r in tick if r["event_type"] == "free_throw" and r["action_number"] is not None),
            key=lambda r: r["action_number"],
        )
        ids = [r["_order_id"] for r in fts]
        if ids == sorted(ids):
            continue
        run = _typed_run(tick, fts)
        # A row listed inside the run without a typing position cannot be placed as typed (and a made
        # shot among them could be one the free throws would jump): leave the run as listed.
        if any(r["action_number"] is None or r["event_type"] == "made_shot" for r in run):
            continue
        typed = sorted(run, key=lambda r: r["action_number"])
        if not _rising(typed) or _rising(sorted(run, key=lambda r: r["_order_id"])):
            continue  # the posted score does not confirm the typed order
        anchor = min(r["_order_id"] for r in run)
        for r in run:
            moves[r["payload_position"]] = anchor
    return moves


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def nba_enhanced_pbp(
    game_id: str,
    league_id: str = "00",
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Fetch and parse enhanced v3 play-by-play for a single game.

    Combines a live network call to ``nba_stats_playbyplayv3`` with
    :func:`enhanced_pbp_from_payload` to return a fully normalized
    play-by-play DataFrame.

    Args:
        game_id: Ten-character NBA game identifier (e.g. ``"0022200001"``).
        league_id: League identifier (default ``"00"`` for NBA).  In Phase 1,
            ``playbyplayv3`` and ``boxscoretraditionalv3`` have no ``league_id``
            parameter, so a non-``"00"`` value does not change the pbp or
            boxscore output.  Only ``nba_gamerotation`` (used by
            :func:`~sportsdataverse.nba.nba_lineups.nba_on_court`) forwards
            ``league_id``.  Full WNBA/G-League support is a later phase.
        return_as_pandas: If ``True``, return a :class:`pandas.DataFrame`
            instead of :class:`polars.DataFrame`.

    Returns:
        Polars (or pandas) DataFrame with schema ``ENHANCED_PBP_SCHEMA``.
        Empty or malformed payloads return a zero-row frame (never raises).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_enhanced_pbp import nba_enhanced_pbp
            df = nba_enhanced_pbp("0022200001")
            print(df.shape, df.schema["game_id"])

        Pandas output::

            df_pd = nba_enhanced_pbp("0022200001", return_as_pandas=True)
            print(type(df_pd))

        See Also:
            * `nba_pbp_constants`_ -- schemas and helper functions
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _nba_pbp_constants: sportsdataverse.nba.nba_pbp_constants
        .. _nba_api: https://github.com/swar/nba_api
    """
    payload = _fetch_pbp(game_id, league_id)
    df = enhanced_pbp_from_payload(payload, league_id=league_id)
    if return_as_pandas:
        return _as_pandas(df)
    return df


def _classify_events(df: pl.DataFrame) -> pl.DataFrame:
    """``event_type`` (the ``ACTION_TYPE_EVENT`` slug of ``action_type``) and its boolean ``is_*`` flags."""
    # 1. event_type string slug via ACTION_TYPE_EVENT mapping
    df = df.with_columns(
        pl.col("action_type").cast(pl.Utf8).replace_strict(C.ACTION_TYPE_EVENT, default="other").alias("event_type"),
    )

    # 2. Boolean event-flag columns
    et = pl.col("event_type")
    return df.with_columns(
        (et == "made_shot").alias("is_made_shot"),
        (et == "missed_shot").alias("is_missed_shot"),
        (et == "free_throw").alias("is_free_throw"),
        (et == "rebound").alias("is_rebound"),
        (et == "turnover").alias("is_turnover"),
        (et == "foul").alias("is_foul"),
        (et == "substitution").alias("is_substitution"),
        (et == "jump_ball").alias("is_jump_ball"),
        (et == "timeout").alias("is_timeout"),
        (et == "period").alias("is_period"),
    )


#: ``person_id`` the feed's plays give a player whom every box score lists under another id. The WNBA's 1997 and 1998
#: plays call Penny Moore 100069 ("McCray, Nikki ("); the box scores of the same games list her as 100374, and
#: Nikki McCray herself is 100198. Under both ids she would hold two of her side's five spots. Three 2013 games' plays
#: call Chelsea Hopkins (203563) 1962936717, and one play of 1020800187 calls Val Berezhynska (201491) 1962936173.
#: No other player's plays since 2006 carry an id the box score lacks. In the NBA's 1996-97 plays Golden State's Melvin
#: Booker (511) is 775 in 14 games, and Sacramento's Lionel Simmons (1489) is 471 in game 0029600021. Replay rulings
#: carry the same small numbers without a team, and mean somebody else, so only rows with a team are changed.
_PLAY_ID_FIXES = {100069: 100374, 1962936717: 203563, 1962936173: 201491, 775: 511, 471: 1489}


def enhanced_pbp_from_payload(payload: dict[str, Any], *, league_id: str = "00") -> pl.DataFrame:
    """Ingest, normalize, classify, and order v3 play-by-play actions.

    Flattens ``payload["game"]["actions"]``, snake-cases columns via
    ``underscore()``, parses ``seconds_remaining`` from ISO 8601 clock,
    casts ID columns to their canonical dtypes, derives ``event_type``
    string slugs via ``ACTION_TYPE_EVENT``, adds boolean ``is_*`` event
    flag columns, and assigns a deterministic ``order_index`` via the event-order
    policy: ``period asc → seconds_remaining desc → action_id asc``, plus eight named
    repairs, each named in the moved row's ``order_repair``: ``sub_before_last_ft`` (a
    substitution typed between a trip's free throws sorts just before its last one, unless it is the
    shooter's own),
    ``putback_reb_before_make`` (a player's rebound typed before their own putback, which
    ``action_id`` places after it, sorts just before the made shot), ``reb_after_its_miss`` (a
    player's rebound that ``action_id`` lists just before a missed shot typed before it, while the
    last shot before it is a make, sorts just after the miss), ``replay_at_typed_position``
    (an Instant Replay row that ``action_id`` lists on the wrong side of a shot typed before or
    after it sorts at its typed slot, when its posted score confirms that slot),
    ``period_row_at_typed_position`` (the same for a period's start or end row) and
    ``ft_in_typed_order`` (a tick's free throws that ``action_id`` lists out of typed order sort as
    typed, with the rows between them, when the free throws' posted scores confirm it) and
    ``ft_in_trip_order`` (one shooter's trip that ``action_id`` lists out of attempt order, typed in
    it, sorts as typed with the rows it spans when at most one attempt posts a score and the live ball backs
    attempt order: the last attempt as typed fits what follows it, a miss a rebound and a make none, and the
    last attempt as listed does not), and last ``own_sub_after_own_events`` (a substitution sorts after its
    outgoing player's own shots, free throws, rebounds and turnovers at its clock, unless he comes back
    on at that clock).

    A G League overtime or fourth quarter with no clock (every play at ``PT00M00.00S``: nearly all overtimes since
    2022-23 and the fourth quarter of 31 cup games that season) keeps the provider's order and gets a null ``seconds_remaining``; one that counts down from 99:00 gets the seconds left
    until its last play.

    Args:
        payload: Raw ``playbyplayv3`` dict from stats.nba.com.
        league_id: League identifier (default ``"00"`` for NBA). Currently unused;
            reserved for G-League (``"20"``) and Summer League (``"15"``) support.

    Returns:
        Polars DataFrame with schema ``ENHANCED_PBP_SCHEMA``, ending with the shared play descriptors
        (:func:`~sportsdataverse.nba.nba_v3_descriptors.add_v3_descriptors`). Empty actions array
        returns a zero-row frame with the documented schema (never raises).

    Example:
        Quick start::

            from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
            import json
            with open("playbyplayv3.json") as f:
                payload = json.load(f)
            df = enhanced_pbp_from_payload(payload)
            print(df.shape, df.schema["game_id"])

        Filter by clock time::

            row = df.filter(pl.col("clock") == "PT08M24.00S").head(1)
            print(row["seconds_remaining"][0])  # ~504.0 seconds

        See Also:
            * `nba_pbp_constants`_ -- schemas and helper functions
            * `nba_api`_ -- reference Python client for stats.nba.com

        .. _nba_pbp_constants: sportsdataverse.nba.nba_pbp_constants
        .. _nba_api: https://github.com/swar/nba_api
    """
    actions = (((payload or {}).get("game") or {}).get("actions")) or []
    if not actions:
        return pl.DataFrame(schema=C.ENHANCED_PBP_SCHEMA)

    game_id = (payload.get("game") or {}).get("gameId") or payload.get("gameId")
    df = pl.DataFrame(actions, infer_schema_length=None).with_row_index("payload_position")

    # Snake-case columns; payload_position = raw actions[] order (sort tiebreak)
    df = df.rename({c: underscore(c) for c in df.columns})
    # 11 games of 2000-01 pad actionType to 40 characters ("Foul" + 36 blanks) and subType to " ": unstripped,
    # every action maps to "other" and the possession engine sees one possession per period
    df = df.with_columns(
        pl.col(c).cast(pl.Utf8).str.strip_chars() for c in ("action_type", "sub_type") if c in df.columns
    )

    # Cast IDs and parse clock; add game_id
    df = df.with_columns(
        pl.lit(str(game_id)).alias("game_id"),
        pl.col("action_number").cast(pl.Int64),
        pl.col("period").cast(pl.Int64),
        pl.when(pl.col("team_id").cast(pl.Int64) > 0)
        .then(pl.col("person_id").cast(pl.Int64).replace(_PLAY_ID_FIXES))
        .otherwise(pl.col("person_id").cast(pl.Int64)),
        pl.col("team_id").cast(pl.Int64),
        C.iso_clock_to_seconds(pl.col("clock")).alias("seconds_remaining"),
    )

    df = set_untimed_clock(_classify_events(_name_heave_blockers(df)))
    return add_v3_descriptors(restore_feed_clock(_event_order(df)))


def _name_heave_blockers(df: pl.DataFrame) -> pl.DataFrame:
    """Give a block its player where the feed sends none.

    Since 2025-26 a missed heave belongs to the team ("ROCKETS Heave"), and a block on one comes with ``person_id``
    0 and no name; the box score still credits it. The text names the blocker ("Castle BLOCK (1 BLK)"), so the row
    takes the ids of the one player of the game listed under that name; with two, it stays as it is.
    """
    cols = ("person_id", "team_id", "player_name", "description")
    if any(c not in df.columns for c in cols):
        return df
    blocker = pl.col("description").str.extract(r"^(.+) BLOCK \(")
    nameless = (pl.col("person_id") == 0) & blocker.is_not_null()
    people = (
        df.filter(pl.col("person_id") > 0, pl.col("team_id") > 0, pl.col("player_name").fill_null("") != "")
        .select(_blocker="player_name", _person="person_id", _team_of="team_id")
        .unique()
        .filter(pl.len().over("_blocker") == 1)
    )
    return (
        df.with_columns(_blocker=pl.when(nameless).then(blocker))
        .join(people, on="_blocker", how="left", maintain_order="left")
        .with_columns(
            person_id=pl.coalesce("_person", "person_id"),
            team_id=pl.coalesce("_team_of", "team_id"),
            player_name=pl.when(pl.col("_person").is_not_null()).then("_blocker").otherwise("player_name"),
        )
        .drop("_blocker", "_person", "_team_of")
    )


def _event_order(df: pl.DataFrame) -> pl.DataFrame:
    """Sort one game's actions into the event order and add ``order_index`` and ``order_repair``.

    Event-order policy (O-A, 2026-12-03): period asc → seconds_remaining desc → action_id asc (the
    provider's placement; action_number is the typing order), plus the named repairs
    ``sub_before_last_ft``, ``putback_reb_before_make``, ``reb_after_its_miss``, ``replay_at_typed_position``,
    ``period_row_at_typed_position``, ``ft_in_typed_order``, ``ft_in_trip_order`` and, last,
    ``own_sub_after_own_events``, flagged in ``order_repair``. A payload without action_id orders on action_number. An event-type priority
    tiebreak was empirically DISPROVEN (worse pbpstats agreement): never add one. Expects
    ``payload_position`` (a unique row key, the last tiebreak) and drops it. ``sportsdataverse.basketball.espn_v3_placement`` also orders
    one game's published v3 release rows with it, since a release's ``order_index`` can predate a repair. An
    ``ft_in_trip_order`` trip is kept only while its attempt order fits the live ball in the final order too.
    """
    has_id = "action_id" in df.columns and df["action_id"].null_count() == 0
    df = df.with_columns((pl.col("action_id") if has_id else pl.col("action_number")).cast(pl.Int64).alias("_order_id"))
    sub_moves = _sub_before_last_ft(df)
    reb_moves = _putback_reb_before_make(df)  # rebounds, never subs: the two never move the same row
    # A rebound typed after the miss it precedes sorts after it (the putback repair, if it claims the row, wins).
    miss_moves = {p: a for p, a in _reb_after_its_miss(df).items() if p not in reb_moves}
    # The free-throw runs last, so they win: a sub typed inside a reversed run takes the run's typed order
    # instead. A score-confirmed run (ft_in_typed_order) wins over a trip ordered by attempt number.
    trip_moves = _ft_in_trip_order(df)
    ft_moves = _ft_in_typed_order(df)
    while True:
        placed, repairs = _placed(df, sub_moves, reb_moves, miss_moves, trip_moves, ft_moves)
        # A trip is judged as listed; keep it only while its attempt order still fits the live ball in the final
        # order. Dropping one can move rows another trip reads, so judge again until none drops.
        lost = _trips_without_evidence(placed, trip_moves) if trip_moves else set()
        if not lost:
            break
        trip_moves = {p: a for p, a in trip_moves.items() if a not in lost}
    # Last: a sub goes after its outgoing player's own rows in its tick, read in the final order.
    placed = placed.with_columns(pl.int_range(pl.len(), dtype=pl.Int64).alias("_order_id"))
    own = _own_sub_after_own_events(placed)
    if own:
        placed = _place(placed, {p: (a, _AFTER) for p, a in own.items()})
        repairs |= dict.fromkeys(own, "own_sub_after_own_events")
    return (
        placed.with_columns(
            pl.col("payload_position")
            .replace_strict(repairs, default=pl.lit(None, pl.Utf8), return_dtype=pl.Utf8)
            .alias("order_repair")
        )
        .with_row_index("order_index")
        .with_columns(pl.col("order_index").cast(pl.Int64))
        .drop("payload_position", "_order_id", "_anchor", "_tie")
    )


def _placed(
    df: pl.DataFrame,
    sub_moves: dict[int, int],
    reb_moves: dict[int, int],
    miss_moves: dict[int, int],
    trip_moves: dict[int, int],
    ft_moves: dict[int, int],
) -> tuple[pl.DataFrame, dict[int, str]]:
    """``df`` in the event order the first-stage moves and then the replay and period rows give, with each moved
    row's repair label (``{payload_position: name}``)."""
    runs = trip_moves | ft_moves
    moves: dict[int, tuple[int, int]] = (
        {p: (a, _BEFORE) for p, a in {**sub_moves, **reb_moves}.items()}
        | {p: (a, _AFTER) for p, a in miss_moves.items()}
        | {p: (a, _BEFORE) for p, a in runs.items()}
    )
    repairs = (
        dict.fromkeys(sub_moves, "sub_before_last_ft")
        | dict.fromkeys(reb_moves, "putback_reb_before_make")
        | dict.fromkeys(miss_moves, "reb_after_its_miss")
        | dict.fromkeys(trip_moves, "ft_in_trip_order")
        | dict.fromkeys(ft_moves, "ft_in_typed_order")
    )
    # The replay and period rows are placed second, against the order the repairs above give (each row's
    # rank in it becomes its _order_id), so a score-echo row lands among a free-throw run as typed. A row
    # a free-throw run already took keeps the run's order.
    df = _place(df, moves).with_columns(pl.int_range(pl.len(), dtype=pl.Int64).alias("_order_id"))
    moves = {}
    for event_type, name in _ECHO_REPAIRS.items():  # replay and period rows: never the same row
        m = {p: v for p, v in _echo_at_typed_position(df, event_type).items() if p not in runs}
        moves |= m
        repairs |= dict.fromkeys(m, name)
    return _place(df, moves), repairs


def _place(df: pl.DataFrame, moves: dict[int, tuple[int, int]]) -> pl.DataFrame:
    """Sort ``df`` into the event order with ``moves`` (``{payload_position: (anchor _order_id, side)}``) applied.

    A moved row sorts just before its anchor (the last FT, the made shot, the earliest row of a
    free-throw run or trip) or, for a rebound typed after its miss or a replay or period row typed
    after a shot, just after it. Rows sharing an
    anchor and side keep action_number order: a free-throw run sorts as typed.
    """
    return df.with_columns(
        pl.col("payload_position")
        .replace_strict({p: a for p, (a, _) in moves.items()}, default=pl.col("_order_id"), return_dtype=pl.Int64)
        .alias("_anchor"),
        pl.col("payload_position")
        .replace_strict({p: s for p, (_, s) in moves.items()}, default=_IN_PLACE, return_dtype=pl.Int64)
        .alias("_tie"),
    ).sort(
        ["period", "seconds_remaining", "_anchor", "_tie", "action_number", "payload_position"],
        descending=[False, True, False, False, False, False],
    )
