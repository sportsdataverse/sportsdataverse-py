"""Reconcile ESPN running scores using the play log, scoring events and final totals."""

from __future__ import annotations

import logging
import re
from typing import Any, NamedTuple

import polars as pl

from sportsdataverse.cfb.model_vars import CFB_ESPN_TRY_ON_TD_ROW_FROM

logger = logging.getLogger("sdv.cfb_pbp")


class _ScoreEvent(NamedTuple):
    play_index: int
    side: int
    points: int
    board_gain: int | None


def _repair_scores(scores: list, scoring: list, final: int | None) -> list:
    """One team's per-row score with ESPN's feed errors replaced by the last accepted score (see the call site).

    A change is confirmed when the next two rows repeat it; past the last row the header's final
    score stands in, and a missing value on either side does not count against it. An unconfirmed
    drop is reverted, and so is a rise on a non-scoring row that is unconfirmed or that the feed
    takes back later (its next change is a drop below it). Each row is judged against the last
    accepted score, not the feed's previous row, so a reverted row never re-seeds the error.

    When the feed ends off the final, the final also counts as the change after the last row, so
    a rise that lasts to the end of the game above it is taken back (401752730: a field goal booked
    again on the next kickoff, 34-9 on every later row of a 31-9 game). That repair is kept only
    when it ends on the final: a feed that missed a scoring flag as well would otherwise lose a
    real score too (400934543 ends 35-49 in a 35-42 game and would end 35-35).
    """
    if scores and final is not None and scores[-1] is not None and scores[-1] != final:
        out = _repair_pass(scores, scoring, final, final)
        if out[-1] == final:
            return out
    return _repair_pass(scores, scoring, final, None)


def _repair_pass(scores: list, scoring: list, final: int | None, after_last: int | None) -> list:
    """One pass of :func:`_repair_scores`; ``after_last`` is the feed's change after its last row, if any."""
    n = len(scores)
    # the feed's next value that differs from each row's (None when it never changes again)
    next_change: list[int | None] = [None] * n
    if n:
        next_change[-1] = after_last
    for i in range(n - 2, -1, -1):
        next_change[i] = scores[i + 1] if scores[i + 1] != scores[i] else next_change[i + 1]
    ahead = [*scores[1:], final, final]
    out, prev = [], None
    for i, (cur, is_scoring) in enumerate(zip(scores, scoring)):
        if cur is not None and prev is not None:
            confirmed = all(a is None or a == cur for a in ahead[i : i + 2])
            following = next_change[i]
            taken_back = following is not None and following < cur
            if (cur < prev and not confirmed) or (cur > prev and is_scoring is False and (not confirmed or taken_back)):
                cur = prev
        out.append(cur)
        if cur is not None:
            prev = cur
    return out


_SCORE_POINTS = {"FG": 3, "SF": 2, "D2P": 2}


def _try_points(value: int | str | None, text: str) -> int:
    """A touchdown's try: ESPN's pointAfterAttempt value, else the scoring summary's "(... Kick)" note."""
    if value is not None:
        return int(value)
    note = text[text.rfind("(") :] if "(" in text else ""
    if not note or re.search(r"(?i)\b(?:fail(?:ed)?|block(?:ed)?|miss(?:ed)?|no good)\b", note):
        return 0
    return 2 if re.search(r"(?i)\b(?:two|2-?p(?:oin)?t|conversion)\b", note) else 1


def _score_dropped(scores: list) -> bool:
    """Detect a rollback left by the short-glitch repair, ignoring missing rows."""
    previous = None
    for value in scores:
        if value is not None:
            if previous is not None and value < previous:
                return True
            previous = value
    return False


def _summary_gain(play: dict, previous: tuple, side: int, points: int, touchdown: bool) -> int | None:
    """Validate one cumulative scoring transition against its credited team and play type."""
    current = (play.get("homeScore"), play.get("awayScore"))
    if not all(type(score) is int for score in current) or current[1 - side] != previous[1 - side]:
        return None
    gain = current[side] - previous[side]
    return gain if gain in ((6, 7, 8) if touchdown else (points,)) else None


def _misplaced_scores(home: list, away: list, scoring: list) -> set[int]:
    """Find persistent FG/TD-sized changes booked on non-scoring rows."""
    return {
        i
        for scores in (home, away)
        for i, (before, after) in enumerate(zip([0, *scores[:-1]], scores, strict=True))
        if scoring[i] is False and before is not None and after is not None and after - before in (3, 6, 7, 8)
    }


def _same_events(home: list, away: list, rebuilt: tuple, misplaced: set[int], scoring: list) -> bool:
    """Only change timing. Both timelines must visit exactly the same boards in order."""

    def events(h: list, a: list) -> list[tuple[int, tuple[int, int]]]:
        boards = [(0, 0), *zip(h, a, strict=True)]
        return [(i, board) for i, board in enumerate(boards[1:]) if board != boards[i]]

    old, new = events(home, away), events(*rebuilt)
    return len(old) == len(new) and all(
        before == after and (i == j or (i in misplaced and scoring[j] is True))
        for (i, before), (j, after) in zip(old, new, strict=True)
    )


def _scores_from_scoring_plays(
    ids: list,
    pat_values: list,
    scoring_plays: list[dict[str, Any]] | None,
    home_id: int | str | None,
    away_id: int | str | None,
    finals: tuple,
    *,
    rulings: list | None = None,
) -> tuple[list[int], list[int]] | None:
    """Rebuild the running scores only when the summary accounts for both header totals.

    For a midgame drop (rulings supplied), require one-to-one events in play order. Prefer
    the cumulative summary if every transition is legal. Otherwise rely on the event points
    for the whole game, as in the existing off-final repair. Never mix the two timelines.
    """
    if not scoring_plays or home_id is None or away_id is None or str(home_id) == str(away_id):
        return None
    pos = {str(i): k for k, i in enumerate(ids)}
    teams = {str(home_id): 0, str(away_id): 1}
    events: list[_ScoreEvent] = []
    previous: tuple[int | None, int | None] = (0, 0)
    valid_board = rulings is not None
    for sp in scoring_plays:
        k, side = pos.get(str(sp.get("id"))), teams.get(str((sp.get("team") or {}).get("id")))
        if k is None or side is None:
            return None
        kind = (sp.get("scoringType") or {}).get("abbreviation")
        text = sp.get("text") or ""
        points = 6 + _try_points(pat_values[k], text) if kind == "TD" else _SCORE_POINTS.get(kind or "")
        if rulings is not None:
            if len(pos) != len(ids) or (events and k <= events[-1].play_index):
                return None
            if kind == "TD" and re.search(r"(?i)touchdown nullified\b.*\bno play\b", rulings[k] or ""):
                points = 0  # overturned TD still listed in the summary (401866447638)
                valid_board = False
            elif kind == "TD" and re.search(r"(?i)\bconversion failed\)", text):
                points = 6  # pointAfterAttempt.value can be the attempted two (401858308397)
            elif kind is None and (sp.get("type") or {}).get("text") in ("Two Point Rush", "Two Point Pass"):
                points = 2  # standalone overtime try (401866418877)
        if points is None:
            return None
        gain = _summary_gain(sp, previous, side, points, kind == "TD") if valid_board else None
        valid_board = gain is not None
        previous = (sp.get("homeScore"), sp.get("awayScore"))
        events.append(_ScoreEvent(k, side, points, gain))
    return _score_timeline(ids, events, finals, use_board=valid_board and previous == finals)


def _score_timeline(
    ids: list, events: list[_ScoreEvent], finals: tuple, *, use_board: bool
) -> tuple[list[int], list[int]] | None:
    """Apply one scoring source to every event and verify both final totals."""
    gains = [[0, 0] for _ in ids]
    for k, side, points, gain in events:
        if use_board:
            assert gain is not None  # Every transition was validated by _summary_gain.
            points = gain
        gains[k][side] += points
    home, away, h, a = [], [], 0, 0
    for gh, ga in gains:
        h, a = h + gh, a + ga
        home.append(h)
        away.append(a)
    return (home, away) if ids and (h, a) == finals else None


def _needs_score_attribution(df: pl.DataFrame, home: list, away: list, scoring: list) -> bool:
    """Flag delayed credits and scoring rows without any score change."""
    if "period.number" not in df.columns or df["period.number"].max() is None:
        return False
    return any(
        (flag is True and (h, a) == (prev_h, prev_a)) or (flag is False and (h, a) != (prev_h, prev_a))
        for flag, h, a, prev_h, prev_a in zip(scoring, home, away, [0, *home[:-1]], [0, *away[:-1]], strict=True)
    )


def _verified_event_scores(
    df: pl.DataFrame, summary: list[dict[str, Any]] | None, finals: tuple
) -> tuple[list[int], list[int]] | None:
    """Recompute a complete ledger when off-event credits split or combine scores.

    Require every scoring row exactly once in summary order. Use event
    values throughout, never a mixture of points and cumulative boards.
    """
    if not summary or "pointAfterAttempt.value" not in df.columns:
        return None
    ids = df["id"].to_list()
    rows = [i for i, flag in enumerate(df["scoringPlay"]) if flag]
    if len(set(ids)) != len(ids) or [str(ids[i]) for i in rows] != [str(e.get("id")) for e in summary]:
        return None
    if df["period.number"].max() > 4 and not _single_ot_field_goal(df, rows, summary, finals):
        return None
    teams = [str(df[key][0]) for key in ("homeTeamId", "awayTeamId")]
    events: list[_ScoreEvent] = []
    for i, event in zip(rows, summary, strict=True):
        team = str((event.get("team") or {}).get("id"))
        points = _confirmed_score_value(df, i, event)
        if team not in teams or points is None:
            return None
        events.append(_ScoreEvent(i, teams.index(team), points, None))
    return _score_timeline(ids, events, finals, use_board=False)


def _single_ot_field_goal(
    df: pl.DataFrame, rows: list[int], summary: list[dict[str, Any]], finals: tuple[int, int]
) -> bool:
    """Allow regulation credit repairs if a lone OT field goal breaks a verified tie (401866454)."""
    periods = df["period.number"]
    if len(rows) < 2 or periods.max() != 5 or [i for i in rows if periods[i] == 5] != rows[-1:]:
        return False
    previous = summary[-2]
    winner = "homeTeamId" if finals[0] > finals[1] else "awayTeamId"
    return (
        str((summary[-1].get("team") or {}).get("id")) == str(df[winner][0])
        and (summary[-1].get("homeScore"), summary[-1].get("awayScore")) == finals
        and (summary[-1].get("scoringType") or {}).get("abbreviation") == "FG"
        and abs(finals[0] - finals[1]) == 3
        and previous.get("homeScore") == previous.get("awayScore") == min(finals)
        and df["type.text"][rows[-1]] == "Field Goal Good"
    )


def _confirmed_score_value(df: pl.DataFrame, i: int, event: dict[str, Any]) -> int | None:
    kind = (event.get("scoringType") or {}).get("abbreviation")
    text = df["text"][i] or ""
    if re.search(r"(?i)\b(nullified|no play|overturned)\b", text):
        return None
    if kind != "TD":
        return _SCORE_POINTS.get(kind or "")
    # SMU at Syracuse (401858278499): a later pass conversion was
    # appended to a made kick. Only count the kick when the play text
    # explicitly records it and the complete ledger balances.
    pat = df["pointAfterAttempt.value"][i]
    # A failed conversion can carry the attempted value in the PAT field.
    if pat == 2 and re.search(r"(?i)\bconversion failed\)", text):
        return 6
    if pat == 2 and re.search(r"(?i)\bkick attempt good\b.*\bpass attempt successful\b", text):
        return 7
    if pat not in (0, 1, 2):
        return None
    return 6 + int(pat)


def _credit_bundled_conversion(df: pl.DataFrame, home: list, away: list) -> None:
    """Move a delayed two from kickoff onto an explicitly successful bundled TD.

    UAB-ECU (401862800748) carries six through a timeout, then eight on the kick.
    Attempt value alone is insufficient: ESPN also records two on failed tries.
    """
    if "pointAfterAttempt.value" not in df.columns:
        return
    made = (
        (pl.col("pointAfterAttempt.value") == 2)
        & pl.col("scoringPlay")
        & pl.col("type.text").is_in(["Passing Touchdown", "Rushing Touchdown"])
        & pl.col("text").str.contains(r"(?i)for two-point conversion\)\s*$")
        & ~pl.col("text").str.contains(r"(?i)failed|no good|no play|nullified")
    )
    for i in df.select(made.arg_true()).to_series():
        team = df["start.team.id"][i]
        if team is None:
            continue
        j = i + 1
        while j < df.height and df["type.text"][j] == "Timeout":
            j += 1
        if (
            j == df.height
            or df["type.text"][j] != "Kickoff"
            or df["scoringPlay"][j] is not False
            or df["period.number"][j] != df["period.number"][i]
            or str(df["start.team.id"][j]) != str(team)
        ):
            continue
        for side, scores, other in (("home", home, away), ("away", away, home)):
            previous = scores[i - 1] if i else 0
            opponent = other[i - 1] if i else 0
            if (
                str(team) == str(df[side + "TeamId"][i])
                and previous is not None
                and opponent is not None
                and scores[j] == previous + 8
                and all(x == previous + 6 for x in scores[i:j])
                and all(x == opponent for x in other[i : j + 1])
            ):
                scores[i:j] = [scores[j]] * (j - i)


_OVERTIME_TRY = re.compile(r"(?i)\bextra point\b|\btwo[- ]point\b")


def _overtime_row_points(kind: str, text: str, scored: bool | None) -> int | None:
    """Points an overtime row states for its offense when tries are their own rows; None when it cannot be told."""
    if re.search(r"(?i)\btwo[- ]point\b", text):
        return 2 if scored else 0
    if kind in ("Extra Point Good", "Extra Point Missed"):
        return 1 if scored else 0
    if not scored:
        return 0
    if kind == "Field Goal Good":
        return 3
    offense = kind in ("Rush", "Pass Completion", "Pass Reception", "Rushing Touchdown", "Passing Touchdown")
    if offense and re.search(r"(?i)\btouchdown\b", text) and not re.search(r"(?i)\b(?:fumble|intercept|return)", text):
        return 6
    return None


def _credit_overtime_scores(df: pl.DataFrame, home: list, away: list) -> None:
    """Put each overtime score on its own row, through 2013, when the plays account for the final exactly.

    ESPN's overtime board ran early or late in those seasons, so a made kick could move nothing or seven points:
    313230070 shows Utah State's try at 42-35 before and after the kick, and 322590096 shows Kentucky's seven on
    the touchdown. The board is replaced only when regulation ended tied and the plays' own points (six, three, and
    one or two for a try after its own touchdown) carry that tie to both header totals. Otherwise the feed stands:
    333200077 files Northwestern's kick and field goal before the touchdown, and its board is right row by row.
    """
    overtime = df["period.number"].fill_null(0) >= 5
    if not overtime.any() or (df["season"].max() or CFB_ESPN_TRY_ON_TD_ROW_FROM) >= CFB_ESPN_TRY_ON_TD_ROW_FROM:
        return
    first = overtime.arg_max() or 0
    if first == 0 or home[first - 1] is None or home[first - 1] != away[first - 1]:
        return
    board = [home[first - 1], away[first - 1]]
    rebuilt = []
    awaiting_try = None  # the team whose touchdown has had no try yet
    rows = df[first:].select("type.text", "text", "scoringPlay", "start.pos_team.id", "homeTeamId", "awayTeamId")
    for kind, text, scored, team, home_id, away_id in rows.iter_rows():
        points = _overtime_row_points(kind or "", text or "", scored)
        if points is None or (points and team not in (home_id, away_id)):
            return
        is_try = bool(_OVERTIME_TRY.search(f"{kind} {text}"))
        if is_try and team != awaiting_try:
            points = 0  # a repeated copy filed ahead of its touchdown (312742426); a real one leaves the total short
        elif points and not is_try and awaiting_try is not None:
            return
        if is_try or points:
            awaiting_try = team if points == 6 else None
        if points:
            board[0 if team == home_id else 1] += points
        rebuilt.append(tuple(board))
    if tuple(board) == (df["homeFinalScore"].max(), df["awayFinalScore"].max()):
        home[first:] = [h for h, _ in rebuilt]
        away[first:] = [a for _, a in rebuilt]


_TOUCHDOWN = r"(?i)touchdown|\bTD\b"
_TRY = r"(?i)extra point|two.?point|\b2.?p(?:oin)?t\b|conversion (?:attempt|good|failed)"
_FIELD_GOAL = r"(?i)field goal|\bFG\b"
_SAFETY = r"(?i)\bsafety\b"
_NULLIFIED = r"(?i)no play|nullified|overturned"
_NO_GOOD = r"(?i)\bmiss(?:ed)?\b|no good|\bfailed\b|blocked (?:field goal|FG)\b|\b(?:field goal|FG)\W+(?:is )?block"
#: what a scoring play can add; a try adds nothing when its points already show on the touchdown
_GAINS = {"touchdown": (6, 7, 8), "try": (0, 1, 2), "field goal": (3,), "safety": (2,), "score": (2, 3, 6, 7, 8)}


def _quarter_starts(header: dict[str, Any] | None) -> dict[int, tuple[int, int]]:
    """The (home, away) score each quarter started at, from the header's line score; empty when it is not whole."""
    points = {}
    for team in ((header or {}).get("competitions") or [{}])[0].get("competitors") or []:
        quarters = [str(q.get("displayValue")) for q in team.get("linescores") or []]
        if len(quarters) < 4 or not all(q.isdigit() for q in quarters):
            return {}
        if sum(map(int, quarters)) != int(team.get("score") or -1):
            return {}
        points[team.get("homeAway")] = [int(q) for q in quarters]
    if set(points) != {"home", "away"}:
        return {}
    return {q: (sum(points["home"][: q - 1]), sum(points["away"][: q - 1])) for q in range(1, 5)}


def _hold_back_early_points(
    df: pl.DataFrame, home: list, away: list, starts: dict[int, tuple[int, int]]
) -> tuple[list, list]:
    """Through 2013, take a later score's points off the regulation plays before it.

    ESPN's older boards often show a score too soon: 273210166 has New Mexico State's touchdown on the 23 plays
    before it. The scoring plays are followed from 0-0 for as long as each adds what its kind of score can; from the
    first that does not, the feed stands. A play that shows a coming scoring play's board gets the last score before
    it, unless that is less than the quarter started at (``starts``) or its drive is later than the scoring
    play's: then the scoring play is what is out of place. 252462426 files a field goal of the second quarter
    again in the third.
    """
    if not {"period.number", "drive.id"} <= set(df.columns):
        return home, away
    if (df["season"].max() or CFB_ESPN_TRY_ON_TD_ROW_FROM) >= CFB_ESPN_TRY_ON_TD_ROW_FROM:
        return home, away
    words = pl.concat_str("type.text", "text", separator=" ", ignore_nulls=True)
    good = words.str.contains(_NO_GOOD) == False
    kind = (
        pl.when(words.str.contains(_TOUCHDOWN))
        .then(pl.lit("touchdown"))
        .when(good & words.str.contains(_TRY))
        .then(pl.lit("try"))
        .when(good & words.str.contains(_FIELD_GOAL))
        .then(pl.lit("field goal"))
        .when(good & words.str.contains(_SAFETY))
        .then(pl.lit("safety"))
    )
    rows = df.select(
        pl.when(pl.col("scoringPlay").fill_null(False) == True)
        .then(kind.fill_null("score"))
        .when(words.str.contains(_NULLIFIED) == False)
        .then(kind),
        pl.col("drive.id").cast(pl.Utf8).cast(pl.Int64, strict=False).alias("drive"),
        "period.number",
    ).rows()
    boards = list(zip(home, away, strict=True))

    def gain(board: tuple, last: tuple) -> int | None:
        """The points one team added, or None when a score is missing, fell, or moved for both teams."""
        if None in board or min(moved := (board[0] - last[0], board[1] - last[1])) != 0:
            return None
        return max(moved)

    coming, last, before = [], (0, 0), None
    for board, (scored, drive, _) in zip(boards, rows, strict=True):
        if scored:
            if gain(board, last) not in _GAINS[scored]:
                break
            coming.append((board, drive))
            last, before = board, scored
        elif before == "touchdown" and gain(board, last) in (1, 2):  # its try has no row of its own
            last = board
    out, last, before = [], (0, 0), None
    for board, (scored, drive, period) in zip(boards, rows, strict=True):
        if scored and coming:
            last, before = coming.pop(0)[0], scored
        elif (scored_in := next((d for later, d in coming if later == board), None)) is None:
            if before == "touchdown" and gain(board, last) in (1, 2):
                last = board
        elif period in (1, 2, 3, 4) and drive is not None and drive <= scored_in:
            start = starts.get(period, (0, 0))
            if last[0] >= start[0] and last[1] >= start[1]:
                board = last
        out.append(board)
    return [h for h, _ in out], [a for _, a in out]


def _repaired_scores(
    play_df: pl.DataFrame, scoring_plays: list[dict[str, Any]] | None, game_id: int | str
) -> tuple[list, list]:
    """Return the (home, away) running-score lists, repaired against the header final.

    ``_repair_scores`` first; when the result drops, ends off the final or misplaces a score, rebuild from ESPN's
    ``scoringPlays`` only if they account for the final. Otherwise retain the repaired feed.
    """
    finals = (play_df["homeFinalScore"].max(), play_df["awayFinalScore"].max())
    scoring = play_df["scoringPlay"].to_list()
    home = _repair_scores(play_df["homeScore"].to_list(), scoring, finals[0])
    away = _repair_scores(play_df["awayScore"].to_list(), scoring, finals[1])
    if home and None not in finals:
        # 401864537 ends correctly, but a penalty undoes a TD for seven rows.
        # A running maximum would also keep phantom points on overturned scores.
        off_final = (home[-1], away[-1]) != finals
        dropped = _score_dropped(home) or _score_dropped(away)
        timing_only = not off_final and not dropped
        misplaced = _misplaced_scores(home, away, scoring) if timing_only else set()
        if timing_only and _needs_score_attribution(play_df, home, away, scoring):
            verified = _verified_event_scores(play_df, scoring_plays, finals)
            if verified is not None:
                return verified
        if timing_only and not misplaced:
            return home, away
        pat = (
            play_df["pointAfterAttempt.value"].to_list()
            if "pointAfterAttempt.value" in play_df.columns
            else [None] * play_df.height
        )
        rebuilt = _scores_from_scoring_plays(
            play_df["id"].to_list(),
            pat,
            scoring_plays,
            play_df["homeTeamId"].max(),
            play_df["awayTeamId"].max(),
            finals,
            rulings=play_df["text"].to_list() if dropped or timing_only else None,
        )
        if timing_only and rebuilt is not None and not _same_events(home, away, rebuilt, misplaced, scoring):
            return home, away
        if rebuilt is not None:
            home, away = rebuilt
        elif off_final:
            logger.warning(
                "CFB game %s: play-by-play ends %s-%s, not the final %s-%s; the scoring summary "
                "does not add up to the final either, so the feed's score stands",
                game_id,
                home[-1],
                away[-1],
                *finals,
            )
    return home, away


def repaired_running_scores(
    play_df: pl.DataFrame,
    scoring_plays: list[dict[str, Any]] | None,
    game_id: int | str,
    header: dict[str, Any] | None = None,
) -> tuple[list, list]:
    """Return the (home, away) running-score lists, repaired against the header final and free of early points."""
    home, away = _repaired_scores(play_df, scoring_plays, game_id)
    return _hold_back_early_points(play_df, home, away, _quarter_starts(header))
