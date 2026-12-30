"""Decode one NCAA game's optional surfaces and settle its score in source order.

Drive titles, the linescore and the scoring summary are evidence about a game.
Match them by drive number and normalized team rather than joining them onto
the snaps. A duplicated title must never multiply a play. The page's ordinal
position, including non-play markers, drives period and score transitions.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

import polars as pl

from sportsdataverse.cfb.cfb_ncaa_cfbfastr_extras import _norm_team
from sportsdataverse.cfb.cfb_ncaa_pbp import (
    _REVIEW_RE,
    _end_yard_line,
    _norm_code,
    _own_side_codes,
    _yl_candidates,
)

_Row = dict[str, Any]
_Pair = tuple[int, int]
_QTR_MARKER_RE = re.compile(r"start\s+of\s+(\d)(?:st|nd|rd|th)\s+quarter", re.IGNORECASE)
# Pages through 2021 print overtime snaps after ONE "Start of OT quarter" line for the whole
# overtime (sometimes riding an "End of game" line), not one per overtime period.
_OT_MARKER_RE = re.compile(r"start\s+of\s+ot\s+quarter", re.IGNORECASE)
# Row types that are not a snap (None: a line the parser cannot classify, such as "Change of
# possession, ..."): a drive holding only these (the empty drive a page opens after the last
# overtime possession) is not an overtime possession.
_NON_SNAP_TYPES = frozenset({None, "unknown", "drive_start", "period_marker", "timeout", "coin_toss"})
_END_OF_GAME_RE = re.compile(r"end\s+of\s+game", re.IGNORECASE)
# a printed clock: "..., clock 00:07." or the 2024 pages' leading "(00:44) ..." (a row printing
# both, "(00:03) ... GOOD, clock 00:00.", ends at the trailing one)
_PRINTED_CLOCK_RE = re.compile(r"clock\s+(\d+):(\d+)|^\((\d+):(\d+)\)", re.IGNORECASE)
#: a try attempted on the touchdown's own row, made or not ("..., TOUCHDOWN. X kick attempt failed.")
_TRY_ON_ROW_RE = re.compile(r"touchdown.*\b(?:kick|pass|run|rush)\s+attempt\b", re.IGNORECASE)


def _exact_side(token: str | None, codes: list[str]) -> tuple[str, int] | None:
    """(game side code, yard) when a token names one of the game's codes outright."""
    lookup = {_norm_code(c): c for c in codes}
    for code, num in _yl_candidates(token or ""):
        if _norm_code(code) in lookup:
            return lookup[_norm_code(code)], num
    return None


def _end_code_aliases(df: pl.DataFrame, own_side: dict[str, str]) -> dict[str, str]:
    """Map play-text side codes the drive headers never use ("OU" for "OKL") onto a game code.

    A clean gain of ``g`` yards from ``yards_to_goal`` ends ``yards_to_goal - g`` from
    the goal, so an unresolved text end token "X n" with ``n`` equal to that is the
    defense's side and with ``n`` equal to 100 minus it the offense's own side.
    Majority vote per text code.
    """
    codes = list(own_side.values())
    votes: dict[str, dict[str, int]] = {}
    clean = df.filter(
        pl.col("play_type").is_in(["rush", "pass", "sack"])
        & pl.col("yards_gained").is_not_null()
        & pl.col("end_yard_line").is_not_null()
        & (pl.col("penalty_flag") != True)  # noqa: E712
        & (pl.col("is_fumble") != True)  # noqa: E712
    )
    for r in clean.select("offense", "yard_line_side", "yard_line_number", "yards_gained", "end_yard_line").to_dicts():
        off, side, num = r["offense"], r["yard_line_side"], r["yard_line_number"]
        if off not in own_side or side is None or num is None or _exact_side(r["end_yard_line"], codes):
            continue
        to_go = (100 - num if own_side[off] == side else num) - r["yards_gained"]
        if not 0 < to_go < 100 or to_go == 50:
            continue
        opp = next(c for c in codes if c != own_side[off])
        for code, n in _yl_candidates(r["end_yard_line"]):
            owner = opp if n == to_go else own_side[off] if n == 100 - to_go else None
            if owner:
                tally = votes.setdefault(_norm_code(code), {})
                tally[owner] = tally.get(owner, 0) + 1
    return {k: max(v, key=lambda c: v[c]) for k, v in votes.items()}


@dataclass(frozen=True)
class _Titles:
    team: dict[int, str]
    result: dict[int, str]
    checkpoint: dict[int, _Pair]


def _read_titles(pbp: pl.DataFrame, drive_titles: pl.DataFrame | None) -> _Titles:
    """Last available value per field wins, even when titles repeat."""
    title_team: dict[int, str] = {}
    checkpoint: dict[int, tuple[int, int]] = {}  # drive -> (score_away, score_home)
    title_result: dict[int, str] = {}
    if drive_titles is not None and drive_titles.height:
        for t in drive_titles.to_dicts():
            dn = t["drive_number"]
            if t["team"]:
                title_team[dn] = t["team"]
            if t["result"]:
                title_result[dn] = t["result"]
            if t["score_away"] is not None and t["score_home"] is not None:
                checkpoint[dn] = (t["score_away"], t["score_home"])
    return _Titles(_correct_titles(pbp, title_team), title_result, checkpoint)


def _marker_team(marker: str, two: list[str]) -> str | None:
    scores = dict.fromkeys(two, 0)
    for t in two:
        n = 0
        for a, b in zip(marker.lower(), t.lower(), strict=False):
            if a != b:
                break
            n += 1
        scores[t] = n
    best = max(two, key=lambda t: scores[t])
    other = next(t for t in two if t != best)
    return best if scores[best] >= 4 and scores[best] > scores[other] else None


def _correct_titles(pbp: pl.DataFrame, title_team: dict[int, str]) -> dict[int, str]:
    # Some (FCS) pages label every drive h5 with the DEFENSE. The per-drive
    # "X drive start at MM:SS" markers name the true offense, so majority-vote
    # the markers against the titles (prefix-matched -- markers use name
    # variants like "Southern (La.)" for title "Southern U.") and flip the
    # whole page's title assignment when the majority disagree.
    if title_team and len(set(title_team.values())) == 2:
        two = sorted(set(title_team.values()))

        agree = disagree = 0
        for r in pbp.filter(pl.col("play_type") == "drive_start").to_dicts():
            m = re.match(r"^(.+?) drive start at", r["play_text"] or "")
            marker_team = _marker_team(m.group(1), two) if m else None
            titled = title_team.get(r["drive_number"])
            if marker_team and titled in two:
                agree += marker_team == titled
                disagree += marker_team != titled
        if disagree > agree:
            flip = {two[0]: two[1], two[1]: two[0]}
            title_team = {dn: flip[t] for dn, t in title_team.items()}
    return title_team


def _home_away(linescore: pl.DataFrame | None) -> tuple[str | None, str | None]:
    home = away = None
    if linescore is not None and linescore.height:
        ls = linescore.group_by("team", "home_away").len()
        for r in ls.to_dicts():
            if r["home_away"] == "home":
                home = r["team"]
            elif r["home_away"] == "away":
                away = r["team"]
    return home, away


def _score_slots(
    titles: _Titles, teams: list[str], away: str | None, home: str | None
) -> tuple[str | None, str | None]:
    checkpoint, title_result = titles.checkpoint, titles.result
    # Checkpoint slot -> team mapping. The title score pair is USUALLY
    # "away - home", but some (mostly FCS) pages emit it "home - away", so
    # trusting the linescore's away/home for SNAPPING swaps the whole game.
    # MAJORITY VOTE over every scoring drive whose checkpoint moved exactly one
    # slot (the mover is almost always the drive's own team; defensive TDs are
    # rare) decides which team owns the first slot. The linescore still
    # supplies the emitted home/away columns.
    snap_first, snap_second = away, home
    if checkpoint and len(teams) == 2:
        tally = dict.fromkeys(teams, 0)
        prev = (0, 0)
        for dn in sorted(checkpoint):
            ca, ch = checkpoint[dn]
            team = titles.team.get(dn)
            if team in teams and title_result.get(dn) in ("TD", "FG"):
                if ca > prev[0] and ch == prev[1]:
                    tally[team] += 1
                elif ch > prev[1] and ca == prev[0]:
                    tally[team] -= 1
            prev = (ca, ch)
        if any(tally.values()):
            snap_first = max(teams, key=lambda t: tally[t])
            snap_second = next(t for t in teams if t != snap_first)
    return snap_first, snap_second


def _summaries(scoring_summary: pl.DataFrame | None) -> tuple[_Pair | None, _Pair | None]:
    # the scoring summary is a SUPERSET of the drive-title checkpoints (some
    # pages score plays the final drive title never checkpoints -- e.g. a late
    # TD after the last titled drive), so the game's last drive snaps to its
    # final regulation running-score instead.
    last_reg_summary: _Pair | None = None
    last_summary: _Pair | None = None  # overtime included
    if scoring_summary is not None and scoring_summary.height:
        reg = scoring_summary.filter(
            (pl.col("period") <= 4) & pl.col("score_away").is_not_null() & pl.col("score_home").is_not_null()
        )
        if reg.height:
            last_reg_summary = (reg["score_away"][-1], reg["score_home"][-1])
        scored = scoring_summary.filter(pl.col("score_away").is_not_null() & pl.col("score_home").is_not_null())
        if scored.height:
            last_summary = (scored["score_away"][-1], scored["score_home"][-1])
    return last_reg_summary, last_summary


def _official_final(linescore: pl.DataFrame | None, teams: list[str]) -> dict[str, int]:
    # official per-team finals from the linescore (name-normalized onto the
    # title team labels) -- the arbiter when the titles and the scoring
    # summary disagree at game end (source self-inconsistencies exist:
    # Mercyhurst 5366186 titles say 55, the official book says 48).
    official_final: dict[str, int] = {}
    if linescore is not None and linescore.height and len(teams) == 2:
        # A linescore repeats its final each period. Conflicting copies do not
        # establish which side won, even if one score is higher.
        for r in linescore.select("team", "final").unique().to_dicts():
            if r["final"] is None or not r["team"]:
                continue
            matches = [t for t in teams if _norm_team(t) == _norm_team(r["team"])]
            if len(matches) == 1:
                team = matches[0]
                if team in official_final and official_final[team] != r["final"]:
                    return {}
                official_final[team] = r["final"]
        if len(official_final) != 2:
            official_final = {}
    return official_final


def _kickers(
    all_rows: list[_Row], own_side: dict[str, str], title_team: dict[int, str], teams: list[str]
) -> dict[str, str]:
    # NC13: which team a kicker kicks for. A page can print both teams' tries in one
    # block after a touchdown ("Dalmas,Jonah kick attempt good." then "Sappington,Atticus
    # kick attempt good.", 5361987), and only the name says whose try is whose -- crediting
    # both to the drive's offense put Boise St. one point past its own final. The
    # unambiguous rows vote: a kickoff is kicked from the kicking team's own side, and a
    # field goal by the drive's offense.
    kicker_votes: dict[str, set[str]] = {}
    for r in all_rows:
        who = r["kicker"]
        if not who:
            continue
        if r["play_type"] == "kickoff":
            team = next((t for t, sd in own_side.items() if sd == r["yard_line_side"]), None)
        elif r["play_type"] == "field_goal":
            team = title_team.get(r["drive_number"]) or r["offense"]
        else:
            continue
        if team is None or team not in teams:
            continue
        kicker_votes.setdefault(who, set()).add(team)
    return {who: next(iter(votes)) for who, votes in kicker_votes.items() if len(votes) == 1}


def _overtime(all_rows: list[_Row]) -> tuple[int | None, dict[int, int]]:
    # NC18: overtime on pages that print its snaps. Each period is two possessions, so
    # the k-th overtime drive with a snap (k from 0) plays in period 5 + k // 2, and the
    # clock reads 0:00 there as on ESPN (the page reprints the 15:00 it opened with).
    ot_start = next((i for i, r in enumerate(all_rows) if _OT_MARKER_RE.search(r["play_text"] or "")), None)
    ot_drive_period: dict[int, int] = {}
    if ot_start is not None:
        for r in all_rows[ot_start + 1 :]:
            dn = r["drive_number"]
            if dn is not None and dn not in ot_drive_period and r["play_type"] not in _NON_SNAP_TYPES:
                ot_drive_period[dn] = 5 + len(ot_drive_period) // 2
    return ot_start, ot_drive_period


@dataclass(frozen=True)
class ScoreSources:
    """Running totals use title-slot order, which can differ from the linescore."""

    slots: tuple[str | None, str | None]
    checkpoint: dict[int, _Pair]
    last_drive: int | None
    final: dict[str, int]
    regulation: _Pair | None
    last_summary: _Pair | None
    printed_overtime: bool

    def matches(self, pair: _Pair) -> bool:
        first, second = self.slots
        return bool(self.final) and (self.final.get(first or ""), self.final.get(second or "")) == pair

    def last_target(self, title: _Pair | None) -> _Pair | None:
        """Use the official final to arbitrate the last drive when a regulation summary exists."""
        if self.regulation is None:
            return None
        if title is not None and self.matches(title):
            return title
        # NC21: 2014 pages title OT drives "0 - 0". A regulation tie must
        # not displace the last OT score confirmed by the linescore.
        if self.printed_overtime and self.last_summary is not None and self.matches(self.last_summary):
            return self.last_summary
        if self.matches(self.regulation) or sum(self.regulation) >= sum(title or (0, 0)):
            return self.regulation
        return None


@dataclass(frozen=True)
class Game:
    """Page observations shared by the ordered walk and both row projections."""

    game_id: int | None
    season: int | None
    week: int | None
    home: str | None
    away: str | None
    teams: list[str]
    title_team: dict[int, str]
    own_side: dict[str, str]
    side_codes: list[str]
    end_aliases: dict[str, str]
    kicker_team: dict[str, str]
    drive_period: dict[int, int]
    last_play_of_drive: dict[int, int]
    ot_start: int | None
    ot_drive_period: dict[int, int]
    sources: ScoreSources


def decode_game(
    pbp: pl.DataFrame,
    *,
    season: int | None,
    week: int | None,
    drives: pl.DataFrame | None,
    linescore: pl.DataFrame | None,
    drive_titles: pl.DataFrame | None,
    scoring_summary: pl.DataFrame | None,
) -> tuple[Game, list[_Row]]:
    """Resolve game-level evidence while preserving the page's row count and order."""
    titles = _read_titles(pbp, drive_titles)
    title_team = titles.team
    if title_team:
        # authoritative per-drive team labels fix truncated offense values
        pbp = pbp.with_columns(
            pl.col("drive_number")
            .replace_strict(title_team, default=None, return_dtype=pl.Utf8)
            .fill_null(pl.col("offense"))
            .alias("offense")
        )
    all_rows = pbp.to_dicts()
    own_side = _own_side_codes(all_rows)
    side_codes = list(own_side.values())
    end_aliases = _end_code_aliases(pbp, own_side) if own_side else {}
    teams = (
        sorted(set(title_team.values()))
        if len(set(title_team.values())) == 2
        else sorted(t for t in pbp.get_column("offense").unique().to_list() if t)
    )
    home, away = _home_away(linescore)
    snap_first, snap_second = _score_slots(titles, teams, away, home)
    if away not in teams or home not in teams:
        away, home = snap_first, snap_second
    drive_period: dict[int, int] = {}
    if drives is not None and drives.height:
        drive_period = {
            r["drive_number"]: r["quarter"]
            for r in drives.select("drive_number", "quarter").to_dicts()
            if r["drive_number"] is not None and r["quarter"] is not None
        }

    game_id = pbp.get_column("contest_id")[0]
    gid = int(game_id) if game_id and str(game_id).isdigit() else None
    # the checkpoint is the score AFTER a drive, so the drive's LAST play must
    # emit exactly it (event-sourcing can't see OT-shootout scoring rules).
    last_play_of_drive: dict[int, int] = {
        r["drive_number"]: i for i, r in enumerate(all_rows) if r["drive_number"] is not None
    }
    ot_start, ot_drive_period = _overtime(all_rows)
    regulation, last_summary = _summaries(scoring_summary)
    sources = ScoreSources(
        slots=(snap_first, snap_second),
        checkpoint=titles.checkpoint,
        last_drive=max(titles.checkpoint, default=None),
        final=_official_final(linescore, teams),
        regulation=regulation,
        last_summary=last_summary,
        printed_overtime=bool(ot_drive_period),
    )
    game = Game(
        game_id=gid,
        season=season,
        week=week,
        home=home,
        away=away,
        teams=teams,
        title_team=title_team,
        own_side=own_side,
        side_codes=side_codes,
        end_aliases=end_aliases,
        kicker_team=_kickers(all_rows, own_side, title_team, teams),
        drive_period=drive_period,
        last_play_of_drive=last_play_of_drive,
        ot_start=ot_start,
        ot_drive_period=ot_drive_period,
        sources=sources,
    )
    return game, all_rows


@dataclass
class Scoreboard:
    """Game points in team coordinates, independent of each row's possession."""

    sources: ScoreSources
    score: dict[str, int]
    last_td_team: str | None = None
    # NC13: a checkpoint that runs AHEAD of the plays walked so far counts a score twice
    # -- the page books the points a return touchdown scores on the ensuing kickoff into
    # the title of the drive BEFORE it, so snapping to it and then walking the return row
    # overshot, and the next checkpoint pulled the score back down. A checkpoint ahead of
    # the walk is therefore held as a target: the next drive's rows fill it (capped, so
    # they cannot pass it) and whatever they leave is applied at the next boundary. A
    # checkpoint behind the walk only ever raises -- the stated final, arbitrated below,
    # is the one checkpoint allowed to set the score outright.
    pending: _Pair | None = None
    snapped: set[int | None] = field(default_factory=set)

    def award(self, team: str | None, pts: int) -> None:
        if not team or not pts:
            return
        current = self.score.get(team, 0)
        walked = current + pts
        first, second = self.sources.slots
        if self.pending is not None and team in (first, second):
            cap = self.pending[0] if team == first else self.pending[1]
            # A ceiling can never take points off the board.
            walked = max(current, min(walked, cap))
        self.score[team] = walked

    def _raise_to(self, cp: _Pair) -> None:
        for team, level in zip(self.sources.slots, cp, strict=True):
            if team is not None:
                self.score[team] = max(self.score[team], level)

    def snap(self, drive: int | None) -> None:
        """Settle the running score against a finished drive once."""
        first, second = self.sources.slots
        if first not in self.score or second not in self.score or drive in self.snapped:
            return
        self.snapped.add(drive)
        if self.pending is not None:
            self._raise_to(self.pending)
            self.pending = None
        checkpoints = self.sources.checkpoint
        cp = checkpoints.get(drive) if drive is not None else None
        if drive == self.sources.last_drive:
            target = self.sources.last_target(cp)
            if target is not None:
                self.score[first], self.score[second] = target
                return
        if cp is None:
            return
        if cp[0] > self.score[first] or cp[1] > self.score[second]:
            self.pending = cp
        else:
            self._raise_to(cp)


def ruling(r: _Row) -> tuple[_Row, str]:
    """Repair older bundles against the ruling. Preserve the full source text for lineage."""
    text = r["play_text"] or ""
    # NC15: a replay review reprints the call it took away ("... PLAY OVERTURNED.
    # (Original Play: ... TOUCHDOWN ...)") and a penalty can wipe a touchdown off the
    # board ("TOUCHDOWN nullified by penalty"). The RULING -- the text before the
    # review note, the NC5 cut the mapper also applies to penalty spots and
    # fumble recoveries -- also governs whether the play scored and where it ended,
    # so a frame parsed before that cut does not score, label or measure a play the
    # review reversed.
    ruled = _REVIEW_RE.split(text, 1)[0]
    if r["is_touchdown"] and ("TOUCHDOWN" not in ruled or "TOUCHDOWN nullified" in ruled):
        r = {**r, "is_touchdown": False, "end_yard_line": _end_yard_line(ruled)}
    # the same cut settles "NO PLAY": a review can OVERTURN the call that was wiped
    # out, and the reprint -- not the ruling -- is the text carrying "NO PLAY", so a
    # bundle parsed before this cut marks a play that stands as a no-play (NC17).
    if r["no_play"] and "NO PLAY" not in ruled:
        r = {**r, "no_play": False}
    return r, ruled


@dataclass
class GameClock:
    """Observe markers and clocks before dropping page furniture."""

    marker_period: int = 1
    ot_period: int = 5
    end_line: bool = False
    clock_period: int = 0
    last_clock: int = -1

    def observe(self, game: Game, i: int, r: _Row, ruled: str) -> int:
        text = r["play_text"] or ""
        # NC12: a "Start of Nth quarter" row OPENS the period it names (its clock is that
        # quarter's 15:00), and a drive that straddles the break keeps the drives tab's
        # starting quarter -- so the marker, not the drive, sets the period from there on.
        # ``drive_period`` only moves the period FORWARD (a page can print quarter 0).
        qm = _QTR_MARKER_RE.search(text)
        if qm:
            self.marker_period = int(qm.group(1))
        period = max(game.drive_period.get(r["drive_number"]) or 0, self.marker_period)
        if game.ot_start is not None and i >= game.ot_start:
            # a drive with no snap (the trailing empty one) stays in the period before it
            self.ot_period = game.ot_drive_period.get(r["drive_number"], self.ot_period)
            period = self.ot_period
        self.end_line = self.end_line or (period >= 4 and _END_OF_GAME_RE.search(text) is not None)
        # overtime has no game clock (its timeouts print "clock 15:00")
        # the ruling's clock, not an overturned call's reprinted one
        cm = next(reversed(list(_PRINTED_CLOCK_RE.finditer(ruled))), None) if period <= 4 else None
        if cm:
            self.clock_period, self.last_clock = period, sum(int(g) for g in cm.groups() if g is not None)  # 0 at 0:00
        return period

    def completed(self, rows: list[_Row], score: dict[str, int]) -> bool:
        # Over when the score is not tied and the page printed "End of game" in the fourth quarter or
        # later, or (no such line, about 2% of pages) its last printed clock reads 0:00 there with no
        # touchdown waiting on its try. An overtime game whose score is untied after any
        # possession reads complete (the line that ended regulation counts), as does an untimed down owed
        # after a defensive foul at 0:00 (the page cannot tell); add_ep_wp(completed=) overrides it.
        # (regulation only: an overtime touchdown that wins it has no try; a penalty-only row between
        # the touchdown and its try leaves it waiting)
        final_row = next(
            (
                x
                for x in reversed(rows)
                if x["orig_play_type"] not in ("timeout", "period_marker") and x["play_type"] != "Penalty"
            ),
            None,
        )
        try_due = (
            final_row is not None
            and final_row["period"] <= 4
            and bool(final_row["touchdown"])
            and not _TRY_ON_ROW_RE.search(final_row["play_text"] or "")
        )
        clock_end = self.clock_period >= 4 and self.last_clock == 0 and not try_due
        return len(set(score.values())) > 1 and (self.end_line or clock_end)
