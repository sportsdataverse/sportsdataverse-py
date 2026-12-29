"""Drop the plays an ESPN college football file holds twice.

ESPN corrects a game by filing its drives again and does not always take the first filing out. The
second filing has new play ids and often new drive ids, clocks a few seconds off, other wording, or
the wrong quarter, so the copy rules in ``cfb_pbp`` (one drive id, one clock) pass it.

Two snaps are twins when one offense has the same down, distance and spot. That alone proves
nothing: a touchback gives the same first-and-10 all day. What real football does not do is repeat
three different spots with the same gain between two drives, or line up twice at one state in one
drive unless a penalty gives the down back. The rules below rest on that, and every threshold sits in a measured gap
(``tests/cfb/test_cfb_refiled_plays.py`` holds the games they came from).
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from typing import NamedTuple

import polars as pl

_COLUMNS = {
    "drive": "drive.id",
    "period": "period.number",
    "clock": "clock.displayValue",
    "time": "start.adj_TimeSecsRem",
    "team": "start.team.id",
    "down": "start.down",
    "distance": "start.distance",
    "spot": "start.yardsToEndzone",
    "end_spot": "end.yardsToEndzone",
    "gain": "statYardage",
    "home": "homeScore",
    "away": "awayScore",
}
_STATE = ["team", "down", "distance", "spot"]
_ADMIN = r"(?i)^(?:timeout|end\b|two-minute|official|coin)"
_KICK = r"(?i)kickoff|extra point|two.?point|2pt|\bpat\b|conversion"
# a filing that kept its names: not "pass incomplete to Kobe Hudson", "- 15 pass complete to - 25",
# "N/A rush for 6 yards" or "pass complete to  for 9 yds"
_NAMED = r"^(?:\(\d+:\d+\)\s*)?(?:[A-Z#]|No Huddle|Shotgun)"
_UNNAMED = r"^N/A |^Team |- \d|  for "
_PLAY_KIND = r"(?i)\b(punt|field goal|sacked|pass|rush|run)\b"
# "for 6 yds to the Vandy 9"
_LANDED = r"(?i)\b(?:to|at) the (?:50|\S+ \d+)"

# A copy's clock is 0-15 s off; the first real repeat across two drives is 25 s apart (a touchback
# after a pick-six). Two or more twins between two drives are copies out to 90 s.
_NEAR = 15
_NEAR_RUN = 90
# three different spots with the same gain never recur between two real drives
_RUN_SPOTS = 3
# Where the clocks disagree, two real drives shared three plays word for word (401112265: Boston
# College's 12-yard touchdown drives in two quarters) but never four; a game ESPN is known to have
# filed again needs three.
_FAR_RUN = 4
# the runner or passer, then the target: "Chris Smith run for", "pass incomplete to Jordan Brown"
_PLAYERS = re.compile(r"(?:^|(?:complete|incomplete) to )([A-Z][\w.'-]+(?: [A-Z][\w.'-]+)+)")
# a foul with the spots it was enforced from and to
_FOUL = r"(?i)PENALTY (.*? \d+ yards? from (\w+) to (\w+))"
_FLAGGED_PLAY = r"(?i)\b(?:rush|run|pass|sacked|punt|kickoff|field goal|kneel|scramble)"
# a play the dropped filing alone has sits within a minute of the plays around it
_NEAR_ROW = 60
# a down given back by a penalty is played again two to four rows later; a drive filed again repeats
# a play with a penalty somewhere between them too, but farther off
_REPLAY_ROWS = 4


class _Link(NamedTuple):
    """Twins between two filings: ``kind`` is "clockless", "quarter" or "drive"."""

    kind: str
    run: bool
    pairs: list[tuple[int, int]]


def drop_refiled_plays(plays_df: pl.DataFrame) -> pl.DataFrame:
    """Drop the second filing of plays ESPN filed twice, whatever drive id or quarter it sits in.

    A copy goes only when its twin stays. The cases:

    * **A drive filed again** under another drive id, or again inside its own: twins at three
      different spots with the same gain, or two exact twins within 90 seconds.
    * **A drive filed in another quarter**: the same twins at the same clock one quarter off. ESPN
      shifts a game one way, so one direction is chosen per game: the quarter whose own plays,
      drives and score the copy breaks least.
    * **A clockless filing** (every row at 0:00) beside the clocked one: the clocked one stays.
    * **One play again**: the same text in the same drive at any clock, or in another drive within 15
      seconds. In the next quarter it takes the same drive, at the same clock or within 15 seconds of
      game time; in another drive it takes the same clock. A down given back by a penalty and a second
      touchdown are plays of their own (``_Copies.both_real``).
    * **A score again**: a field goal of the same distance, clock and score, or a touchdown in the same
      words at the same score, in one drive, within 15 seconds or without a clock (:func:`_same_scores`).
    * **A flagged play again** with its words corrected: the same foul on one down (:func:`_same_fouls`).

    A first drive filed again later under its own id stays at the start of the game if that copy's spots,
    clocks and gains are as good: 282432426 files it again after two more touchdowns. Otherwise, between two
    filings of one drive the first of these decides which stays:

    1. its drive id is listed under the team that has the ball;
    2. its drive id holds the least else, then shares plays with the fewest others. The live feed can
       run two drives together: 401636866 files a missed field goal and the next touchdown drive as
       drive 5, and the touchdown drive again as drive 8;
    3. it fits its neighbors better (spot and clock; a spot some filings lost, 0, fits nothing);
    4. it was filed later.

    A row that lost its players' names takes them from its copy. A re-filed drive's kickoffs, tries,
    timeouts and end-of-period rows go when the drive that stays has them too. A row with no twin
    always stays; one that only the dropped filing has moves to the drive kept, or its old drive id
    would carry the drive's result, and its points, a second time.

    Args:
        plays_df: ESPN's plays in game order, one game, with the dotted ESPN column names.

    Returns:
        The frame without the copies, in the same order and with the same columns.
    """
    if not {*_COLUMNS.values(), "text", "type.text"} <= set(plays_df.columns):
        return plays_df
    frame = _working_frame(plays_df)
    pairs = _twin_pairs(frame)
    scores, fouls = _same_scores(frame), _same_fouls(frame)
    if pairs.height == 0 and not scores and not fouls:
        return plays_df
    copies = _Copies(frame.to_dicts())
    pairs = copies.mark_real_repeats(pairs)
    links = _links(pairs)
    late_filing_wrong = _later_quarter_is_wrong(copies.rows, links)
    copies.note_partners(links)
    for link in links:
        if not copies.two_stretches(link):
            copies.drop_link(link, late_filing_wrong)
    copies.drop_rest_of_quarters(pairs, late_filing_wrong)
    copies.drop_single_plays(pairs, any(link.run for link in links))
    copies.drop_rest_of_drives()
    copies.drop_same_scores(scores)
    copies.drop_same_fouls(fouls)
    if not copies.witness:
        return plays_df
    moved = copies.rows_to_move()
    df = plays_df.with_row_index("_i").filter(~pl.col("_i").is_in(list(copies.witness)))
    for columns, source in (
        (r"^drive\..*$", moved),
        (r"^(?:clock\.|start\.(?:adj_)?TimeSecsRem).*$", copies.reclocked),
    ):
        if source:
            taken = plays_df.select(pl.col(columns))
            df = df.with_columns(taken[[source.get(i, i) for i in df["_i"].to_list()]].get_columns())
    for i, values in copies.values_to_restore():
        df = df.with_columns(
            pl.when(pl.col("_i") == i).then(pl.lit(value)).otherwise(pl.col(c)).cast(df.schema[c]).alias(c)
            for c, value in values.items()
        )
    return df.sort(pl.col("_i").replace(copies.placed)).drop("_i")


def _working_frame(plays_df: pl.DataFrame) -> pl.DataFrame:
    """The columns the rules read, one row per play, with its kind and whether its clock is blank."""
    df = plays_df.select(
        **{name: pl.col(column) for name, column in _COLUMNS.items()},
        text=pl.col("text").cast(pl.Utf8).fill_null("").str.strip_chars(),
        type=pl.col("type.text").cast(pl.Utf8).fill_null(""),
        own_drive=_own_drive(plays_df),
        fg_drive=pl.col("drive.result").cast(pl.Utf8).str.contains(r"(?i)^(?:FG|FG GOOD|field goal)$").fill_null(False)
        if "drive.result" in plays_df.columns
        else pl.lit(False),
    ).with_row_index("i")
    # a row with no clock takes the one before it, so every clock compares
    df = df.with_columns(pl.col("time").cast(pl.Float64).forward_fill().fill_null(3600.0))
    # a clockless filing parks its rows at a period edge; a clocked one leaves a few there
    edge = pl.col("clock").is_in(["0:00", "15:00"]).fill_null(False)
    # 401310697 and 401327913 file every play of a period at one spot, gain or no gain, so equal
    # spots say nothing there: 93-100% of their gains start and end at one spot, 0-20% elsewhere
    gained = (pl.col("gain") != 0) & (pl.col("spot") != 0) & pl.col("end_spot").is_not_null()
    unmoved = gained & (pl.col("spot") == pl.col("end_spot"))
    df = df.with_columns(edge=edge, blank=edge & (pl.len().over("period", "clock") * 4 >= pl.len().over("period")))
    return df.with_columns(
        admin=pl.col("type").str.contains(_ADMIN) | pl.col("text").str.contains(r"(?i)^end of"),
        kick=pl.col("type").str.contains(_KICK),
        touchdown=pl.col("text").str.contains(r"(?i)touchdown|for a TD|\d yd (?:run|pass)"),
        # a filing is one drive id in one quarter, with or without a clock
        filing=pl.col("i").min().over("drive", "period", "blank"),
        penalty=pl.col("text").str.contains("(?i)penalt"),
        named=pl.col("text").str.contains(_NAMED) & ~pl.col("text").str.contains(_UNNAMED),
        kind=pl.col("text").str.extract(_PLAY_KIND).str.to_lowercase().replace("run", "rush"),
        yards=pl.col("text").str.extract(r"(\d+)[ -](?:yard|yd)"),
        stuck=(unmoved.sum().over("period") * 2 > gained.sum().over("period")).fill_null(False),
    )


def _own_drive(plays_df: pl.DataFrame) -> pl.Expr:
    """Whether ESPN lists the row's drive under the row's own team; true where the frame cannot say."""
    if not {"drive.team.abbreviation", "homeTeamId", "homeTeamAbbrev", "awayTeamAbbrev"} <= set(plays_df.columns):
        return pl.lit(True)
    home = pl.col("start.team.id").cast(pl.Utf8) == pl.col("homeTeamId").cast(pl.Utf8)
    team = pl.when(home).then("homeTeamAbbrev").otherwise("awayTeamAbbrev")
    return (pl.col("drive.team.abbreviation") == team).fill_null(True)


def _duplicate_indices(groups: pl.DataFrame) -> list[list[int]]:
    """Each group collects the integer row index from _working_frame in source order."""
    indices: list[list[int]] = groups.filter(pl.col("i").list.len() > 1)["i"].to_list()
    return indices


def _same_scores(frame: pl.DataFrame) -> list[list[int]]:
    """The rows of each field goal and touchdown filed more than once.

    A score moves the score, so two of one distance at one clock and one score are one kick, whatever
    the words, the spot or the drive id. Of 41,170 made field goals in the 2004-2026 releases 25 repeat
    like this, and ESPN's kicking line counts every one of them once. Two touchdowns in one set of
    words at one score are one too within 15 seconds (312812636, under drives 18 and 21), in one drive
    (332642117, at 4:37 and 0:35) or where the clocks say nothing (332642247, at 15:00 and 0:00).
    Otherwise they can be two, because ESPN sometimes leaves a score unchanged (272582439: two 1-yard
    runs at 7-28).
    """
    scored = frame.drop_nulls(["home", "away"]).filter(pl.col("home") + pl.col("away") > 0)
    scored = scored.with_columns(long=pl.col("text").str.extract(r"(?i)(\d+)[ -]ya?r?ds?\b"))
    kicks = scored.filter((pl.col("type") == "Field Goal Good") & pl.col("long").is_not_null())
    touchdowns = scored.filter(pl.col("touchdown"))
    near = pl.col("time").max() - pl.col("time").min() <= _NEAR
    found = [
        kicks.group_by("period", "clock", "home", "away", "long", maintain_order=True).agg("i"),
        touchdowns.group_by("period", "home", "away", "text", maintain_order=True)
        .agg("i", one=near | pl.col("edge").all() | (pl.col("drive").n_unique() == 1))
        .filter("one"),
    ]
    return _duplicate_indices(pl.concat([groups.select("i") for groups in found]))


def _same_fouls(frame: pl.DataFrame) -> list[list[int]]:
    """The rows of each flagged play filed again with a corrected gain, name, distance or spot.

    401752679 has "pass intercepted by at CSU12 PENALTY CSU Pass Interference (Tucker,Canii) 10 yards
    from CSU29 to CSU19", then the same with "intercepted by Cook,Knai". One foul with both of its
    spots, on one down of a drive, is one play. Both rows describe the play; a row with the foul
    alone is the penalty rules' business. In the 2020-2026 releases (no earlier feed gives a foul
    its spots) 22 pairs match and none is two plays. The down matters: 401862838 has one lineman
    hold at the same spot on 1st and on 3rd down.
    """
    flagged = frame.with_columns(
        foul=pl.col("text").str.extract(_FOUL, 1).str.to_lowercase(),
        play=pl.col("text").str.extract(r"(?i)^(.*?)PENALTY ").str.contains(_FLAGGED_PLAY),
        # "Offside 0 yards from OPP01 to OPP01" moves nothing, so the next snap can draw it again
        moved=pl.col("text").str.extract(_FOUL, 2) != pl.col("text").str.extract(_FOUL, 3),
    ).filter(pl.col("foul").is_not_null() & pl.col("play") & pl.col("moved"))
    groups = flagged.group_by("drive", "period", "team", "down", "foul", maintain_order=True).agg("i")
    return _duplicate_indices(groups)


def _twin_pairs(frame: pl.DataFrame) -> pl.DataFrame:
    """Every pair of snaps at one state, with what else the two share."""
    play = ~pl.col("admin") & ~pl.col("kick") & ~pl.col("stuck")
    snaps = frame.filter(play & (pl.col("down") > 0) & (pl.col("text") != ""))
    spotted = snaps.filter(pl.col("spot") != 0).drop_nulls(_STATE)
    by_state = spotted.join(spotted, on=_STATE, suffix="_b").with_columns(at=pl.col("spot"), fixed=pl.lit(True))
    # some copies lost their spot (0) or carry the drive's first one, so inside one drive the same
    # words pair them. Words that name where the play ended ("for 6 yds to the Vandy 9") fix the
    # start too; "pass incomplete to Dez Williams" does not, and counts only beside other twins.
    key = ["drive", "period", "team", "down", "distance", "text"]
    worded = snaps.drop_nulls([*key, "spot"])
    by_words = (
        worded.join(worded, on=key, suffix="_b", coalesce=False)
        .filter(pl.col("spot") != pl.col("spot_b"))
        .with_columns(at=pl.max_horizontal("spot", "spot_b"), fixed=pl.col("text").str.contains(_LANDED))
        .filter(pl.col("fixed") | (pl.col("spot") == 0) | (pl.col("spot_b") == 0))
    )
    return (
        pl.concat([by_state, by_words], how="diagonal")
        .filter((pl.col("i") < pl.col("i_b")) & ((pl.col("period") - pl.col("period_b")).abs() <= 1))
        .with_columns(
            gap=(pl.col("time") - pl.col("time_b")).abs(),
            exact=pl.col("text") == pl.col("text_b"),
            same_gain=pl.col("gain").eq_missing(pl.col("gain_b")),
            same_clock=pl.col("clock") == pl.col("clock_b"),
            same_drive=pl.col("drive") == pl.col("drive_b"),
            same_period=pl.col("period") == pl.col("period_b"),
            clocked=~pl.col("blank") & ~pl.col("blank_b"),
            no_flag=~pl.col("penalty") & ~pl.col("penalty_b"),
        )
        .with_columns(same_play=pl.col("exact") | pl.col("same_gain"))
        .sort("i", "i_b")
    )


def _links(pairs: pl.DataFrame) -> list[_Link]:
    """The pairs of filings that share enough twins to be one drive filed twice, strongest first."""
    # two filings interleave, so either can hold the earlier twin: name the filing that starts first "a"
    swap = pl.col("filing") > pl.col("filing_b")
    pairs = pairs.with_columns(
        a=pl.when(swap).then("i_b").otherwise("i"),
        b=pl.when(swap).then("i").otherwise("i_b"),
        first=pl.min_horizontal("filing", "filing_b"),
        second=pl.max_horizontal("filing", "filing_b"),
    )
    other_quarter = ~pl.col("same_period")
    clockless = pl.col("same_period") & (pl.col("blank") != pl.col("blank_b"))
    inside = pl.col("same_drive") & pl.col("same_period")
    same_play = pl.col("same_play")
    # inside one drive another gain at one state can be the down played again after a penalty
    corrected = (pl.col("gap") <= _NEAR) & pl.col("kind").eq_missing(pl.col("kind_b")) & pl.col("no_flag")
    # the clocks agree: to the second in another quarter, else within 90 seconds of game time
    agrees = pl.col("clocked") & (pl.col("same_clock") | (pl.col("gap") <= _NEAR_RUN))
    # at one clock, or one drive id in two quarters: 400944842 files overtime as 15:00 of the fourth
    # quarter and as 0:00 of the fifth
    same_blank = ~pl.col("real") & (
        (pl.col("same_period") & pl.col("blank") & pl.col("blank_b") & pl.col("same_clock"))
        | (other_quarter & pl.col("edge") & pl.col("edge_b") & pl.col("same_drive"))
    )
    found = (
        pairs.group_by("first", "second", maintain_order=True)
        .agg(
            spots=pl.col("at").filter(same_play).n_unique(),
            # what a clock proves: nothing against a clockless filing or inside one drive
            agreed=(inside | clockless).first() | ((same_play & agrees).sum() * 2 >= same_play.sum()),
            agreed_exact=(pl.col("exact") & ~pl.col("real") & pl.col("same_period") & agrees).sum(),
            # overtime and clockless rows all read 15:00 or 0:00: two twins there need two spots
            blank_spots=pl.col("at").filter(pl.col("exact") & same_blank).n_unique(),
            kind=pl.when(other_quarter.first())
            .then(pl.lit("quarter"))
            .when(clockless.first())
            .then(pl.lit("clockless"))
            .otherwise(pl.lit("drive")),
            twins=pl.struct("a", "b", "gap", "exact", "same_gain", "real").filter(
                pl.when(other_quarter)
                .then(agrees | pl.col("exact"))
                .when(clockless)
                .then(same_play)
                .when(inside)
                .then(same_play | corrected)
                .otherwise(agrees | pl.col("exact"))
            ),
        )
        .with_columns(run=(pl.col("spots") >= _RUN_SPOTS) & pl.col("agreed"))
        .with_columns(short=(pl.col("agreed_exact") >= 2) | (pl.col("blank_spots") >= 2))
        .filter((pl.col("spots") >= _RUN_SPOTS) | pl.col("short"))
        .sort("run", "spots", descending=True, maintain_order=True)
    )
    far_run = _FAR_RUN - 1 if found["run"].any() else _FAR_RUN
    links = []
    for r in found.iter_rows(named=True):
        # a whole drive filed again can look like a replayed down here and there; a pair of twins cannot
        twins = _one_to_one([t for t in r["twins"] if r["run"] or not t["real"]])
        # nothing but the words: two real drives shared three plays to the letter, never four
        if not r["run"] and not r["short"] and sum(exact for *_, exact in twins) < far_run:
            continue
        links.append(_Link(r["kind"], r["run"], [(a, b) for a, b, _ in twins]))
    return links + _next_quarter_links(pairs)


def _next_quarter_links(pairs: pl.DataFrame) -> list[_Link]:
    """Single plays filed in two quarters: the same words at the same clock, or across the break.

    Under another drive id the clocks must be the same: the last play of a half and the first of the
    next are two plays (401426343). So are two that each follow on from their own drive, like the first
    down at 4:00 of two quarters in 401551769 (:meth:`_Copies.two_stretches`).
    """
    twins = pairs.filter(
        ~pl.col("same_period")
        & pl.col("clocked")
        & pl.col("exact")
        & pl.col("fixed")
        & ~pl.col("real")
        & (pl.col("same_clock") | (pl.col("gap") <= _NEAR))
    )
    twins = twins.filter(pl.col("same_drive") | pl.col("same_clock"))
    by_quarters = defaultdict(list)
    for a, b, period, period_b in twins.select("i", "i_b", "period", "period_b").iter_rows():
        if period < period_b:
            by_quarters[(period, period_b)].append((a, b))
        else:
            by_quarters[(period_b, period)].append((b, a))
    return [_Link("quarter", False, plays) for plays in by_quarters.values()]


def _one_to_one(twins: list[dict]) -> list[tuple[int, int, bool]]:
    """Pair each row once: the same text first, then the same gain, then the closest clock."""
    out, used_a, used_b = [], set(), set()
    for t in sorted(twins, key=lambda t: (not t["exact"], not t["same_gain"], t["gap"] or 0, t["a"], t["b"])):
        if t["a"] not in used_a and t["b"] not in used_b:
            used_a.add(t["a"])
            used_b.add(t["b"])
            out.append((t["a"], t["b"], t["exact"]))
    return sorted(out)


def _later_quarter_is_wrong(rows: list[dict], links: list[_Link]) -> bool:
    """Whether the filings in the later of two quarters are the misplaced ones, for the whole game."""
    quarter = [link for link in links if link.kind == "quarter" and max(rows[i]["period"] for i in link.pairs[0]) <= 4]
    disputed = {i for link in quarter for pair in link.pairs for i in pair}
    misfit = {True: 0, False: 0}
    for link in quarter:
        for side in (0, 1):
            block = [rows[pair[side]] for pair in link.pairs]
            later = block[0]["period"] > rows[link.pairs[0][1 - side]]["period"]
            misfit[later] += _misfit(rows, block, disputed)
    return misfit[True] > misfit[False]


def _wrong_quarter(row: dict, twin: dict, late_filing_wrong: bool) -> int:
    """The quarter two filings of one play leave: overtime filed in the fourth too is overtime."""
    periods: tuple[int, int] = row["period"], twin["period"]
    early, late = sorted(periods)
    return late if late_filing_wrong and late <= 4 else early


def _misfit(rows: list[dict], block: list[dict], disputed: set[int]) -> int:
    """How badly a filing fits its quarter: plays inside it, drives it cuts and scores it breaks."""
    first: float = max(r["time"] for r in block)
    last: float = min(r["time"] for r in block)
    score = [(r["home"] or 0) + (r["away"] or 0) for r in block]
    spans: dict[object, list[float]] = defaultdict(list)
    count = 0
    for r in rows:
        if r["period"] != block[0]["period"] or r["admin"] or r["i"] in disputed:
            continue
        total = (r["home"] or 0) + (r["away"] or 0)
        time: float = r["time"]
        spans[r["drive"]].append(time)
        count += last <= time <= first
        count += (time < last and total < min(score)) + (time > first and total > max(score))
    return count + sum(max(times) > first and min(times) < last for times in spans.values())


class _Copies:
    """The rows called copies so far, each with the twin that stays in its place."""

    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.snaps = Counter(r["drive"] for r in rows if r["own_drive"] and not r["kick"] and not r["admin"])
        # the other drive ids that hold plays of a drive id: two for a live drive that runs two together
        self.partners: dict[str, set[str]] = defaultdict(set)
        self.witness: dict[int, int] = {}
        # the row whose place, whose clock, and the score a row that stays takes from its copy
        self.placed: dict[int, int] = {}
        self.reclocked: dict[int, int] = {}
        self.rescored: list[tuple[int, dict]] = []
        self.kept: set[int] = set()
        self.drives: set[tuple] = set()
        # (quarter it was filed in by mistake, its own quarter): whether a whole drive was
        self.quarters: dict[tuple[int, int], bool] = {}
        # the score on the copy filed in the wrong quarter, by the row that stays for it
        self.other_score: dict[int, tuple] = {}

    def stays(self, i: int) -> int:
        """The row that stands for row ``i``: itself, or the twin kept in its place."""
        while i in self.witness:
            i = self.witness[i]
        return i

    def drop(self, loser: int, winner: int, kind: str = "") -> None:
        """Drop ``loser`` for ``winner``, unless an earlier drop already settled the two."""
        loser, winner = self.stays(loser), self.stays(winner)
        if loser == winner:
            return
        if loser in self.kept and winner not in self.kept:
            loser, winner = winner, loser
        self.witness[loser] = winner
        self.kept.add(winner)
        if kind == "quarter":
            self.other_score[winner] = (self.rows[loser]["home"], self.rows[loser]["away"])

    def follows(self, i: int, twin: int) -> bool:
        """Whether row ``i`` starts where the row before it ended; ``twin`` is passed over."""
        before = i - 2 if i - 1 == twin else i - 1
        if before < 0:
            return False
        prev, spot = self.rows[before], self.rows[i]["spot"]
        return bool(spot) and (prev["spot"] if prev["admin"] else prev["end_spot"]) == spot

    def fit(self, i: int, twin: int) -> int:
        """How well row ``i`` follows from the row before it and leads to the row after it, 0 to 4.

        ESPN's end spot is from the next offense's side, so it meets the next start spot across a
        change of possession too: of two punts filed before and after a penalty on the return, the
        one at the enforced spot leads to the next play.
        """
        row = self.rows[i]
        before = i - 2 if i - 1 == twin else i - 1
        after = i + 2 if i + 1 == twin else i + 1
        points = int(self.follows(i, twin))
        points += before >= 0 and self.rows[before]["time"] >= row["time"]
        if after < len(self.rows):
            points += bool(row["end_spot"]) and self.rows[after]["spot"] == row["end_spot"]
            points += self.rows[after]["time"] <= row["time"]
        return points

    def worth(self, i: int, twin: int) -> tuple[int, ...]:
        """What makes row ``i`` the one to keep: a clock, a spot, the players' names, its fit, its drive.

        Its drive is the one of its own team, then the one both its neighbors are in, so one play again
        does not cut a drive in two (401761632).
        """
        row = self.rows[i]
        beside = [i - 2 if i - 1 == twin else i - 1, i + 2 if i + 1 == twin else i + 1]
        inside = all(0 <= n < len(self.rows) and self.rows[n]["drive"] == row["drive"] for n in beside)
        return (not row["blank"], bool(row["spot"]), row["named"], self.fit(i, twin), row["own_drive"], inside)

    def mark_real_repeats(self, pairs: pl.DataFrame) -> pl.DataFrame:
        """The pairs with ``real``: whether the two are plays of their own (:meth:`both_real`)."""
        real = [
            same_period and (self.own_places(a, b) or (self.both_real(a, b) if exact else self.other_words(a, b)))
            for a, b, exact, same_period in pairs.select("i", "i_b", "exact", "same_period").iter_rows()
        ]
        return pairs.with_columns(real=pl.Series(real, dtype=pl.Boolean))

    def both_real(self, a: int, b: int) -> bool:
        """Whether two rows with one text are two plays after all.

        Inside a drive a penalty between them can give the down back within a few rows: it puts the
        ball on the spot of the second (401760395: one 2-yard run on 1st and 12 before and after a
        pass interference and a hold), or both follow from the row before them. Across drives two
        touchdowns are two when the score moved on between them (312600158: Nebraska scored from the
        1 twice in nine seconds, around a fumbled kickoff).
        """
        first, second = self.rows[a], self.rows[b]
        if first["drive"] != second["drive"]:
            totals = [(r["home"] or 0) + (r["away"] or 0) for r in (first, second)]
            return first["touchdown"] and totals[1] - totals[0] >= 6
        # a replayed down has its spot; a copy that lost it (0) does not
        if b - a > _REPLAY_ROWS or first["spot"] != second["spot"]:
            return False
        flags = [row for row in self.rows[a + 1 : b] if row["penalty"]]
        return bool(flags) and (
            any(row["end_spot"] == second["spot"] for row in flags) or (self.follows(a, b) and self.follows(b, a))
        )

    def leads(self, i: int, twin: int) -> bool:
        """Whether the next play of row ``i``'s drive starts where the row ended; ``twin`` is passed over."""
        row = self.rows[i]
        after = next((r for r in self.rows[i + 1 :] if r["i"] != twin and not r["admin"]), None)
        if after is None or after["drive"] != row["drive"]:
            return False
        return bool(row["end_spot"]) and after["spot"] == row["end_spot"]

    def own_places(self, a: int, b: int) -> bool:
        """Whether a flag in one unbroken drive gave the down back and both rows sit in the chain of plays.

        However far apart they are: 262862116 has Kevin Smith gain 3 on 1st and goal at the 8, a pass, a
        pass interference, and Smith gain 3 on 1st and goal at the 8 again.
        """
        between, drive = self.rows[a + 1 : b], self.rows[a]["drive"]
        return (
            self.rows[b]["drive"] == drive
            and all(row["drive"] == drive and not row["kick"] for row in between)
            and any(row["penalty"] for row in between)
            and all(self.follows(i, twin) and self.leads(i, twin) for i, twin in ((a, b), (b, a)))
        )

    def other_words(self, a: int, b: int) -> bool:
        """Whether two rows at one state in other words are two plays after all."""
        return self.other_player(a, b) or self.two_downs(a, b)

    def two_downs(self, a: int, b: int) -> bool:
        """Whether the downs around two rows side by side count both of them.

        ESPN can stamp the second with the first one's down. The down after them has then moved on twice
        (302750166), or a timeout between them already shows the next one (333320251). Or a flag on the
        play before lengthened the distance and the down moved on all the same (401777326).
        """
        first, second = self.rows[a], self.rows[b]
        between = self.rows[a + 1 : b]
        if first["drive"] != second["drive"] or not all(row["admin"] for row in between):
            return False
        before = next((r for r in reversed(self.rows[:a]) if not r["admin"]), None)
        after = next((r for r in self.rows[b + 1 :] if not r["admin"]), None)
        flagged = (
            before is not None
            and before["drive"] == first["drive"]
            and before["penalty"]
            and 0 < before["down"] == first["down"] - 1
            and (first["distance"] or 0) > (before["distance"] or 0)
        )
        twice = (
            after is not None
            and after["drive"] == first["drive"]
            and after["team"] == first["team"]
            and after["down"] == first["down"] + 2
        )
        return flagged or twice or any(row["down"] == first["down"] + 1 for row in between)

    def two_stretches(self, link: _Link) -> bool:
        """Whether the two sides of a short link between two drive ids are plays of their own.

        Two overtime possessions alike at their blank clocks, when the score moved between them
        (401013365). Two stretches at the same clocks of two quarters, when each follows on from its own
        drive (400548337). Where every snap of both filings has its twin, it is one drive filed again;
        less proves nothing, because ESPN files all overtimes as one period and a possession of four
        snaps can share two with the next.
        """
        first, second = (self.rows[i] for i in link.pairs[0])
        paired = {i for pair in link.pairs for i in pair}
        filings = {(r["drive"], r["period"]) for r in (first, second)}
        snaps = [r for r in self.rows if (r["drive"], r["period"]) in filings and not r["kick"] and not r["admin"]]
        if link.run or first["drive"] == second["drive"] or all(r["i"] in paired for r in snaps):
            return False
        if link.kind == "drive":
            blank = first["blank"] and second["blank"]
            return blank and (first["home"], first["away"]) != (second["home"], second["away"])
        return all(self.follows(i, -1) for i in link.pairs[0])

    def other_player(self, a: int, b: int) -> bool:
        """Whether a penalty a few rows apart gave the down back and another player took it.

        401416598: Chris Smith is stopped at the 1, a hold in the end zone brings first down again,
        and Jacob Kibodi is stopped at the 1. With no penalty between them two names are one play
        ESPN corrected.
        """
        first, second = self.rows[a], self.rows[b]
        if first["drive"] != second["drive"] or b - a > _REPLAY_ROWS or first["spot"] != second["spot"]:
            return False
        names = zip(_PLAYERS.findall(first["text"]), _PLAYERS.findall(second["text"]), strict=False)
        return any(x != y for x, y in names) and any(row["penalty"] for row in self.rows[a + 1 : b])

    def note_partners(self, links: list[_Link]) -> None:
        """Note, for each drive id, the other drive ids that hold plays of its own team's."""
        for link in links:
            first, second = (self.rows[i] for i in link.pairs[0])
            if first["drive"] != second["drive"]:
                for row, other in ((first, second), (second, first)):
                    if row["own_drive"]:
                        self.partners[row["drive"]].add(other["drive"])

    def opens_game(self, filing: list[int], twins: list[int]) -> bool:
        """Whether a filing starts the game, no drive has a lower number, and it is no worse than its twins.

        No worse means as many start spots, clocks off a period's edge, and gains that fit their spots.
        282502393's early copy ends every play where it began, and 401387250 opens on a stray row at 0:00.
        """
        drive = str(self.rows[filing[0]]["drive"])
        others = [str(r["drive"]) for r in self.rows if str(r["drive"]) != drive]
        if any(str(r["drive"]) != drive for r in self.rows[: min(filing)]) or not all(
            map(str.isdigit, (drive, *others))
        ):
            return False
        ours, theirs = (
            [sum(map(good, side)) for good in (lambda r: bool(r["spot"]), lambda r: not r["edge"], _gain_fits)]
            for side in ([self.rows[i] for i in f] for f in (filing, twins))
        )
        return all(int(d) > int(drive) for d in others) and all(a >= b for a, b in zip(ours, theirs, strict=True))

    def drop_link(self, link: _Link, late_filing_wrong: bool) -> None:
        """Drop one side of a drive filed twice."""
        first, second = (self.rows[i] for i in link.pairs[0])
        if link.kind == "clockless":
            drop_first = first["blank"]
        elif link.kind == "quarter":
            drop_first = first["period"] == _wrong_quarter(first, second, late_filing_wrong)
        else:
            again = first["drive"] == second["drive"]
            sides = [
                (
                    again and self.opens_game([p[s] for p in link.pairs], [p[1 - s] for p in link.pairs]),
                    sum(self.rows[p[s]]["own_drive"] for p in link.pairs),
                    len(link.pairs) / max(self.snaps[side["drive"]], 1),
                    -len(self.partners[side["drive"]]),
                    sum(self.fit(p[s], p[1 - s]) for p in link.pairs),
                )
                for s, side in enumerate((first, second))
            ]
            drop_first = sides[0] <= sides[1]
        for a, b in link.pairs:
            self.drop(*((a, b) if drop_first else (b, a)), link.kind)
        gone, stays = (first, second) if drop_first else (second, first)
        if link.kind == "quarter":
            quarters = (gone["period"], stays["period"])
            self.quarters[quarters] = self.quarters.get(quarters, False) or link.run
        else:
            # a drive filed again inside itself: its own timeouts and tries would match each other
            whole = link.kind == "clockless" or gone["drive"] != stays["drive"]
            self.drives.add((gone["drive"], gone["period"], gone["blank"], link.kind, whole))

    def drop_rest_of_quarters(self, pairs: pl.DataFrame, late_filing_wrong: bool) -> None:
        """Drop what else two quarters share once a play was filed in both: same clock, same words.

        A kick needs only the same team where a whole drive was filed in both quarters.
        """
        both = pairs.filter(~pl.col("same_period") & pl.col("same_clock") & pl.col("exact"))
        shared = list(both.select("i", "i_b").iter_rows())
        for (wrong, right), whole in self.quarters.items():
            events: dict[tuple, int] = {}
            for row in self.rows:
                if row["period"] == right and (row["kick"] or row["admin"]):
                    events.setdefault(_event(row, whole), row["i"])
            shared += [
                (row["i"], events[_event(row, whole)])
                for row in self.rows
                if row["period"] == wrong and (row["kick"] or row["admin"]) and _event(row, whole) in events
            ]
        for a, b in shared:
            gone, stays = self.rows[a], self.rows[b]
            if gone["period"] != _wrong_quarter(gone, stays, late_filing_wrong):
                gone, stays = stays, gone
            if self.quarters.get((gone["period"], stays["period"])) is None or gone["i"] in self.witness:
                continue
            if gone["kick"] or gone["admin"] or self.quarters[(gone["period"], stays["period"])]:
                self.drop(gone["i"], stays["i"], "quarter")

    def drop_single_plays(self, pairs: pl.DataFrame, refiled_game: bool) -> None:
        """Drop the copies no drive-level match explains."""
        near = pl.col("gap") <= _NEAR
        refiled_game = pl.lit(refiled_game)
        like_play = pl.col("same_gain") & (pl.col("type") == pl.col("type_b"))
        # ESPN also stamps a play's type and gain on the row after it, whose words are another play
        # (302890150: "Sean Renfree rush ...", then "Jacory Harris pass incomplete ...")
        like_words = pl.col("kind").eq_missing(pl.col("kind_b")) & (
            (pl.col("kind") == "punt") | pl.col("yards").eq_missing(pl.col("yards_b"))
        )
        in_drive = pl.col("same_drive") & (
            pl.col("exact")
            | (like_play & like_words & near & pl.col("no_flag") & ~(pl.col("blank") & pl.col("blank_b")))
        )
        across = ~pl.col("same_drive") & near & pl.col("clocked") & (pl.col("exact") | (refiled_game & like_play))
        singles = pairs.filter(pl.col("fixed") & ~pl.col("real") & pl.col("same_period") & (in_drive | across))
        singles = singles.sort("gap", "i")
        groups = defaultdict(list)
        for a, b, filing, filing_b in singles.select("i", "i_b", "filing", "filing_b").iter_rows():
            if filing == filing_b:
                groups[(a, b)].append((a, b))
            else:
                groups[tuple(sorted((filing, filing_b)))].append((a, b) if filing < filing_b else (b, a))
        for twins in groups.values():
            twins = [(a, b) for a, b in twins if a not in self.witness and b not in self.witness]
            worth = [[sum(w) for w in zip(*(self.worth(t[s], t[1 - s]) for t in twins), strict=True)] for s in (0, 1)]
            for a, b in twins:
                self.drop(*((b, a) if worth[0] > worth[1] else (a, b)))
                gone = self.rows[a if a in self.witness else b]
                self.drives.add((gone["drive"], gone["period"], gone["blank"], "drive", False))

    def drop_rest_of_drives(self) -> None:
        """Drop a re-filed drive's kicks, tries, timeouts and markers that the filing kept has too."""
        for drive, period, blank, kind, whole in sorted(self.drives, key=str):
            for row in self.rows:
                if (row["drive"], row["period"], row["blank"]) != (drive, period, blank):
                    continue
                if row["i"] in self.witness or row["i"] in self.kept or not (row["kick"] or (row["admin"] and whole)):
                    continue
                for other in self.rows:
                    if (
                        other["i"] != row["i"]
                        and other["i"] not in self.witness
                        and other["period"] == period
                        and _same_event(row, other, kind, whole)
                    ):
                        self.drop(row["i"], other["i"])
                        break

    def drop_same_scores(self, scores: list[list[int]]) -> None:
        """Keep one row of each score: the one that follows its drive, then the one on a field-goal drive.

        252452117 files one kick on 4th and 8 at the 13, after the snaps that led to it, and again
        alone at the 82 under another drive id. The points belong with the snaps.
        """
        for score in scores:
            rows = [self.rows[i] for i in score if i not in self.witness]
            if len(rows) < 2:
                continue
            best = max(rows, key=lambda r: (self.follows(r["i"], -1), r["fg_drive"], r["i"]))
            for row in rows:
                self.drop(row["i"], best["i"])

    def drop_same_fouls(self, fouls: list[list[int]]) -> None:
        """Keep one row of each flagged play: the better one (:meth:`worth`), else the later.

        ESPN can file the correction at the end of the game with the final score (401761667: a pass at
        7-42 again after the last play at 26-49), so the row kept takes the first place, and a score and
        a clock that fit there (401934107 files one at 10:55 of the second quarter and at 0:00).
        """
        for foul in fouls:
            rows = [i for i in foul if i not in self.witness]
            for i in rows[:-1]:
                last = self.stays(rows[-1])
                self.drop(*((last, i) if self.worth(i, last) > self.worth(last, i) else (i, last)))
            if len(rows) > 1:
                self.place(self.stays(rows[0]), rows)

    def place(self, kept: int, rows: list[int]) -> None:
        """Put ``kept`` where the first of its filings ``rows`` is, with the score and clock that fit there."""
        first = min(rows)
        self.placed[kept] = first
        stay = [r for r in self.rows if r["i"] not in self.witness and r["i"] != kept and not r["admin"]]
        before = next((r for r in reversed(stay) if r["i"] < first), None)
        after = next((r for r in stay if r["i"] > first), None)
        scores = [(r["home"], r["away"]) for r in (self.rows[i] for i in rows) if None not in (r["home"], r["away"])]
        if scores:
            beside = [(r["home"], r["away"]) for r in (after, before) if r]
            home, away = next((s for s in beside if s in scores), min(scores, key=sum))
            self.rescored.append((kept, {"homeScore": home, "awayScore": away}))
        low, high = after["time"] if after else 0, before["time"] if before else 3600
        off = {i: max(self.rows[i]["time"] - high, low - self.rows[i]["time"], 0) for i in (kept, first)}
        if off[first] < off[kept]:
            self.reclocked[kept] = first

    def rows_to_move(self) -> dict[int, int]:
        """The plays only a dropped filing has, each with a row of the drive it belongs in.

        That is the drive of the nearest play that went from the same filing (for a snap, of its own
        team), if the two are within a minute and the filing lost more plays than it keeps.
        """
        moved = {}
        for drive, period, blank, _kind, whole in self.drives:
            if not whole:
                continue
            filing = [r for r in self.rows if (r["drive"], r["period"], r["blank"]) == (drive, period, blank)]
            gone = [r for r in filing if r["i"] in self.witness and not r["kick"] and not r["admin"]]
            left = [r for r in filing if r["i"] not in self.witness and r["i"] not in self.kept]
            if sum(not r["kick"] and not r["admin"] for r in left) >= len(gone):
                continue
            for row in left:
                snap = not row["kick"] and not row["admin"]
                near = [
                    r
                    for r in gone
                    if abs(r["time"] - row["time"]) <= _NEAR_ROW and (r["team"] == row["team"] or not snap)
                ]
                if not near:
                    continue
                kept = self.rows[self.stays(min(near, key=lambda r: abs(r["i"] - row["i"]))["i"])]
                if kept["drive"] == drive:
                    continue
                twin = next((r["i"] for r in self.rows if snap and self._same_snap(row, r, kept)), None)
                if twin is None:
                    moved[row["i"]] = kept["i"]
                else:
                    self.drop(row["i"], twin)
        return {i: j for i, j in moved.items() if i not in self.witness}

    def _same_snap(self, row: dict, other: dict, kept: dict) -> bool:
        """Whether ``other`` is ``row``'s play, already in the drive of ``kept``."""
        return (
            other["i"] not in self.witness
            and other["i"] != row["i"]
            and (other["drive"], other["period"]) == (kept["drive"], kept["period"])
            and other["text"] == row["text"]
            and all(other[c] == row[c] for c in _STATE)
        )

    def values_to_restore(self) -> list[tuple[int, dict]]:
        """What a kept row takes from its copy: the players' names, a gain that fits its spots, the score.

        401645342 keeps a run from the 75 to the 79 as a gain of 4; its copy has the loss.
        """
        out = []
        for i in self.witness:
            lost, kept = self.rows[i], self.rows[self.stays(i)]
            if lost["named"] and not kept["named"] and not kept["admin"] and lost["gain"] == kept["gain"]:
                out.append((kept["i"], {"text": lost["text"]}))
            elif _gain_fits(lost) and not _gain_fits(kept) and lost["end_spot"] == kept["end_spot"]:
                out.append((kept["i"], {"text": lost["text"], "statYardage": lost["gain"]}))
        out += self.rescored
        return out + self.running_scores()

    def running_scores(self) -> list[tuple[int, dict]]:
        """The score of each row whose own filing jumps ahead of the game.

        ESPN stamps a drive it files again with the score at filing time, so in 2005-07 the third
        quarter's own filing opens at the score it ended on (260020057: 7-31 from the kickoff, with
        7-24 on the copy filed in the second quarter). Where the row kept jumps ahead of the play
        before it and the copy sits between the two, the copy's score runs on until they agree.
        """
        out = []
        # stamped: the score the filing kept shows while its copy's runs on
        last, stamped = (0, 0), None
        later: dict[int, tuple | None] = {}
        following: tuple | None = None
        for row in reversed(self.rows):
            later[row["i"]] = following
            following = self.other_score.get(row["i"], following)
        for row in self.rows:
            score = (row["home"], row["away"])
            if row["i"] in self.witness or None in score:
                continue
            other, true = self.other_score.get(row["i"]), score
            # a row with no twin follows while the next twin still shows the running score
            if stamped is not None and (row["admin"] or (other is None and later[row["i"]] == last)):
                true = last
            elif row["admin"]:
                continue
            elif other is not None and None not in other:
                # a copy behind by the try alone is ESPN's lag (401760376), not a stamped drive
                between = (
                    all(a <= b <= c for a, b, c in zip(last, other, score, strict=True)) and sum(score) - sum(other) > 2
                )
                if stamped is not None or between:
                    true = other
            if true != score:
                out.append((row["i"], {"homeScore": true[0], "awayScore": true[1]}))
            if not row["admin"]:
                last, stamped = true, score if true != score else None
        return out


def _gain_fits(row: dict) -> bool:
    """Whether a run, pass or sack gained what its two spots say."""
    if row["kind"] not in ("rush", "pass", "sacked") or None in (row["gain"], row["spot"], row["end_spot"]):
        return False
    return bool(row["spot"]) and row["gain"] == row["spot"] - row["end_spot"]


def _event(row: dict, whole: bool) -> tuple:
    """What two filings of one kick, try, timeout or marker share when they sit in two quarters."""
    return (row["clock"], row["type"], row["team"] if whole and row["kick"] else row["text"])


def _same_event(row: dict, other: dict, kind: str, whole: bool) -> bool:
    """Whether two kicks, tries, timeouts or markers are one event in two filings."""
    if row["type"].lower() != other["type"].lower():
        return False
    same_text = row["text"].lower() == other["text"].lower()
    same_kick = row["kick"] and row["team"] == other["team"]
    if kind == "clockless":
        return not other["blank"] and (same_text or (same_kick and row["gain"] == other["gain"]))
    # overtimes share a period and a clock, so only the score tells one try from the next
    if row["kick"] and row["period"] >= 5 and (row["home"], row["away"]) != (other["home"], other["away"]):
        return False
    near = abs(row["time"] - other["time"]) <= _NEAR
    return near and (same_text or (same_kick and whole))
